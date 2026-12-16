"""Exercise JMH orchestration on old/new base trees without running expensive benchmarks."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import parse_jmh

POM = """\
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>delta.io</groupId>
  <artifactId>{artifact}</artifactId>
  <version>0.0.1-SNAPSHOT</version>
</project>
"""

MOCK_TOOL = """\
import json
import os
from pathlib import Path
import sys

tool = Path(sys.argv[0]).name
args = sys.argv[1:]
with open(os.environ["CALLS"], "a") as calls:
    calls.write(json.dumps({"tool": tool, "args": args, "java_home": os.environ.get("JAVA_HOME"), "tags": os.environ.get("BENCH_TAGS")}) + "\\n")
if tool == "mvn" and os.environ.get("FAIL_INSTALL") == "true" and "install" in args:
    print("install failed")
    sys.exit(17)
if tool == "java":
    if "--list" in args:
        # The original launcher supports only substring --filter and --list.
        assert args[-1] == "--list" and "--filter-regex" not in args
        if os.environ.get("EMPTY_TAGS") == "true":
            print('Exception in thread "main" java.lang.IllegalArgumentException: No workloads matched', file=sys.stderr)
            sys.exit(1)
        print("table/snapshotLatest\\ntable/readMetadata/serial")
    else:
        if os.environ.get("FAIL_JDK") == Path(sys.argv[0]).parent.parent.name:
            sys.exit(17)
        output = Path(args[args.index("-rff") + 1])
        jdk = Path(sys.argv[0]).parent.parent.name
        selected = args[args.index("-p") + 1].removeprefix("caseName=").split(",")
        output.write_text(json.dumps([{
            "params": {"caseName": name}, "jdkVersion": jdk + ".0.1", "mode": "avgt",
            "primaryMetric": {"score": 10.0, "scoreUnit": "ms/op"},
        } for name in selected]))
        print("IO profile: mocked")
"""


class UnifiedBenchmarkTests(unittest.TestCase):
    def setUp(self):
        # GIVEN: a checkout with an original-launcher suite and independent JDK tools.
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repository = self.root / "repository with spaces"
        self.repository.mkdir()
        subprocess.run(["git", "init", "-q", str(self.repository)], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(self.repository),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
                "commit",
                "--allow-empty",
                "-qm",
                "fixture",
            ],
            check=True,
        )
        self.native_revision = subprocess.check_output(
            ["git", "-C", str(self.repository), "rev-parse", "HEAD"], text=True
        ).strip()
        module = self.repository / "unified-kernel"
        (module / "benchmarks").mkdir(parents=True)
        self.pom = module / "benchmarks" / "pom.xml"
        self.pom.write_text(POM.format(artifact="delta-unified-kernel-benchmarks"))
        (module / "rust-kernel-revision").write_text(self.native_revision)
        (module / "build-native.sh").write_text("exit 0\n")
        self.calls = self.root / "calls.jsonl"
        self.tools = self.root / "tools"
        self.tools.mkdir()
        for executable in [
            self.tools / "mvn",
            *(self.root / str(jdk) / "bin" / "java" for jdk in (17, 25)),
        ]:
            executable.parent.mkdir(parents=True, exist_ok=True)
            executable.write_text(f"#!{sys.executable}\n" + MOCK_TOOL)
            executable.chmod(0o755)
        self.results = self.root / "results"
        self.script = Path(__file__).with_name("run-unified-benchmarks.sh").resolve()

    def run_phase(self, phase="changes", pattern="", **overrides):
        return subprocess.run(
            [
                "bash",
                "-c",
                'source "$1"; run_unified_benchmarks "$2"',
                "test",
                str(self.script),
                phase,
            ],
            cwd=self.repository,
            env={
                **os.environ,
                "PATH": str(self.tools) + os.pathsep + os.environ["PATH"],
                "BENCH_JAVA17_HOME": str(self.root / "17"),
                "BENCH_JAVA25_HOME": str(self.root / "25"),
                "BENCH_RESULTS_DIR": str(self.results),
                "UNIFIED_BENCH_HELPER": str(self.script.with_name("unified_benchmarks.py")),
                "FILTER": pattern,
                "BENCH_TAGS": "base,my-tag",
                "CALLS": str(self.calls),
                **overrides,
            },
            text=True,
            capture_output=True,
        )

    def test_original_launcher_regex_selection_and_both_jdks_are_isolated(self):
        # WHEN: both revisions run with a regex and the original launcher API.
        for phase, artifact in (
            ("changes", "delta-unified-kernel-benchmarks"),
            ("base", "unified-kernel-benchmarks"),
        ):
            self.pom.write_text(POM.format(artifact=artifact))
            completed = self.run_phase(phase, "snapshotLatest|readMetadata")
            self.assertEqual(completed.returncode, 0, completed.stderr)
        # THEN: exact case parameters, runtimes, flags and phase output remain separate.
        calls = [json.loads(line) for line in self.calls.read_text().splitlines()]
        listed = [call for call in calls if call["tool"] == "java" and "--list" in call["args"]]
        self.assertEqual(
            [Path(call["args"][call["args"].index("-jar") + 1]).name for call in listed],
            [
                "delta-unified-kernel-benchmarks-0.0.1-SNAPSHOT.jar",
                "unified-kernel-benchmarks-0.0.1-SNAPSHOT.jar",
            ],
        )
        measured = [call for call in calls if call["tool"] == "java" and "-rff" in call["args"]]
        self.assertEqual(len(measured), 4)
        self.assertEqual(
            len({call["args"][call["args"].index("-rff") + 1] for call in measured}), 4
        )
        for call in measured:
            args = call["args"]
            self.assertEqual(
                args[args.index("-p") + 1],
                "caseName=table/snapshotLatest,table/readMetadata/serial",
            )
            self.assertEqual(args[args.index("-jvm") + 1], call["java_home"] + "/bin/java")
            self.assertEqual(call["tags"], "base,my-tag")
            flags = args[args.index("-jvmArgsAppend") + 1]
            self.assertIn("--enable-native-access=ALL-UNNAMED", flags)
            self.assertIn('"' + str(self.repository) + '/benchmarks/workloads/benchmarks"', flags)
        summary = parse_jmh.format_results(self.results / "unified")
        self.assertIn("JDK 17", summary)
        self.assertIn("JDK 25", summary)
        self.assertIn("1.00x", summary)

    def test_base_without_suite_and_empty_selection_are_explicit_skips(self):
        # WHEN: the base predates the suite, while the head's filter matches no Java case.
        shutil.rmtree(self.repository / "unified-kernel")
        completed = self.run_phase("base")
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertIn("unavailable", completed.stdout)
        self.assertFalse(self.calls.exists())
        (self.repository / "unified-kernel" / "benchmarks").mkdir(parents=True)
        self.pom.write_text(POM.format(artifact="delta-unified-kernel-benchmarks"))
        (self.repository / "unified-kernel" / "rust-kernel-revision").write_text(
            self.native_revision
        )
        (self.repository / "unified-kernel" / "build-native.sh").write_text("exit 0\n")
        completed = self.run_phase(pattern="rustOnly")
        # THEN: no JMH run is fabricated, and the summary identifies missing measurements.
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertTrue((self.results / "unified" / "changes" / "no-matches.txt").exists())
        self.assertFalse(list(self.results.rglob("jmh.json")))
        summary = parse_jmh.format_results(self.results / "unified")
        self.assertIn("suite unavailable", summary)
        self.assertIn("no matching workloads", summary)

    def test_build_failures_stop_base_measurement_and_retain_log(self):
        # GIVEN: a successful changes phase followed by failed base builds.
        self.assertEqual(self.run_phase("changes").returncode, 0)
        for failure in ("native", "install"):
            with self.subTest(failure=failure):
                (self.repository / "unified-kernel" / "build-native.sh").write_text(
                    "echo native failed; exit 17\n" if failure == "native" else "exit 0\n"
                )
                self.calls.unlink(missing_ok=True)
                # WHEN: the base build fails before packaging.
                result = self.run_phase("base", FAIL_INSTALL=str(failure == "install").lower())
                # THEN: no Java measurement runs, and the build log retains the error.
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("failed", (self.results / "unified/base/build.log").read_text())
                calls = self.calls.read_text() if self.calls.exists() else ""
                self.assertNotIn('"tool": "java"', calls)

    def test_invalid_pom_stops_before_java_discovery(self):
        # GIVEN: packaging succeeded but the benchmark coordinates are missing.
        self.pom.write_text('<project xmlns="http://maven.apache.org/POM/4.0.0"/>')
        # WHEN: the runner is sourced by a shell without preconfigured strict mode.
        completed = self.run_phase()
        # THEN: helper failure stops the phase before attempting Java discovery.
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("must declare artifactId and version", completed.stderr)
        calls = self.calls.read_text()
        self.assertNotIn('"tool": "java"', calls)

    def test_empty_tag_selection_is_reported_without_measurement(self):
        result = self.run_phase(EMPTY_TAGS="true")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.results / "unified/changes/no-matches.txt").exists())
        self.assertFalse(list(self.results.rglob("jmh.json")))

    def test_hosted_jdk_defaults_work_with_default_branch_workflow(self):
        # WHEN: issue_comment YAML supplies only the hosted image's existing JDK variables.
        completed = self.run_phase(
            BENCH_JAVA17_HOME="",
            BENCH_JAVA25_HOME="",
            JAVA_HOME_17_X64=str(self.root / "17"),
            JAVA_HOME_25_X64=str(self.root / "25"),
        )
        # THEN: the same script measures the actual selected runtimes without new workflow YAML.
        self.assertEqual(completed.returncode, 0, completed.stderr)
        for jdk in (17, 25):
            self.assertTrue((self.results / "unified" / "changes" / f"jdk{jdk}" / "jmh.json").exists())

    def test_failed_jvm_retains_partial_results_and_fails(self):
        completed = self.run_phase(FAIL_JDK="25")
        self.assertNotEqual(completed.returncode, 0)
        self.assertTrue((self.results / "unified" / "changes" / "jdk17" / "jmh.json").exists())
        self.assertTrue((self.results / "unified" / "changes" / "jdk25" / "run.log").exists())

    def test_formatter_rejects_wrong_runtime_and_escapes_workload_names(self):
        # GIVEN: a result with a workload name requiring Markdown escaping.
        completed = self.run_phase()
        self.assertEqual(completed.returncode, 0, completed.stderr)
        result = self.results / "unified" / "changes" / "jdk17" / "jmh.json"
        rows = json.loads(result.read_text())
        rows[0]["params"]["caseName"] = "<table>|`bad`"
        result.write_text(json.dumps(rows))
        # WHEN / THEN: rendering escapes the name and rejects an incorrect runtime.
        self.assertIn(
            "&lt;table&gt;&#124;&#96;bad&#96;", parse_jmh.format_results(self.results / "unified")
        )
        rows[0]["jdkVersion"] = "25.0.1"
        result.write_text(json.dumps(rows))
        with self.assertRaisesRegex(ValueError, "Expected JDK 17"):
            parse_jmh.format_results(self.results / "unified")

    def test_regressions_are_compared_per_jdk_and_use_rust_threshold(self):
        # GIVEN: a complete JMH run on both revisions and JDKs.
        for phase in ("base", "changes"):
            completed = self.run_phase(phase)
            self.assertEqual(completed.returncode, 0, completed.stderr)
        path = self.results / "unified" / "changes" / "jdk25" / "jmh.json"
        original = json.loads(path.read_text())
        for score, expected in ((11.44, False), (11.46, True), (8.0, False)):
            with self.subTest(score=score):
                rows = json.loads(json.dumps(original))
                rows[0]["primaryMetric"]["score"] = score
                path.write_text(json.dumps(rows))
                # WHEN: comparing same-case, same-JDK average times.
                regressions = []
                report = parse_jmh.format_results(self.results / "unified", regressions)
                # THEN: the Rust displayed 1.15x boundary is applied only to JDK 25.
                self.assertEqual(bool(regressions), expected)
                if expected:
                    self.assertEqual(regressions, [(25, rows[0]["params"]["caseName"])])
                    self.assertIn("❌ 1.15x", report)

    def test_missing_baseline_and_bad_results_are_not_treated_as_passes(self):
        # GIVEN: head measurements with no baseline.
        completed = self.run_phase("changes")
        self.assertEqual(completed.returncode, 0, completed.stderr)
        root = self.results / "unified"
        regressions = []
        self.assertIn("unavailable", parse_jmh.format_results(root, regressions))
        self.assertFalse(regressions)
        path = root / "changes" / "jdk17" / "jmh.json"
        rows = json.loads(path.read_text())
        # WHEN / THEN: invalid or missing measurements fail rather than passing the gate.
        for value, unit in ((float("nan"), "ms/op"), (10, "ops/s")):
            with self.subTest(value=value, unit=unit):
                rows[0]["primaryMetric"].update(score=value, scoreUnit=unit)
                path.write_text(json.dumps(rows))
                with self.assertRaisesRegex(ValueError, "Invalid average-time"):
                    parse_jmh.format_results(root)
        path.unlink()
        with self.assertRaisesRegex(ValueError, "Missing JMH results"):
            parse_jmh.format_results(root)


if __name__ == "__main__":
    unittest.main()
