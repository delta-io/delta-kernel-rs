"""Exercise source reads, searches and listings on temporary trees and a local patch.

Call the Python tools directly to verify path confinement, bounded output and per-call metrics
without starting a reviewer session.
"""

from __future__ import annotations

import ast
import hashlib
import inspect
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml


sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    import source_context
finally:
    sys.path.pop(0)


class SourceContextTest(unittest.TestCase):
    def setUp(self):
        self.source_context = source_context
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.roots = {}
        env = {}
        for repository in ("pr", "delta", "iceberg", "guidance"):
            root = self.root / repository
            root.mkdir()
            self.roots[repository] = root
            env[f"{repository.upper()}_SOURCE_ROOT"] = str(root)
        environment = patch.dict(os.environ, env)
        environment.start()
        self.addCleanup(environment.stop)

    def test_read_source_lines_converts_resolution_runtime_errors_to_value_errors(self):
        with patch.object(self.source_context, "_resolve", side_effect=RuntimeError("loop")), \
             self.assertRaisesRegex(ValueError, "symlink loop"):
            self.source_context.read_source_lines("pr", "any.rs")

    def test_read_source_lines_returns_numbered_lines_and_raises_on_invalid_requests(self):
        (self.roots["pr"] / "lib.rs").write_text("a\nb\nc\n", encoding="utf-8")
        (self.roots["pr"] / "big.txt").write_text("x" * 40_001, encoding="utf-8")
        (self.root / "secret.txt").write_text("secret\n", encoding="utf-8")
        read = self.source_context.read_source_lines
        self.assertEqual(read("pr", "lib.rs", 2, 5), [(2, "b"), (3, "c")])
        self.assertEqual(read("pr", "lib.rs", 9, 5), [])
        (self.roots["pr"] / "wide.txt").write_text(("y" * 9_999 + "\n") * 5, encoding="utf-8")
        self.assertEqual(len(read("pr", "wide.txt", 1, 10)), 4)
        (self.roots["pr"] / "long.txt").write_text("z" * 40_001 + "\n", encoding="utf-8")
        (self.roots["pr"] / "loop").symlink_to("loop")
        for path, start in (("loop", 1), ("long.txt", 1), ("missing.rs", 1),
                            ("../secret.txt", 1), ("lib.rs", 0), ("big.txt", 1)):
            with self.subTest(path=path, start=start), self.assertRaises((OSError, ValueError)):
                read("pr", path, start, 5)

    def test_read_list_and_search_are_confined_to_each_root(self):
        secret = self.root / "secret.txt"
        secret.write_text("do not expose\n", encoding="utf-8")
        secret_dir = self.root / "secret-dir"
        secret_dir.mkdir()
        (secret_dir / "hidden.txt").write_text("directory symlink secret\n", encoding="utf-8")
        for repository, root in self.roots.items():
            with self.subTest(repository=repository):
                (root / "src").mkdir()
                (root / "src" / "reference.md").write_text(
                    f"# {repository}\nMUST retain context\n", encoding="utf-8"
                )
                (root / "outside").symlink_to(secret)
                (root / "outside-dir").symlink_to(secret_dir, target_is_directory=True)
                self.assertEqual(
                    self.source_context.read_source_file(repository, "src/reference.md", 2, 1),
                    "2\tMUST retain context\nEnd of file.",
                )
                self.assertEqual(
                    self.source_context.list_source_files(repository), "src/reference.md"
                )
                self.assertEqual(
                    self.source_context.search_source_code(repository, "MUST"),
                    "src/reference.md:2: MUST retain context",
                )
                for path in (
                    "../secret.txt", str(secret), "outside", "outside-dir/hidden.txt", ".git/config"
                ):
                    with self.subTest(path=path):
                        self.assertTrue(
                            self.source_context.read_source_file(repository, path).startswith(
                                "Error:"
                            )
                        )
                        self.assertTrue(
                            self.source_context.list_source_files(repository, path).startswith(
                                "Error:"
                            )
                        )
                        self.assertTrue(
                            self.source_context.search_source_code(
                                repository, "secret", path
                            ).startswith("Error:")
                        )
                self.assertEqual(
                    self.source_context.search_source_code(repository, "directory symlink secret"),
                    "",
                )

    def test_checker_can_verify_a_deletion_outside_the_update(self):
        # GIVEN: The PR removed a line before the last reviewed head. Only the placement
        # patch includes the parent's changes.
        effective = self.root / "pr_diff.txt"
        effective.write_text(
            "diff --git a/a.rs b/a.rs\n@@ -1 +1 @@\n-old()\n+new()\n", encoding="utf-8"
        )
        (self.root / "github_pr_diff.txt").write_text("-parent()\n", encoding="utf-8")
        (self.root / "review_diff.txt").write_text("+unrelated()\n", encoding="utf-8")
        with patch.dict(os.environ, {"PR_PATCH_FILE": str(effective)}):
            # WHEN: Locate the deletion and request the containing hunk by patch line.
            search = self.source_context.search_source_code
            read = self.source_context.read_source_file
            match = search("patch", "-old()", "pr_diff.txt")
            hunk = read("patch", "pr_diff.txt", 2, 3)

            # THEN: Only the effective patch is accessible, with the usual pagination limits.
            self.assertEqual(match, "pr_diff.txt:3: -old()")
            self.assertEqual(hunk, "2\t@@ -1 +1 @@\n3\t-old()\n4\t+new()\nEnd of file.")
            self.assertEqual(read("patch", "pr_diff.txt", 3, 1), "3\t-old()\nNext line: 4")
            self.assertTrue(read("patch", "pr_diff.txt", 1, 1001).startswith("Error:"))
            for path in ("github_pr_diff.txt", "review_diff.txt", "../pr_diff.txt", str(effective)):
                with self.subTest(path=path):
                    self.assertTrue(read("patch", path).startswith("Error:"))
                    self.assertTrue(search("patch", "parent", path).startswith("Error:"))
            self.assertEqual(search("patch", "parent"), "")
            self.assertEqual(self.source_context.list_source_files("patch"), "pr_diff.txt")

    def test_patch_lookup_beyond_the_source_file_limit(self):
        effective = self.root / "pr_diff.txt"
        effective.write_bytes((b"+" + b"x" * 999 + b"\n") * 2000 + b"-earlier deletion\n+new\n")
        with patch.dict(os.environ, {"PR_PATCH_FILE": str(effective)}):
            search = self.source_context.search_source_code
            read = self.source_context.read_source_file
            self.assertEqual(search("patch", "-earlier"), "pr_diff.txt:2001: -earlier deletion")
            self.assertEqual(read("patch", "pr_diff.txt", 2001, 1),
                             "2001\t-earlier deletion\nNext line: 2002")
            self.assertEqual(read("patch", "pr_diff.txt", 2002), "2002\t+new\nEnd of file.")
            with patch.object(self.source_context, "_MAX_SCANNED_BYTES", 2_000_000):
                for result in (search("patch", "-earlier"), read("patch", "pr_diff.txt")):
                    self.assertIn("Error: patch exceeds", result)

    def test_patch_must_be_a_configured_regular_file(self):
        path = self.root / "pr_diff.txt"
        path.symlink_to(self.root / "github_pr_diff.txt")
        (self.root / "github_pr_diff.txt").write_text("inherited", encoding="utf-8")
        for value in ("", str(self.root), str(path), str(self.root / "github_pr_diff.txt")):
            with self.subTest(value=value), patch.dict(os.environ, {"PR_PATCH_FILE": value}):
                result = self.source_context.read_source_file("patch", "pr_diff.txt")
                self.assertTrue(result.startswith("Error:"))

    def test_guidance_events_preserve_page_gaps_without_paths_or_session_claims(self):
        # GIVEN: Two names for a guide and an independent, missing reference.
        guide = self.roots["guidance"] / "fixture.md"
        guide.write_text("start\nprivate rule\nend\n", encoding="utf-8")
        guide.with_name("alias.md").symlink_to(guide)
        events = self.root / "events"
        read = self.source_context.read_source_file
        expected = read("guidance", "fixture.md", 1, 1)

        # WHEN: A reader skips the middle page and another lookup fails.
        with patch.dict(os.environ, {"REVIEW_METRICS": str(events)}):
            self.assertEqual(read("guidance", "alias.md", 1, 1), expected)
            self.assertEqual(read("guidance", "fixture.md", 3, 1), "3\tend\nEnd of file.")
            self.assertTrue(read("guidance", "missing.md").startswith("Error:"))

        # THEN: The log identifies the returned ranges without claiming a complete session read.
        first, last, failed = map(json.loads, events.read_text().splitlines())
        key = hashlib.sha256(b"fixture.md").hexdigest()
        self.assertEqual(first, {
            "event": "source", "tool": "read_source_file", "repository": "guidance",
            "status": "cursor", "guide": key, "start": 1, "end": 1, "chars": len(expected),
            "limited": False,
        })
        self.assertEqual(last, {
            **first, "status": "eof", "start": 3, "end": 3, "chars": len("3\tend\nEnd of file."),
        })
        self.assertEqual(failed["status"], "error")
        self.assertNotIn("guide", failed)
        self.assertNotIn("missing.md", events.read_text())
        self.assertNotIn(str(self.root), events.read_text())

    def test_reader_and_exported_tool_agree_on_when_to_continue(self):
        wrapper = Path(__file__).parents[1] / "source_tools/read_source_file.py"
        reader = next(
            node for node in ast.parse(wrapper.read_text()).body
            if isinstance(node, ast.FunctionDef) and node.name == "read_source_file"
        )
        description = ast.get_docstring(reader)
        self.assertEqual(description, inspect.getdoc(source_context.read_source_file))
        self.assertIn("Stop when you have the evidence", description)
        self.assertIn("End of file", description)
        self.assertEqual(ast.literal_eval(reader.args.defaults[-1]), 400)
        parameters = inspect.signature(source_context.read_source_file).parameters
        self.assertEqual(parameters["line_count"].default, 400)

    def test_source_events_count_every_call_without_content_or_session_attribution(self):
        # GIVEN: A short targeted read and a literal query. No session identity is available.
        (self.roots["delta"] / "reference.md").write_text("first\nπ value\nthird\n")
        (self.roots["pr"] / "loop").symlink_to("loop")
        events = self.root / "events"
        cases = (
            (source_context.read_source_file, "delta", ("reference.md", 2, 1), "cursor"),
            (source_context.read_source_file, "delta", ("reference.md", 3, 1), "eof"),
            (source_context.search_source_code, "delta", ("π value",), "ok"),
            (source_context.list_source_files, "delta", (), "ok"),
            (source_context.read_source_file, "pr", ("loop",), "error"),
            (source_context.list_source_files, "pr", ("loop",), "error"),
            (source_context.search_source_code, "pr", ("secret", "loop"), "error"),
            (source_context.list_source_files, "pr", ("missing",), "error"),
            (source_context.search_source_code, "pr", ("secret", "missing"), "error"),
            (source_context.read_source_file, "invalid selector", ("missing",), "error"),
        )
        # WHEN: Repeat the same calls with measurements enabled.
        for tool, repository, args, status in cases:
            with self.subTest(tool=tool.__name__, repository=repository, status=status):
                expected = tool(repository, *args)
                with patch.dict(os.environ, {"REVIEW_METRICS": str(events)}):
                    for _ in range(2):
                        self.assertEqual(tool(repository, *args), expected)

                # THEN: Each invocation has its own count, even for identical results.
                observed = [json.loads(line) for line in events.read_text().splitlines()]
                self.assertEqual(observed, [{
                    "event": "source", "tool": tool.__name__, "status": status,
                    "repository": repository if repository in self.roots else "unknown",
                    "chars": len(expected), "limited": False,
                }] * 2)
                events.unlink()

    def test_tool_limits_are_independent_of_status(self):
        # GIVEN: A file whose second line cannot fit in a read, and enough files to stop a scan.
        (self.roots["pr"] / "wide").write_text("hit\nhit" + "x" * 40_000)
        (self.roots["pr"] / "second").write_text("hit\n")
        (self.roots["pr"] / "large").write_bytes(b"hit" + b"x" * 2_000_000)
        events = self.root / "events"

        # WHEN: Hit line, file, result, scan and output bounds at their respective call sites.
        with patch.dict(os.environ, {"REVIEW_METRICS": str(events)}):
            read = source_context.read_source_file
            search = source_context.search_source_code
            results = [
                read("pr", "wide"), read("pr", "wide", 2), read("pr", "large"),
                search("pr", "hit", "large"),
                search("pr", "hit", "wide", 1), search("pr", "hit", "wide"),
                source_context.list_source_files("pr", max_entries=1),
            ]
            with patch.object(source_context, "_MAX_SCANNED_FILES", 1):
                results.append(search("pr", "no matches"))
            with patch.object(source_context, "_MAX_OUTPUT_CHARS", 3):
                results.append(search("pr", "hit", "second"))

        # THEN: A partial page retains its cursor and a rejected read remains an error.
        self.assertEqual(results[0], "1\thit\nNext line: 2")
        self.assertIn("Error: file exceeds the 2000000-byte search limit", results[3])
        self.assertIn("Search limit reached", results[-2])
        self.assertIn("Output truncated", results[-1])
        observed = [json.loads(line) for line in events.read_text().splitlines()]
        self.assertEqual([e["chars"] for e in observed], list(map(len, results)))
        self.assertTrue(all(e["limited"] for e in observed))
        self.assertEqual([e["status"] for e in observed], ["cursor"] + ["error"] * 3 + ["ok"] * 5)

    def test_directory_search_reports_skipped_files_once_even_without_matches(self):
        root = self.roots["pr"]
        (root / "small").write_text("hit")
        for name in ("large", "larger"):
            (root / name).write_text("too large")
        search = source_context.search_source_code
        with patch.object(source_context, "_MAX_FILE_BYTES", 3):
            self.assertEqual(search("pr", "missing", "small"), "")
            notice = "[Search incomplete: 2 files exceeded the file size limit.]"
            self.assertEqual(search("pr", "missing"), notice)
            matches = search("pr", "hit")
            self.assertEqual(matches.count(notice), 1)
            self.assertIn("small:1: hit", matches)

    def test_failed_telemetry_does_not_break_a_guidance_read(self):
        (self.roots["guidance"] / "AGENTS.md").write_text("rule\n", encoding="utf-8")
        with patch.dict(os.environ, {"REVIEW_METRICS": str(self.root)}):
            self.assertEqual(
                self.source_context.read_source_file("guidance", "AGENTS.md"),
                "1\trule\nEnd of file.",
            )

    def test_pages_reconstruct_complete_text_at_character_and_line_limits(self):
        lines = [f"{index}: " + "reference\ttext " * 20 for index in range(450)]
        lines[17] = ""
        original = "\n".join(lines) + "\n"
        for repository, root in self.roots.items():
            (root / "long.md").write_text(original, encoding="utf-8")
            for line_count in (25, 400):
                with self.subTest(repository=repository, line_count=line_count):
                    reconstructed = []
                    start_line = 1
                    while True:
                        page = self.source_context.read_source_file(
                            repository, "long.md", start_line, line_count
                        )
                        self.assertLessEqual(len(page), 40_000)
                        numbered, footer = page.splitlines()[:-1], page.splitlines()[-1]
                        self.assertGreater(len(numbered), 0)
                        self.assertLessEqual(len(numbered), line_count)
                        for offset, line in enumerate(numbered):
                            number, text = line.split("\t", 1)
                            self.assertEqual(int(number), start_line + offset)
                            reconstructed.append(text)
                        if footer == "End of file.":
                            break
                        self.assertEqual(footer, f"Next line: {start_line + len(numbered)}")
                        start_line += len(numbered)
                    self.assertEqual("\n".join(reconstructed) + "\n", original)

    def test_line_numbers_match_git_when_a_file_has_other_line_break_characters(self):
        path = self.roots["pr"] / "breaks.rs"
        path.write_bytes(
            "first\x0cstill first\u2028still first\r\nsecond\rstill second\n\nfourth".encode()
        )
        self.assertEqual(
            self.source_context.read_source_file("pr", "breaks.rs"),
            "1\tfirst\x0cstill first\u2028still first\n2\tsecond\rstill second\n3\t\n"
            "4\tfourth\nEnd of file.",
        )
        self.assertEqual(
            self.source_context.search_source_code("pr", "fourth"), "breaks.rs:4: fourth"
        )

    def test_eof_and_requested_line_count(self):
        path = self.roots["guidance"] / "short.md"
        path.write_text("first\nlast\n", encoding="utf-8")
        read = self.source_context.read_source_file
        self.assertEqual(read("guidance", "short.md", 1, 1), "1\tfirst\nNext line: 2")
        self.assertEqual(read("guidance", "short.md", 2, 1), "2\tlast\nEnd of file.")
        self.assertEqual(read("guidance", "short.md", 3), "End of file.")
        path.write_text("", encoding="utf-8")
        self.assertEqual(read("guidance", "short.md"), "End of file.")

    def test_single_line_fills_output_budget_or_returns_error(self):
        path = self.roots["guidance"] / "wide.md"
        text = "x" * (40_000 - len("1\t\nEnd of file."))
        path.write_text(text, encoding="utf-8")
        page = self.source_context.read_source_file("guidance", "wide.md")
        self.assertEqual(page, f"1\t{text}\nEnd of file.")
        self.assertEqual(len(page), 40_000)
        path.write_text(text + "x", encoding="utf-8")
        self.assertIn(
            "Error: source line 1 exceeds",
            self.source_context.read_source_file("guidance", "wide.md"),
        )

    def test_iceberg_reference_is_readable_and_wired_in_workflow(self):
        # GIVEN: an Iceberg format spec file inside the configured ICEBERG_SOURCE_ROOT.
        spec = self.roots["iceberg"] / "format" / "spec.md"
        spec.parent.mkdir(parents=True)
        spec.write_text("# Iceberg Table Spec V4\n", encoding="utf-8")

        # WHEN: listing, searching, and reading via repository="iceberg".
        listed = self.source_context.list_source_files("iceberg", "format")
        found = self.source_context.search_source_code("iceberg", "V4", "format")
        read = self.source_context.read_source_file("iceberg", "format/spec.md")

        # THEN: all three tools access the bounded iceberg checkout and ai-review.yml wires it.
        self.assertIn("format/spec.md", listed)
        self.assertIn("format/spec.md:1: # Iceberg Table Spec V4", found)
        self.assertIn("1\t# Iceberg Table Spec V4", read)
        workflow = yaml.safe_load(
            (Path(__file__).parents[2] / "workflows" / "ai-review.yml").read_text()
        )
        steps = workflow["jobs"]["review"]["steps"]
        checkout_step = next(
            step
            for step in steps
            if (step.get("with") or {}).get("repository") == "apache/iceberg"
        )
        self.assertTrue(checkout_step.get("continue-on-error"))
        self.assertEqual(checkout_step["with"]["sparse-checkout"], "format/spec.md")
        self.assertFalse(checkout_step["with"]["sparse-checkout-cone-mode"])
        self.assertFalse(checkout_step["with"]["persist-credentials"])
        checkout_path = checkout_step["with"]["path"]
        run_step = next(step for step in steps if step.get("id") == "run_review")
        self.assertEqual(
            run_step["env"]["ICEBERG_SOURCE_ROOT"],
            f"${{{{ github.workspace }}}}/{checkout_path}",
        )

    def test_oversized_line_in_mid_file_can_be_skipped(self):
        path = self.roots["guidance"] / "wide.md"
        path.write_text("first\n" + "x" * 40_000 + "\nlast\n", encoding="utf-8")
        read = self.source_context.read_source_file
        self.assertEqual(read("guidance", "wide.md"), "1\tfirst\nNext line: 2")
        self.assertEqual(
            read("guidance", "wide.md", 2),
            "Error: source line 2 exceeds the 40000-character output limit; continue from line 3",
        )
        self.assertEqual(read("guidance", "wide.md", 3), "3\tlast\nEnd of file.")

    def test_missing_binary_and_oversized_files_are_rejected(self):
        for repository, root in self.roots.items():
            with self.subTest(repository=repository):
                read = self.source_context.read_source_file
                self.assertTrue(read(repository, "missing.md").startswith("Error:"))
                (root / "binary.md").write_bytes(b"\x00")
                self.assertIn("binary files are not supported", read(repository, "binary.md"))
                (root / "large.md").write_bytes(b"x" * 2_000_001)
                self.assertIn("file exceeds", read(repository, "large.md"))

    def test_invalid_pagination_and_repository_are_rejected(self):
        (self.roots["guidance"] / "short.md").write_text("first\n", encoding="utf-8")
        for start_line, line_count in ((0, 1), (1, 0), (1, 1001)):
            with self.subTest(start_line=start_line, line_count=line_count):
                self.assertIn(
                    "Error: start_line must be positive",
                    self.source_context.read_source_file(
                        "guidance", "short.md", start_line, line_count
                    ),
                )
        self.assertIn(
            "repository must be", self.source_context.read_source_file("unknown", "missing.md")
        )
        with patch.dict(os.environ, {"GUIDANCE_SOURCE_ROOT": ""}):
            self.assertIn(
                "GUIDANCE_SOURCE_ROOT is not configured",
                self.source_context.read_source_file("guidance", "missing.md"),
            )
