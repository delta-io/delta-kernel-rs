import ast
import json
import re
import subprocess
import sys
import unittest
from pathlib import Path

import yaml

OMNIGENT = Path(__file__).resolve().parents[1]
WORKFLOWS = OMNIGENT.parent / "workflows"
SMOKE_JOBS = (
    "omnigent-verdict-approve-smoke",
    "omnigent-verdict-verify-smoke",
    "omnigent-review-install-smoke",
)
# Review-only lazy third-party imports permitted inside modules imported by verdict.py.
ALLOWED_LAZY_IMPORTS = {("review_events.py", "roles", "yaml")}
# Review-only functions in shared modules that verdict paths must never call.
REVIEW_ONLY_FUNCTIONS = {
    ("review_events.py", "roles"),
    ("reviewer_result.py", "validate_reviewer_result"),
}
SHELL_PREFIX_WORDS = {"if", "then", "elif", "else", "do", "while", "until", "!"}
GITHUB_PATH_TARGET = re.compile(r"^\$\{?GITHUB_PATH\}?$")


def shell_commands(run):
    """Split a shell script into command token lists of (text, quote_kind).

    `quote_kind` is 'none', 'single' (all single-quoted, no $ expansion), or 'other'.
    Handles comments, backslash continuations, unquoted >> operators, and unquoted heredocs.
    """
    joined = re.sub(r"\\\n", " ", run)
    commands = []
    current = []
    buf = []
    in_token = False
    has_unquoted = False
    has_double = False
    has_single = False
    quote = None
    heredocs = []  # list of (delimiter, strip_tabs) pending after next newline
    i = 0
    n = len(joined)

    def flush_token():
        nonlocal in_token, has_unquoted, has_double, has_single
        if not in_token:
            return
        text = "".join(buf)
        buf.clear()
        if not has_single and not has_double:
            kind = "none"
        elif has_single and not has_unquoted and not has_double:
            kind = "single"
        else:
            kind = "other"
        if current and current[-1] in (("<<", "op"), ("<<-", "op")):
            heredocs.append((text, current[-1][0] == "<<-"))
        current.append((text, kind))
        in_token = False
        has_unquoted = False
        has_double = False
        has_single = False

    def flush_command():
        flush_token()
        if current:
            commands.append(list(current))
            current.clear()

    while i < n:
        ch = joined[i]
        if quote is not None:
            if ch == "\\" and quote == '"' and i + 1 < n:
                buf.append(joined[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
            else:
                buf.append(ch)
            i += 1
            continue
        if ch == "#" and not in_token:
            while i < n and joined[i] != "\n":
                i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            in_token = True
            if ch == "'":
                has_single = True
            else:
                has_double = True
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            buf.append(joined[i + 1])
            in_token = True
            has_unquoted = True
            i += 2
            continue
        if ch in (" ", "\t", "\r"):
            flush_token()
            i += 1
            continue
        if ch == "\n":
            flush_command()
            i += 1
            # Consume any pending heredoc bodies starting on the next line.
            for delim, strip_tabs in heredocs:
                while i < n:
                    nl = joined.find("\n", i)
                    end = n if nl == -1 else nl
                    line = joined[i:end]
                    i = n if nl == -1 else nl + 1
                    candidate = line.lstrip("\t") if strip_tabs else line
                    if candidate == delim:
                        break
            heredocs.clear()
            continue
        if ch in (";", "|", "&"):
            flush_command()
            if ch in ("|", "&") and i + 1 < n and joined[i + 1] == ch:
                i += 2
            else:
                i += 1
            continue
        if ch == ">" and i + 1 < n and joined[i + 1] == ">":
            flush_token()
            current.append((">>", "op"))
            i += 2
            continue
        if ch == "<" and i + 1 < n and joined[i + 1] == "<":
            flush_token()
            if i + 2 < n and joined[i + 2] == "<":
                current.append(("<<<", "op"))
                i += 3
            elif i + 2 < n and joined[i + 2] == "-":
                current.append(("<<-", "op"))
                i += 3
            else:
                current.append(("<<", "op"))
                i += 2
            continue
        buf.append(ch)
        in_token = True
        has_unquoted = True
        i += 1
    flush_command()
    return commands


def _strip_shell_prefixes(tokens):
    index = 0
    while index < len(tokens):
        tok, kind = tokens[index]
        if kind == "none" and tok in SHELL_PREFIX_WORDS:
            index += 1
        elif (kind != "single" and "=" in tok and not tok.startswith("-")
              and tok.split("=", 1)[0].isidentifier()):
            index += 1
        else:
            break
    return [tok for tok, _ in tokens[index:]]


def package_install_scope(tokens):
    """Return 'now', 'next_step', or None for whether tokens install into subsequent python3."""
    cmd = _strip_shell_prefixes(tokens)
    if not cmd:
        return None
    if cmd[0] == "pip" and len(cmd) >= 2 and cmd[1] == "install":
        rest = cmd[2:]
    elif cmd[:3] == ["uv", "pip", "install"]:
        rest = cmd[3:]
    elif cmd[0] == "python3":
        pos = 1
        while pos < len(cmd) and cmd[pos].startswith("-") and cmd[pos] != "-m":
            pos += 1
        if cmd[pos:pos + 3] != ["-m", "pip", "install"]:
            return None
        rest = cmd[pos + 3:]
    else:
        return None
    if any(arg in ("-t", "--target", "--prefix")
           or arg.startswith(("-t", "--target=", "--prefix="))
           for arg in rest):
        return None
    if any(arg in ("-p", "--python") or arg.startswith(("-p", "--python=")) for arg in rest):
        return "next_step"
    return "now"


def omnigent_script(tokens):
    cmd = _strip_shell_prefixes(tokens)
    if not cmd or cmd[0] != "python3":
        return None
    pos = 1
    while pos < len(cmd) and cmd[pos].startswith("-"):
        if cmd[pos] in ("-c", "-m"):
            return None
        pos += 1
    if pos < len(cmd) and cmd[pos].startswith(".github/omnigent/") and cmd[pos].endswith(".py"):
        return cmd[pos].removeprefix(".github/omnigent/")
    return None


def _appends_venv_to_github_path(tokens, venv_dirs):
    """Return True when an unquoted >> redirect appends one of venv_dirs to $GITHUB_PATH."""
    redirect_idx = None
    for idx, (tok, kind) in enumerate(tokens):
        if kind == "op" and tok == ">>" and idx + 1 < len(tokens):
            target, target_kind = tokens[idx + 1]
            if target_kind != "single" and GITHUB_PATH_TARGET.match(target):
                redirect_idx = idx
                break
    if redirect_idx is None:
        return False
    args = [tok for tok, kind in tokens[:redirect_idx] if kind != "op"]
    for venv_dir in venv_dirs:
        norm = venv_dir.rstrip("/")
        for arg in args:
            cleaned = arg.rstrip("/")
            if cleaned == norm or cleaned.endswith("/" + norm):
                return True
    return False


def _extract_python_venv_dirs(tokens):
    cmd = [tok for tok, _ in tokens]
    dirs = []
    for i, tok in enumerate(cmd):
        if tok in ("-p", "--python") and i + 1 < len(cmd):
            dirs.append(str(Path(cmd[i + 1]).parent))
        elif tok.startswith("--python="):
            dirs.append(str(Path(tok.split("=", 1)[1]).parent))
        elif tok.startswith("-p") and len(tok) > 2:
            dirs.append(str(Path(tok[2:]).parent))
    return dirs


def stdlib_scripts(workflow):
    for job_name, job in workflow["jobs"].items():
        installed_conditions = set()
        for step in job["steps"]:
            step_if = step.get("if")
            step_installed = any(
                cond is None or (isinstance(step_if, str) and cond in step_if)
                for cond in installed_conditions
            )
            run = step.get("run", "")
            venv_dirs = []
            added_to_path = False
            if_depth = 0
            for tokens in shell_commands(run):
                head_tok, head_kind = tokens[0]
                if head_kind == "none" and head_tok == "fi":
                    if_depth = max(0, if_depth - 1)
                    continue
                if head_kind == "none" and head_tok == "if":
                    if_depth += 1
                if not step_installed:
                    script = omnigent_script(tokens)
                    if script:
                        yield job_name, script
                if if_depth == 0:
                    scope = package_install_scope(tokens)
                    if scope == "now":
                        step_installed = True
                        installed_conditions.add(step_if)
                    elif scope == "next_step":
                        venv_dirs.extend(_extract_python_venv_dirs(tokens))
                    if venv_dirs and _appends_venv_to_github_path(tokens, venv_dirs):
                        added_to_path = True
            if added_to_path:
                installed_conditions.add(step_if)


def iter_imports_with_scope(node, scope="<module>"):
    if isinstance(node, ast.Import):
        for alias in node.names:
            yield scope, alias.name.split(".", 1)[0]
        return
    if isinstance(node, ast.ImportFrom):
        if node.level == 0 and node.module:
            yield scope, node.module.split(".", 1)[0]
        return
    next_scope = node.name if isinstance(
        node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
    ) else scope
    for child in ast.iter_child_nodes(node):
        yield from iter_imports_with_scope(child, next_scope)


class WorkflowSmokeTest(unittest.TestCase):
    @staticmethod
    def workflow(name):
        return yaml.safe_load((WORKFLOWS / name).read_text())

    def test_workflow_scripts_run_without_packages_until_an_install_step(self):
        discovered = set()
        for name in ("ai-verdict.yml", "ai-review.yml"):
            for job, script in stdlib_scripts(self.workflow(name)):
                discovered.add((name, job, script))
                with self.subTest(workflow=name, job=job, script=script):
                    self.assertTrue((OMNIGENT / script).is_file(), script)
                    module = script.removesuffix(".py").replace("/", ".")
                    result = subprocess.run(
                        [sys.executable, "-E", "-S", "-c", f"import {module}"],
                        cwd=OMNIGENT, capture_output=True, text=True, timeout=30, check=False,
                    )
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue({("ai-verdict.yml", "verify", "verdict.py"),
                         ("ai-verdict.yml", "approve", "verdict.py")} <= discovered)

    def test_scanner_tracks_package_installation_per_job_and_in_step_order(self):
        for install in ("python3 -m pip install PyYAML", "uv pip install -r requirements.txt"):
            with self.subTest(install=install):
                workflow = {"jobs": {
                    "installed": {"steps": [
                        {"run": "python3 .github/omnigent/review_scope.py"},
                        {"run": install},
                        {"run": "python3 .github/omnigent/prepare_reviewer.py"},
                    ]},
                    "stdlib": {"steps": [{"run": "python3 .github/omnigent/verdict.py approve"}]},
                }}
                self.assertEqual(list(stdlib_scripts(workflow)), [
                    ("installed", "review_scope.py"), ("stdlib", "verdict.py"),
                ])
        for command in ("python3 -u .github/omnigent/pre-install.py",
                        "python3 -u '.github/omnigent/pre-install.py'",
                        'python3 -u -E ".github/omnigent/pre-install.py"'):
            with self.subTest(command=command):
                workflow = {"jobs": {
                    "mixed": {"steps": [{"run": "\n".join([
                        "  # pip install ignored; also ignore <<EOF in comments",
                        "  # " + command,
                        'echo "pip install PyYAML" "<<EOF"',
                        'read -r status <<< ready',
                        'echo ";" pip install PyYAML',
                        'echo "" pip install PyYAML',
                        'echo "status; pip install PyYAML && true"',
                        "true # note; pip install PyYAML",
                        "pip install --target /tmp/tools PyYAML",
                        "pip install -t/tmp/tools PyYAML",
                        "uv pip install --python /tmp/venv/bin/python PyYAML",
                        "uv pip install -p/tmp/venv2/bin/python PyYAML",
                        'echo "/tmp/venv/bin >> $GITHUB_PATH"',
                        "echo '/tmp/venv/bin' >> '$GITHUB_PATH'",
                        "# Do not add /tmp/venv/bin to GITHUB_PATH yet",
                        "cat <<'EOF'\npip install PyYAML\nEOF",
                        "if false; then\n  printf '%s\\n' fi\n  pip install PyYAML\nfi",
                        'MODE="full review" ' + command,
                        "pip install PyYAML", command,
                    ])}]},
                    "venv_step": {"steps": [
                        {"run": "\n".join([
                            "uv pip install --python .venv/bin/python PyYAML",
                            command,
                            'echo "$PWD/.venv/bin">>"$GITHUB_PATH"',
                        ])},
                        {"run": "python3 .github/omnigent/prepare_reviewer.py"},
                    ]},
                    "conditional_step": {"steps": [
                        {"if": "inputs.install == true", "run": "pip install PyYAML"},
                        {"run": "python3 .github/omnigent/review_scope.py"},
                    ]},
                    "conditional": {"steps": [{"run": (
                        "true # comment\n"
                        "if ! python3 .github/omnigent/review_metrics.py; then true; fi"
                    )}]},
                    "continued": {"steps": [{"run": "python3 \\\n  .github/omnigent/verdict.py"}]},
                    "installed": {"steps": [{"run": "pip install PyYAML\n" + command}]},
                }}
                self.assertEqual(list(stdlib_scripts(workflow)), [
                    ("mixed", "pre-install.py"),
                    ("venv_step", "pre-install.py"),
                    ("conditional_step", "review_scope.py"),
                    ("conditional", "review_metrics.py"),
                    ("continued", "verdict.py"),
                ])

    def test_verdict_reachable_modules_have_no_unexpected_third_party_imports(self):
        stdlib = sys.stdlib_module_names | set(sys.builtin_module_names)
        blocked_names = {func for _, func in REVIEW_ONLY_FUNCTIONS}
        blocked_imports = {(filename.removesuffix(".py"), func)
                           for filename, func in REVIEW_ONLY_FUNCTIONS}
        pending = [OMNIGENT / "verdict.py"]
        seen = set()

        def check_refs(node, filename, scope):
            if (filename, scope) in REVIEW_ONLY_FUNCTIONS:
                return
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    self.assertNotEqual(node.func.id, "__import__",
                                        f"dynamic __import__ in {filename}:{scope}")
                elif isinstance(node.func, ast.Attribute):
                    self.assertNotEqual(node.func.attr, "__import__",
                                        f"dynamic __import__ in {filename}:{scope}")
            if isinstance(node, ast.Attribute):
                self.assertNotIn(node.attr, blocked_names,
                                 f"{filename}:{scope} references review-only .{node.attr}")
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                self.assertNotIn(node.id, blocked_names,
                                 f"{filename}:{scope} references review-only {node.id}")
            next_scope = node.name if isinstance(
                node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
            ) else scope
            for child in ast.iter_child_nodes(node):
                check_refs(child, filename, next_scope)

        while pending:
            path = pending.pop()
            if path in seen:
                continue
            seen.add(path)
            tree = ast.parse(path.read_text(), filename=str(path))
            for scope, module in iter_imports_with_scope(tree):
                self.assertNotEqual(module, "importlib",
                                    f"dynamic import via importlib in {path.name}:{scope}")
                local = OMNIGENT / f"{module}.py"
                if local.is_file():
                    pending.append(local)
                    continue
                if module in stdlib:
                    continue
                key = (path.name, scope, module)
                self.assertIn(key, ALLOWED_LAZY_IMPORTS,
                              f"unexpected third-party import {key} reachable from verdict.py")
            # Block verdict-reachable modules (except modules owning review-only functions)
            # from importing review-only helpers, and block any non-review-only scope from
            # calling them directly or through a wrapper.
            owns_review_only = any(owner == path.name for owner, _ in REVIEW_ONLY_FUNCTIONS)
            if not owns_review_only:
                for node in ast.walk(tree):
                    if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                        for alias in node.names:
                            self.assertNotIn(
                                (node.module, alias.name), blocked_imports,
                                f"{path.name} imports review-only helper "
                                f"{node.module}.{alias.name}",
                            )
            check_refs(tree, path.name, "<module>")
        self.assertIn(OMNIGENT / "review_events.py", seen)

    def test_verdict_imports_stay_within_stdlib_and_the_sparse_checkout(self):
        result = subprocess.run(
            [sys.executable, "-E", "-S", "-c", "import json, sys, verdict; "
             "print(json.dumps({name: module.__file__ for name, module in sys.modules.items() "
             "if getattr(module, '__file__', None)}))"],
            cwd=OMNIGENT, capture_output=True, text=True, timeout=30, check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        allowed = (Path(sys.base_prefix).resolve(), Path(sys.prefix).resolve(), OMNIGENT)
        modules = json.loads(result.stdout)
        self.assertIn("verdict", modules)
        self.assertIn("review_events", modules)
        for name, filename in modules.items():
            with self.subTest(module=name, filename=filename):
                path = Path(filename).resolve()
                self.assertTrue(any(path.is_relative_to(root) for root in allowed), str(path))

    def test_build_smoke_jobs_are_path_filtered_pinned_and_read_only(self):
        workflow = self.workflow("build.yml")
        for event in workflow[True].values():
            if isinstance(event, dict):
                self.assertNotIn("paths", event)
                self.assertNotIn("paths-ignore", event)
        jobs = workflow["jobs"]
        changes = jobs["omnigent-infra-changes"]
        self.assertEqual(changes["if"], "github.event.deleted != true")
        self.assertEqual(changes["outputs"], {"changed": "${{ steps.filter.outputs.omnigent }}"})
        filters = next(step for step in changes["steps"] if step.get("id") == "filter")
        self.assertEqual(filters["uses"],
                         "dorny/paths-filter@de90cc6fb38fc0963ad72b210f1f284cd68cea36")
        self.assertEqual(filters["with"]["token"], "")
        unified = next(step for step in jobs["unified-kernel-changes"]["steps"]
                       if step.get("id") == "filter")
        self.assertEqual(filters["with"]["base"], unified["with"]["base"])
        self.assertEqual(set(yaml.safe_load(filters["with"]["filters"])["omnigent"]), {
            ".github/omnigent/**", ".github/workflows/ai-review.yml",
            ".github/workflows/ai-verdict.yml", ".github/workflows/build.yml",
        })
        for name in ("omnigent-infra-changes", *SMOKE_JOBS):
            with self.subTest(job=name):
                job = jobs[name]
                self.assertEqual(job["runs-on"], "ubuntu-latest")
                self.assertEqual(job["permissions"], {"contents": "read"})
                if name in SMOKE_JOBS:
                    self.assertEqual(job["needs"], "omnigent-infra-changes")
                    self.assertEqual(job["if"],
                                     "needs.omnigent-infra-changes.outputs.changed == 'true'")
                for step in job["steps"]:
                    if "uses" in step:
                        self.assertRegex(step["uses"], r"@[0-9a-f]{40}$")
                        if step["uses"].startswith("actions/checkout@"):
                            self.assertIs(step["with"]["persist-credentials"], False)

    def test_build_smoke_jobs_keep_distinct_runner_dependency_boundaries(self):
        jobs = self.workflow("build.yml")["jobs"]
        approve = jobs[SMOKE_JOBS[0]]
        checkout = next(step for step in approve["steps"]
                        if step.get("uses", "").startswith("actions/checkout@"))
        self.assertEqual(checkout["with"]["sparse-checkout"], ".github/omnigent")
        self.assertNotIn("setup-python", json.dumps(approve))
        for name in SMOKE_JOBS[:2]:
            steps = jobs[name]["steps"]
            runs = "\n".join(step.get("run", "") for step in steps)
            self.assertFalse(any(package_install_scope(cmd) for cmd in shell_commands(runs)))
            self.assertIn("python3 -m unittest discover -s .github/omnigent/tests "
                          "-p test_verdict_smoke.py", runs)
        self.assertNotIn("npm", json.dumps(approve))
        verify = jobs[SMOKE_JOBS[1]]
        for action, version in (("setup-python", "3.12"), ("setup-node", "22")):
            setup = next(step for step in verify["steps"] if action in step.get("uses", ""))
            self.assertIn(version, setup["with"].values())
            self.assertNotIn("cache", setup["with"])
        install = next(step for step in verify["steps"] if "npm ci" in step.get("run", ""))
        self.assertEqual(install["working-directory"], ".github/omnigent")
        self.assertIn(".github/omnigent/node_modules/.bin/claude --version", json.dumps(verify))
        setup_uv = next(step for step in jobs[SMOKE_JOBS[2]]["steps"]
                        if "setup-uv" in step.get("uses", ""))
        self.assertIs(setup_uv["with"]["enable-cache"], False)
        review = json.dumps(jobs[SMOKE_JOBS[2]])
        for contract in ("setup-python", "setup-uv", "uv venv", "--require-hashes",
                         "requirements-build.txt", "--no-build-isolation", "requirements.txt",
                         "omnigent.cli", "prepare_reviewer", "review_scope", "finding_publication",
                         "review_metrics", "review_events.roles()"):
            self.assertIn(contract, review)


if __name__ == "__main__":
    unittest.main()
