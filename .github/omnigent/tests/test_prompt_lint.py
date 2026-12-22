"""Static integrity checks for AI reviewer prompts, symlinks, and repo path references."""

from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    import prepare_reviewer
    from markdown_utils import markdown_lines
finally:
    sys.path.pop(0)

REPO_ROOT = Path(__file__).resolve().parents[3]
REVIEWER_DIR = REPO_ROOT / ".github/omnigent/reviewer"
SKILL_DIR = REPO_ROOT / ".agents/skills/delta-kernel-review"
SHARED_DIR = REVIEWER_DIR / "shared"

# Intentional allowlist of checked-in repo prefixes and root guidance docs referenced by prompts.
_REPO_PATH_RE = re.compile(
    r"`((?:(?:\.github/omnigent|\.github/workflows|\.agents|AGENTS|kernel|ffi|"
    r"default-engine|unified-kernel|test-utils)/[A-Za-z0-9_./*-]+)|"
    r"(?:AGENTS|CLAUDE|AI_POLICY)\.md)(?::\d+(?:-\d+)?)?`"
)
_FORBIDDEN_TOKENS = (
    "$WORKSPACE/",
    "UNCHANGED_READ",
    "**VALID:**",
    "**INVALID:**",
    "**UNVERIFIED:**",
)


def _extract_repo_paths(text: str) -> list[str]:
    """Return non-wildcard allowlisted repository paths referenced outside fenced code blocks."""
    paths = []
    for _, line, fence in markdown_lines(text):
        if fence is not None:
            continue
        for match in _REPO_PATH_RE.finditer(line):
            rel = match.group(1).rstrip("/")
            if "*" not in rel:
                paths.append(rel)
    return paths


class PromptLintTest(unittest.TestCase):
    def _prompt_files(self) -> list[Path]:
        files = sorted((SKILL_DIR / "references").glob("*.md"))
        files.extend(sorted((SKILL_DIR / "references/shared").glob("*.md")))
        self.assertIn(SKILL_DIR / "references/orchestrator.md", files)
        self.assertIn(SKILL_DIR / "references/shared/review_rules.md", files)
        return files

    def test_extract_repo_paths_detects_missing_paths_and_skips_fences(self) -> None:
        # GIVEN: sample text with valid, line-suffixed, trailing-slash, wildcard, missing, fenced.
        sample = (
            "Read `AGENTS.md`, `kernel/tests/`, `kernel/src/*.rs`, "
            "and `kernel/src/error.rs:10-20`.\n"
            "Missing `kernel/src/does_not_exist.rs`.\n"
            "```text\n`kernel/src/fenced_example.rs`\n```\n"
        )

        # WHEN: extracting repository paths outside fenced code blocks.
        extracted = _extract_repo_paths(sample)

        # THEN: unfenced non-wildcard paths (normalized) are returned and fenced/wildcard skipped.
        self.assertEqual(
            extracted,
            ["AGENTS.md", "kernel/tests", "kernel/src/error.rs", "kernel/src/does_not_exist.rs"],
        )

    def test_all_reviewer_symlinks_resolve_inside_repo(self) -> None:
        symlinks = [
            path
            for root in (REVIEWER_DIR, SKILL_DIR)
            for path in sorted(root.rglob("*"))
            if path.is_symlink()
        ]
        self.assertTrue(symlinks)
        for link in symlinks:
            with self.subTest(link=str(link.relative_to(REPO_ROOT))):
                resolved = link.resolve(strict=True)
                self.assertTrue(resolved.is_file() or resolved.is_dir())
                self.assertTrue(resolved.is_relative_to(REPO_ROOT))

    def test_all_prompts_expand_cleanly_with_prepare_reviewer(self) -> None:
        expanded_any = False
        for prompt_path in sorted((SKILL_DIR / "references").glob("*.md")):
            text = prompt_path.read_text(encoding="utf-8")
            with self.subTest(prompt=prompt_path.name):
                expanded = prepare_reviewer.expand_instructions(text, SHARED_DIR)
                if expanded != text:
                    expanded_any = True
        self.assertTrue(expanded_any)
        for shared_path in sorted((SKILL_DIR / "references/shared").glob("*.md")):
            with self.subTest(shared=shared_path.name):
                for line in shared_path.read_text(encoding="utf-8").splitlines():
                    self.assertFalse(
                        line.startswith("${"),
                        f"Nested placeholder in shared block {shared_path.name}: {line}",
                    )

    def test_read_only_ci_prompts_omit_forbidden_tokens(self) -> None:
        for prompt_path in self._prompt_files():
            text = prompt_path.read_text(encoding="utf-8")
            for token in _FORBIDDEN_TOKENS:
                with self.subTest(prompt=prompt_path.name, token=token):
                    self.assertNotIn(token, text)

    def test_backtick_repo_paths_in_reviewer_prompts_exist(self) -> None:
        extracted_by_file: dict[str, list[str]] = {}
        for prompt_path in self._prompt_files():
            text = prompt_path.read_text(encoding="utf-8")
            paths = _extract_repo_paths(text)
            extracted_by_file[prompt_path.name] = paths
            for rel in paths:
                with self.subTest(prompt=prompt_path.name, path=rel):
                    self.assertTrue(
                        (REPO_ROOT / rel).exists(),
                        f"{prompt_path.relative_to(REPO_ROOT)} references missing path `{rel}`",
                    )
        self.assertIn("AGENTS/testing.md", extracted_by_file.get("test-coverage-reviewer.md", []))


if __name__ == "__main__":
    unittest.main()
