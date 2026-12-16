"""Static integrity checks for AI reviewer prompts, symlinks, and repo path references."""

from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from markdown_utils import markdown_lines
finally:
    sys.path.pop(0)

REPO_ROOT = Path(__file__).resolve().parents[3]
REVIEWER_DIR = REPO_ROOT / ".github/omnigent/reviewer"
SKILL_DIR = REPO_ROOT / ".agents/skills/delta-kernel-review"
SHARED_DIR = REVIEWER_DIR / "shared"

_PLACEHOLDER_RE = re.compile(r"\$\{([A-Za-z0-9_]+)\}")
_REPO_PATH_RE = re.compile(
    r"`((?:\.github/omnigent|\.agents|AGENTS|kernel|ffi|default-engine|unified-kernel)/"
    r"[A-Za-z0-9_./*-]+)`"
)
# Synthetic illustration paths used in format examples rather than real repo files.
_EXAMPLE_PATHS = {
    "kernel/src/file.rs",
    "kernel/src/example.rs",
}
_FORBIDDEN_TOKENS = (
    "$WORKSPACE/",
    "UNCHANGED_READ",
    "**VALID:**",
    "**INVALID:**",
    "**UNVERIFIED:**",
)


class PromptLintTest(unittest.TestCase):
    def _prompt_files(self) -> list[Path]:
        files = sorted((SKILL_DIR / "references").glob("*.md"))
        files.extend(sorted((SKILL_DIR / "references/shared").glob("*.md")))
        return files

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

    def test_all_prompt_placeholders_resolve_to_shared_blocks(self) -> None:
        known_shared = {path.stem for path in SHARED_DIR.glob("*.md")}
        self.assertTrue(known_shared)
        for prompt_path in self._prompt_files():
            text = prompt_path.read_text(encoding="utf-8")
            for match in _PLACEHOLDER_RE.finditer(text):
                name = match.group(1)
                with self.subTest(prompt=prompt_path.name, placeholder=name):
                    self.assertIn(name, known_shared)

    def test_read_only_ci_prompts_omit_forbidden_tokens(self) -> None:
        for prompt_path in self._prompt_files():
            text = prompt_path.read_text(encoding="utf-8")
            for token in _FORBIDDEN_TOKENS:
                with self.subTest(prompt=prompt_path.name, token=token):
                    self.assertNotIn(token, text)

    def test_backtick_repo_paths_in_reviewer_prompts_exist(self) -> None:
        for prompt_path in self._prompt_files():
            text = prompt_path.read_text(encoding="utf-8")
            for _, line, fence in markdown_lines(text):
                if fence is not None:
                    continue
                for match in _REPO_PATH_RE.finditer(line):
                    rel = match.group(1).rstrip("/")
                    if "*" in rel or rel in _EXAMPLE_PATHS:
                        continue
                    with self.subTest(prompt=prompt_path.name, path=rel):
                        self.assertTrue(
                            (REPO_ROOT / rel).exists(),
                            f"{prompt_path.relative_to(REPO_ROOT)} references missing path `{rel}`",
                        )


if __name__ == "__main__":
    unittest.main()
