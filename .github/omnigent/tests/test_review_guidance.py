"""Exercise selected patch paths and scoped guides in a staged Markdown tree, without GitHub."""

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from review_guidance import discover_guidance, parse_patch_paths
    from review_metrics import guidance_summary, record_guidance
    from source_context import read_source_file
finally:
    sys.path.pop(0)


class ReviewGuidanceTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / "snapshot"
        self.write("AGENTS.md", "Root instructions")
        self.write("CLAUDE.md", "@AGENTS.md\n")

    def write(self, path, content="A trusted instruction"):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)

    def test_guides_follow_the_selected_range_and_preserve_alias_scopes(self):
        # GIVEN: Two siblings share one guide, and only one has an additional local convention.
        self.write("ffi/AGENTS.md", "Read AGENTS/testing.md for tests.")
        self.write("AGENTS/testing.md")
        self.write("ffi/CLAUDE.md", "@AGENTS.md\nExtra rules")
        (self.root / "native").mkdir()
        (self.root / "native/CLAUDE.md").symlink_to("AGENTS.md")
        (self.root / "native/AGENTS.md").symlink_to("../ffi/AGENTS.md")
        self.write("native/c/AGENTS.md")
        self.write("native/c/CLAUDE.md", "@AGENTS.md\n")
        full = (
            "diff --git a/ffi/src/lib.rs b/ffi/src/lib.rs\n"
            "diff --git a/native/c/helper.c b/native/c/helper.c\n"
        )
        # WHEN: The update touches only the native subtree.
        files = [{"filename": f"native/c/{name}", "status": "modified"} for name in ("a", "b")]
        update = discover_guidance(self.root, full, files)
        all_changes = discover_guidance(self.root, full, None)

        # THEN: The canonical target supplies the aliased rule only within the selected scopes.
        self.assertEqual(update.guides, {
            "ffi/AGENTS.md": ["native"], "native/c/AGENTS.md": ["native/c"],
        })
        self.assertEqual(all_changes.guides, {
            "ffi/AGENTS.md": ["ffi", "native"], "ffi/CLAUDE.md": ["ffi"],
            "native/c/AGENTS.md": ["native/c"],
        })
        self.assertEqual(all_changes.gaps, [])
        self.assertEqual(all_changes.text.count("ffi/AGENTS.md"), 1)
        self.assertNotIn("Extra rules", all_changes.text)
        self.assertEqual(discover_guidance(self.root, full, files[::-1]), update)

    def test_full_paths_cover_quoted_binary_files_moves_deletions_and_hunk_content(self):
        diff = (
            'diff --git "a/caf\\303\\251/x" "b/caf\\303\\251/x"\n'
            'Binary files differ\n'
            'diff --git a/old dir/x b/new dir/y\n'
            'similarity index 100%\nrename from old dir/x\nrename to new dir/y\n'
            'diff --git a/gone/item b/gone/item\ndeleted file mode 100644\n'
            '--- a/gone/item\n+++ /dev/null\n@@ -1 +0,0 @@\n--- a/unrelated/item\n'
            'diff --git a/new/image b/new/image\nnew file mode 100644\n'
            'Binary files /dev/null and b/new/image differ\n'
        )
        self.assertEqual(parse_patch_paths(diff), [
            ("café/x", "café/x"), ("old dir/x", "new dir/y"),
            ("gone/item", None), (None, "new/image"),
        ])

    def test_root_alias_and_distinct_claude_guide(self):
        # GIVEN: Both root guides resolve to the same instructions.
        (self.root / "AGENTS.md").rename(self.root / "policy.md")
        (self.root / "AGENTS.md").symlink_to("policy.md")
        # WHEN: Discovery follows the root redirect and symlink.
        result = discover_guidance(self.root, "", [{"filename": "x"}])
        # THEN: The root instructions already in the task need no extra read.
        self.assertEqual(result.guides, {})

        # WHEN: CLAUDE.md adds an independent rule.
        self.write("CLAUDE.md", "@AGENTS.md\nExtra rule")
        result = discover_guidance(self.root, "", [{"filename": "x"}])
        # THEN: Reviewers must read the additional root guide.
        self.assertEqual(result.guides, {"CLAUDE.md": ["."]})

    def test_guide_read_through_alias_counts_as_one_complete_read(self):
        # GIVEN: The selected directory guide points to a shared file.
        self.write("shared.md")
        (self.root / "lib").mkdir()
        (self.root / "lib/AGENTS.md").symlink_to("../shared.md")
        events = self.root.parent / "events"
        guides = discover_guidance(self.root, "", [{"filename": "lib/file"}])

        # WHEN: The reader requests the alias instead of the canonical name.
        with patch.dict(
            os.environ, REVIEW_METRICS=str(events), GUIDANCE_SOURCE_ROOT=str(self.root)
        ):
            record_guidance("a" * 40, "Root instructions", guides)
            read_source_file("guidance", "lib/AGENTS.md")
        report = guidance_summary(list(map(json.loads, events.read_text().splitlines())), "full")

        # THEN: The report credits the single read to the selected file.
        self.assertIn("pages 1, single reads from start through EOF 1", "\n".join(report))

    def test_previous_filename_and_removed_file_select_old_guidance(self):
        for directory in ("old", "new", "removed"):
            self.write(f"{directory}/AGENTS.md")
        files = [
            {"filename": "new/file", "previous_filename": "old/file", "status": "renamed"},
            {"filename": "removed/file", "status": "removed"},
        ]
        self.assertEqual(discover_guidance(self.root, "", files).guides, {
            "new/AGENTS.md": ["new"], "old/AGENTS.md": ["old"],
            "removed/AGENTS.md": ["removed"],
        })

    def test_proposed_guide_cannot_supply_its_own_instructions(self):
        self.write("trusted/AGENTS.md")
        diff = (
            "diff --git a/trusted/AGENTS.md b/trusted/AGENTS.md\n"
            "--- a/trusted/AGENTS.md\n+++ b/trusted/AGENTS.md\n@@ -1 +1 @@\n-old\n+new rule\n"
            "diff --git a/proposed/AGENTS.md b/proposed/AGENTS.md\nnew file mode 100644\n"
        )
        result = discover_guidance(self.root, diff, None)
        self.assertEqual(result.guides, {"trusted/AGENTS.md": ["trusted"]})
        self.assertNotIn("new rule", result.text)
        self.assertEqual(discover_guidance(self.root, "", []).text, "")

    def test_unreadable_guides_leave_other_scopes_available(self):
        # GIVEN: A valid parent guide coexists with a missing target, cycle and escaping link.
        self.write("lib/AGENTS.md")
        self.write("lib/missing/CLAUDE.md", "@AGENTS.md")
        self.write("lib/loop/CLAUDE.md", "@AGENTS.md")
        (self.root / "lib/loop/AGENTS.md").symlink_to("CLAUDE.md")
        (self.root.parent / "outside.md").write_text("outside")
        (self.root / "lib/CLAUDE.md").symlink_to("../../outside.md")
        files = [{"filename": f"lib/{d}/x", "status": "modified"} for d in ("loop", "missing")]
        # WHEN: Both subtrees have changes.
        result = discover_guidance(self.root, "", files)
        # THEN: Report gaps without losing the parent guide or disclosing invalid paths.
        self.assertEqual(result.guides, {"lib/AGENTS.md": ["lib"]})
        self.assertTrue(result.gaps)
        self.assertNotIn("outside.md", result.text)
        self.assertNotIn("loop/x", result.text)

    def test_incomplete_or_invalid_paths_report_gaps_without_echoing_input(self):
        for diff, files in (
            ("diff --git unknown", None), ("+unknown", None),
            ("", [{"filename": "../unknown/x"}]), ("", [{"filename": "/unknown/x"}]),
            ("", [{"filename": "unknown/x", "status": "renamed"}]),
            ("", [{"filename": "unknown/x", "status": "modified"}] * 300),
        ):
            with self.subTest(diff=diff, count=len(files or [])):
                result = discover_guidance(self.root, diff, files)
                self.assertTrue(result.gaps)
                self.assertNotIn("unknown/x", result.text)
