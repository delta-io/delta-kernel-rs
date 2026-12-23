"""Check which trusted reference guides reach the classifier and invalidate cached judgments."""

import os
from unittest.mock import patch

from classifier_answers import answer
from classifier_fixture import AssessmentTestCase, WORKFLOW


TEST_GUIDE = "AGENTS/testing.md"
NAMING_GUIDE = "AGENTS/api-naming.md"
RUST_GUIDES = {TEST_GUIDE, NAMING_GUIDE}
TEST_FILE = "kernel/tests/case.rs"


class ReferencedGuidanceTest(AssessmentTestCase):
    def setUp(self):
        super().setUp()
        self.root = self.path.parent / "trusted"
        self.root.mkdir()
        (self.root / "AGENTS.md").write_text("Trusted project rules.", encoding="utf-8")
        self.enterContext(patch("classifier.evidence.ROOT", self.root))

    def write_guide(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def test_only_references_for_changed_paths_reach_the_model(self):
        cases = [
            (TEST_FILE, RUST_GUIDES),
            ("test-utils/src/lib.rs", RUST_GUIDES),
            (".github/omnigent/tests/test_verdict.py",
             {TEST_GUIDE, ".github/omnigent/TESTING.md"}),
            ("kernel/tests/data/sample.json", {TEST_GUIDE, "kernel/tests/README.md"}),
            ("kernel/src/metrics/reporter.rs", RUST_GUIDES | {"kernel/src/metrics/README.md"}),
            ("kernel/error_catalog/selected-conditions.json", {"kernel/error_catalog/README.md"}),
            ("kernel/src/error/delta_error_condition/generated.rs",
             RUST_GUIDES | {"kernel/error_catalog/README.md"}),
            ("docs/user-guide/src/reading.md", {"docs/user-guide/README.md"}),
            ("kernel/src/lib.rs", RUST_GUIDES),
            ("kernel/Cargo.toml", set()),
        ]
        for name in {name for _, references in cases for name in references}:
            self.write_guide(name, f"Trusted contents for {name}")

        for path, expected in cases:
            with self.subTest(path=path):
                self.github.set_files([(path, 1, 1)])
                self.assertEqual(self.assess(answer())["status"], "ok")
                packet = self.model.call_args.args[1]
                guides = {guide["path"]: guide["text"] for guide in packet["guidance"]}
                self.assertEqual(set(guides), {"AGENTS.md", *expected})
                for name in expected:
                    self.assertEqual(guides[name], f"Trusted contents for {name}")

    def test_rename_out_of_rust_still_selects_both_rust_guides(self):
        # GIVEN: Only the old path matches the Rust rules.
        old, new = "kernel/src/old.rs", "example.txt"
        self.github.files[0].update(filename=new, previous_filename=old, status="renamed",
                                    additions=0, deletions=0)
        self.github.diff = (f"diff --git a/{old} b/{new}\nsimilarity index 100%\n"
                            f"rename from {old}\nrename to {new}\n")

        # WHEN: Neither guide is available in the trusted checkout.
        self.assertEqual(self.assess()["status"], "ok")

        # THEN: Both omissions reach the model.
        gaps = self.model.call_args.args[1]["gaps"]
        for guide in RUST_GUIDES:
            self.assertIn(f"Unavailable guidance: {guide}", gaps)

    def test_referenced_guide_edit_forces_a_fresh_assessment(self):
        # GIVEN: An ordinary Rust source path can contain both API changes and inline tests.
        for name in RUST_GUIDES:
            self.write_guide(name, "Original guidance.")
        self.github.set_files([("kernel/src/lib.rs", 1, 1)])
        reply = answer()
        first = self.assess(reply)
        self.remember(first)

        # WHEN: A later run reuses history, then checks each guide edit independently.
        with patch.dict(os.environ, GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456"), \
                patch("classifier.record._download", return_value=(first, WORKFLOW)):
            replay = self.assess(reply)
            self.assertEqual((replay["reuse"], replay["model_calls"]), ("full", 0))
            for name in (TEST_GUIDE, NAMING_GUIDE):
                with self.subTest(guide=name):
                    self.write_guide(name, "Revised guidance.")
                    fresh = self.assess(reply)
                    self.write_guide(name, "Original guidance.")

                    # THEN: Only the guidance digest changes and the model sees the edit.
                    self.assertEqual((fresh["reuse"], fresh["model_calls"]), ("none", 1))
                    self.assertEqual({key for key in first["digests"]
                                      if first["digests"][key] != fresh["digests"][key]},
                                     {"guidance"})
                    packet = self.model.call_args.args[1]
                    self.assertIn("Revised guidance.", [g["text"] for g in packet["guidance"]])

    def test_missing_or_external_reference_reports_a_guidance_gap(self):
        # GIVEN: The changed file calls for testing guidance from the trusted checkout.
        self.github.set_files([(TEST_FILE, 1, 1)])
        target = self.root / TEST_GUIDE
        target.parent.mkdir()
        outside = self.root.parent / "external.md"
        outside.write_text("External contents.", encoding="utf-8")

        # WHEN: The guide is missing or resolves outside that checkout.
        for external in (False, True):
            with self.subTest(external=external):
                if external:
                    target.symlink_to(outside)
                self.assertEqual(self.assess(answer())["status"], "ok")

                # THEN: The model gets a gap for the guide and only the trusted root rules.
                packet = self.model.call_args.args[1]
                self.assertIn(f"Unavailable guidance: {TEST_GUIDE}", packet["gaps"])
                self.assertEqual([guide["path"] for guide in packet["guidance"]], ["AGENTS.md"])
