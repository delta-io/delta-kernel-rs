"""Tests for expanding shared instruction blocks into a runnable reviewer bundle."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import re
import sys
import tempfile
import unittest

import yaml

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from review_events import CHECKER_ROLE, REVIEWER as REVIEWER_DIR
finally:
    sys.path.pop(0)


def _load_prepare_reviewer():
    path = Path(__file__).parents[1] / "prepare_reviewer.py"
    spec = importlib.util.spec_from_file_location("prepare_reviewer", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class PrepareReviewerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.prepare_reviewer = _load_prepare_reviewer()
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "reviewer"
        self.shared = self.source / "shared"
        self.shared.mkdir(parents=True)
        (self.shared / "review_rules.md").write_text("## Rules\n\nShared rule.\n", encoding="utf-8")

    def _expand(self, text: str) -> str:
        return self.prepare_reviewer.expand_instructions(text, self.shared)

    def test_placeholder_line_becomes_the_shared_block(self) -> None:
        self.assertEqual(
            self._expand("Role text.\n\n${review_rules}\n\nMore role text.\n"),
            "Role text.\n\n## Rules\n\nShared rule.\n\nMore role text.\n",
        )

    def test_text_that_is_not_a_whole_line_placeholder_is_unchanged(self) -> None:
        for text in (
            "Run `echo ${review_rules}` in a shell.\n",
            "${review_rules} trailing words\n",
            "Costs $5 and uses $HOME.\n",
        ):
            with self.subTest(text=text):
                self.assertEqual(self._expand(text), text)

    def test_line_that_only_resembles_a_placeholder_is_rejected(self) -> None:
        for text in ("  ${review_rules}\n", "${review_rules} \n", "${Review-Rules}\n", "${}\n"):
            with self.subTest(text=text):
                with self.assertRaisesRegex(ValueError, "not a valid placeholder line"):
                    self._expand(text)

    def test_placeholder_without_a_shared_block_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "missing_block"):
            self._expand("${missing_block}\n")

    def test_shared_block_that_contains_a_placeholder_is_rejected(self) -> None:
        (self.shared / "outer.md").write_text("${review_rules}\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "outer.md"):
            self._expand("${outer}\n")

    def test_prepared_bundle_has_complete_instructions_and_leaves_the_source_unchanged(
        self,
    ) -> None:
        child = self.source / "agents" / "example-reviewer"
        child.mkdir(parents=True)
        (self.source / "REVIEW.md").write_text("Parent.\n\n${review_rules}\n", encoding="utf-8")
        (child / "REVIEW.md").write_text("${review_rules}\n\nChild.\n", encoding="utf-8")
        (child / "config.yaml").write_text("instructions: REVIEW.md\n", encoding="utf-8")
        destination = self.root / "prepared"

        self.prepare_reviewer.prepare_bundle(destination, self.source)

        self.assertEqual(
            (destination / "REVIEW.md").read_text(encoding="utf-8"),
            "Parent.\n\n## Rules\n\nShared rule.\n",
        )
        self.assertEqual(
            (destination / "agents" / "example-reviewer" / "REVIEW.md").read_text(encoding="utf-8"),
            "## Rules\n\nShared rule.\n\nChild.\n",
        )
        self.assertEqual(
            (destination / "agents" / "example-reviewer" / "config.yaml").read_text(
                encoding="utf-8"
            ),
            "instructions: REVIEW.md\n",
        )
        self.assertEqual(
            (child / "REVIEW.md").read_text(encoding="utf-8"), "${review_rules}\n\nChild.\n"
        )
        with self.assertRaises(FileExistsError):
            self.prepare_reviewer.prepare_bundle(destination, self.source)

    def test_ci_and_skill_entrypoints_share_canonical_prompt_and_rule_files(self) -> None:
        # GIVEN: The configured CI roster and the published skill share canonical sources.
        repository = REVIEWER_DIR.parents[2]
        skill = repository / ".agents/skills/delta-kernel-review"
        references = skill / "references"
        rules = repository / ".agents/rules"
        configured_roles = sorted((REVIEWER_DIR / "agents").glob("*/config.yaml"))
        self.assertTrue(configured_roles)
        config = yaml.safe_load((REVIEWER_DIR / "config.yaml").read_text())
        registered = config["tools"]["agents"]
        self.assertCountEqual(registered, [path.parent.name for path in configured_roles])
        for path in configured_roles:
            self.assertEqual(yaml.safe_load(path.read_text())["name"], path.parent.name)
        self.assertCountEqual(registered, [
            path.parent.name for path in (REVIEWER_DIR / "agents").glob("*/REVIEW.md")
        ])
        limits = config["guardrails"]["policies"]["spawn_bounds"]["function"]["arguments"]
        first_pass = set(registered) - {"disprove-reviewer"}
        self.assertGreaterEqual(limits["max_dispatches_per_turn"], len(first_pass))
        entrypoints = {REVIEWER_DIR / "REVIEW.md": references / "orchestrator.md"}
        entrypoints.update({
            config.with_name("REVIEW.md"): references / f"{config.parent.name}.md"
            for config in configured_roles
        })

        # WHEN: Resolve each CI entrypoint and each link published by the skill.
        for entrypoint, canonical in entrypoints.items():
            with self.subTest(entrypoint=str(entrypoint)):
                self.assertTrue(entrypoint.is_symlink())
                self.assertEqual(entrypoint.resolve(strict=True), canonical.resolve(strict=True))
        shared = REVIEWER_DIR / "shared"
        self.assertTrue(shared.is_symlink())
        self.assertEqual(shared.resolve(strict=True), (references / "shared").resolve(strict=True))
        discovery = repository / ".claude/skills/delta-kernel-review"
        self.assertTrue(discovery.is_symlink())
        self.assertEqual(discovery.resolve(strict=True), skill.resolve(strict=True))
        skill_links = re.findall(r"\]\((references/[^)]+\.md)\)", (skill / "SKILL.md").read_text())
        linked_prompts = [(skill / link).resolve(strict=True) for link in skill_links]

        # THEN: The skill roster matches CI exactly, and rule includes cannot become copies.
        expected_prompts = {path.resolve(strict=True) for path in entrypoints.values()}
        self.assertEqual(set(linked_prompts), expected_prompts)
        self.assertEqual(len(linked_prompts), len(expected_prompts))
        self.assertEqual(
            {path.resolve(strict=True) for path in references.glob("*.md")}, expected_prompts
        )
        canonical_rules = sorted(path for path in rules.glob("*.md") if path.name != "README.md")
        self.assertTrue(canonical_rules)
        for rule in canonical_rules:
            with self.subTest(rule=rule.name):
                include = references / "shared" / rule.name
                self.assertTrue(include.is_symlink())
                self.assertEqual(include.resolve(strict=True), rule.resolve(strict=True))

    def test_every_checked_in_instruction_file_expands_completely(self) -> None:
        # GIVEN: The checked-in CI paths link to canonical skill and rule files.
        sources = {
            path: path.read_bytes()
            for path in [
                *REVIEWER_DIR.rglob("REVIEW.md"), *(REVIEWER_DIR / "shared").glob("*.md")
            ]
        }
        destination = self.root / "prepared"
        # WHEN: Prepare the real bundle, dereferencing links before expanding placeholders.
        self.prepare_reviewer.prepare_bundle(destination)
        # THEN: The bundle contains independent files and leaves every source unchanged.
        self.assertFalse(any(path.is_symlink() for path in destination.rglob("*")))
        for path, original in sources.items():
            self.assertEqual(path.read_bytes(), original, str(path))
        instruction_files = sorted(destination.rglob("REVIEW.md"))
        self.assertEqual(
            [path.relative_to(destination) for path in instruction_files],
            [path.relative_to(REVIEWER_DIR) for path in sorted(REVIEWER_DIR.rglob("REVIEW.md"))],
        )
        for path in instruction_files:
            with self.subTest(instructions=str(path.relative_to(destination))):
                text = path.read_text(encoding="utf-8")
                self.assertTrue(text.strip())
                self.assertNotRegex(text, r"(?m)^\$\{")

    def test_expanded_roles_agree_on_metadata_only_review_and_required_evidence(self) -> None:
        destination = self.root / "prepared"
        self.prepare_reviewer.prepare_bundle(destination)
        orchestrator = " ".join((destination / "REVIEW.md").read_text().split())
        self.assertIn("two distinct first-pass roles", orchestrator)
        self.assertIn("metadata_only`, require Docs", orchestrator)
        self.assertIn("missing PR text check", orchestrator)
        self.assertIn("one verdict for each submitted ID", orchestrator)
        self.assertIn("fresh title", orchestrator)
        agents = destination / "agents"
        docs = " ".join((agents / "docs-reviewer/REVIEW.md").read_text().split())
        self.assertIn("metadata_only`, check only the title and description", docs)
        self.assertIn("exact old and new lines", docs)
        checker = (agents / CHECKER_ROLE / "REVIEW.md").read_text()
        self.assertIn('repository="patch"', checker)
        self.assertIn('path="pr_diff.txt"', checker)
        self.assertIn("CONTESTED", checker)

    def test_reviewers_separate_rust_and_unified_kernel_checks(self) -> None:
        # GIVEN: Each reviewer has checks specific to Rust and Unified Kernel.
        checks = {
            "maintainer-claude-reviewer": ("`clippy::panic`", "`OwnedHandle`"),
            "maintainer-codex-reviewer": ("`clippy::panic`", "`OwnedHandle`"),
            "architecture-reviewer": ("`ffi/AGENTS.md`", "JNR pointers"),
            "delta-protocol-reviewer": ("field ID", "`partitionValues`"),
            "docs-reviewer": ("rustdoc", "Javadoc"),
            "error-validity-reviewer": ("`KernelResult<T>`", "`KernelErrors`"),
            "test-coverage-reviewer": ("`rstest`", "JUnit 5"),
            CHECKER_ROLE: ("feature gates", "Arrow handles"),
        }

        # WHEN: Expand shared guidance and numbered rules into the delivered prompts.
        destination = self.root / "prepared"
        self.prepare_reviewer.prepare_bundle(destination)

        # THEN: The checks stay in adjacent sections, including any level-four subsections.
        for role, (rust_check, unified_check) in checks.items():
            with self.subTest(role=role):
                prompt = (destination / "agents" / role / "REVIEW.md").read_text()
                self.assertEqual(prompt.count("unified-kernel/rust-kernel-revision"), 1)
                # The captured headings alternate with the text of each section.
                sections = re.split(r"(?m)^### (Rust|Unified Kernel)$", prompt)
                self.assertEqual(sections[1::2], ["Rust", "Unified Kernel"])
                shared, rust, unified = sections[::2]
                boundary = r"(?m)^#{1,3} "
                self.assertNotRegex(rust, boundary)
                unified = re.split(boundary, unified, maxsplit=1)[0]
                self.assertIn(rust_check, rust)
                self.assertNotIn(unified_check, rust)
                self.assertIn(unified_check, unified)
                self.assertNotIn(rust_check, unified)

                # Only the owning roles receive these checks.
                maintainer = role.startswith("maintainer-")
                self.assertEqual("`OwnedHandle`" in prompt, maintainer)
                self.assertEqual("`KernelErrors`" in prompt, role == "error-validity-reviewer")
                self.assertEqual("`partitionValues`" in prompt, role == "delta-protocol-reviewer")

                # Both maintainers apply these checks across languages.
                if maintainer:
                    shared_text = " ".join(shared.split())
                    for marker in (
                        "verify the behavior the test claims",
                        "comments still match the scenario",
                        "worst-case complexity",
                        "transitive costs",
                        "Keep implementation details private",
                        "Question abstractions",
                        "Consider a wrapper",
                        "avoid a second lookup",
                    ):
                        self.assertIn(marker, shared_text)

    def test_reviewer_authoring_guidance_stays_out_of_runtime_instructions(self):
        # GIVEN: The two trusted guides live outside the runtime bundle.
        repository = REVIEWER_DIR.parents[2]
        guides = [".github/omnigent/AGENTS.md", ".agents/AGENTS.md"]
        headings = [(repository / path).read_text().splitlines()[0] for path in guides]

        # WHEN: Prepare all role instructions and inspect the exported source tool descriptions.
        destination = self.root / "prepared"
        self.prepare_reviewer.prepare_bundle(destination)
        tools = (REVIEWER_DIR.parent / "source_tools").glob("*.py")

        # THEN: Neither the authoring guide nor its pointer becomes a permanent instruction.
        self.assertFalse(list(destination.rglob("AGENTS.md")))
        for path in [*destination.rglob("REVIEW.md"), *tools]:
            with self.subTest(path=path):
                text = path.read_text()
                for marker in guides + headings:
                    self.assertNotIn(marker, text)

    def test_first_pass_roles_have_one_result_contract_and_no_other_report(self):
        destination = self.root / "prepared"
        self.prepare_reviewer.prepare_bundle(destination)
        result = (REVIEWER_DIR / "shared/reviewer_result.md").read_text().strip()
        for path in sorted(destination.rglob("REVIEW.md")):
            with self.subTest(role=path.parent.name):
                prompt = path.read_text()
                if path.parent in (destination, destination / "agents" / CHECKER_ROLE):
                    self.assertNotIn(result, prompt)
                    continue
                self.assertEqual(prompt.count(result), 1)
                self.assertNotRegex(
                    prompt,
                    r"(?im)^##+ (Output Format|Review Summary|Praise|Coverage Map|"
                    r"Structure Your Output|Summary|Test Coverage Review)$",
                )
                for competing in (
                    "Raised by:", "Rule: rule_", "Return findings\nas text",
                    "No violations found", "say so explicitly", "write a report",
                    "submit a comment", "save findings",
                ):
                    self.assertNotIn(competing, prompt)

    def test_orchestrator_handles_suppression_preview_and_checker_failures(self):
        destination = self.root / "prepared"
        self.prepare_reviewer.prepare_bundle(destination)
        prompt = " ".join((destination / "REVIEW.md").read_text().split())
        for requirement in (
            "completed task and an accepted", "Result suppressed by policy",
            "sys_session_get_history", "content_offset_chars", "offset zero",
            "Never recover a suppressed or failed reply", "redelivery",
            "missing, repeated or unknown ID", "absent scope",
        ):
            self.assertIn(requirement, prompt)
        gate = prompt.split("## Disprove gate", 1)[1].split("## ", 1)[0]
        for requirement in (
            "child completion rules to the Checker", "entire batch", "disprove_failed",
        ):
            self.assertIn(requirement, gate)

    def test_every_shared_block_is_used_by_an_instruction_file(self) -> None:
        instructions = "".join(
            path.read_text(encoding="utf-8") for path in REVIEWER_DIR.rglob("REVIEW.md")
        )
        for block in sorted((REVIEWER_DIR / "shared").glob("*.md")):
            with self.subTest(block=block.name):
                self.assertIn(f"${{{block.stem}}}\n", instructions)

    def test_rules_have_matching_ids_and_complete_sections(self) -> None:
        rules = sorted((REVIEWER_DIR / "shared").glob("rule_*.md"))
        self.assertTrue(rules, "no rule files found")
        for rule in rules:
            with self.subTest(rule=rule.name):
                self.assertRegex(rule.stem, r"^rule_[0-9]{2,}$")
                text = rule.read_text(encoding="utf-8")
                headings = re.findall(r"(?m)^### (rule_[0-9]{2,}): .+$", text)
                self.assertEqual(headings, [rule.stem])
                self.assertTrue(text.startswith(f"### {rule.stem}: "))
                for section in (
                    "Applies when", "Question", "A finding must show", "Do not flag",
                    "Example input (illustrative)", "Incorrect", "Correct", "Basis",
                ):
                    self.assertIn(f"**{section}:**", text)

    def test_rules_have_one_logical_owner_and_shared_application_instructions(self) -> None:
        # GIVEN: Both Maintainer entrypoints represent the same logical owner.
        config = yaml.safe_load((REVIEWER_DIR / "config.yaml").read_text())
        reviewers = set(config["tools"]["agents"]) - {"disprove-reviewer"}
        maintainers = {"maintainer-claude-reviewer", "maintainer-codex-reviewer"}
        owners = {
            rule.stem: set() for rule in (REVIEWER_DIR / "shared").glob("rule_*.md")
        }
        # WHEN: Collect the rule assignments from each reviewer entrypoint.
        for path in sorted(REVIEWER_DIR.rglob("REVIEW.md")):
            with self.subTest(instructions=str(path.relative_to(REVIEWER_DIR))):
                text = path.read_text(encoding="utf-8")
                includes = re.findall(
                    r"(?m)^\$\{(rule_[^}\n]+)\}$", text
                )
                self.assertEqual(len(includes), len(set(includes)), "duplicate rule include")
                if includes:
                    self.assertIn(path.parent.name, reviewers)
                    lines = text.splitlines()
                    self.assertEqual(lines.count("${applying_rules}"), 1)
                    self.assertLess(
                        lines.index("${applying_rules}"), lines.index(f"${{{includes[0]}}}")
                    )
                for rule_id in includes:
                    self.assertIn(rule_id, owners)
                    role = path.parent.name
                    owners[rule_id].add("maintainer" if role in maintainers else role)
        # THEN: Every rule belongs to exactly one logical owner.
        for rule_id, assigned in owners.items():
            with self.subTest(rule=rule_id):
                self.assertEqual(len(assigned), 1, assigned)

    def test_maintainer_reviewers_share_one_instruction_text(self) -> None:
        claude, codex = (
            (REVIEWER_DIR / "agents" / name / "REVIEW.md").read_text(encoding="utf-8")
            for name in ("maintainer-claude-reviewer", "maintainer-codex-reviewer")
        )
        self.assertEqual(claude, codex)
        self.assertIn("${maintainer}\n", claude)
