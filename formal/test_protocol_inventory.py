"""Coverage bookkeeping must retain all protocol source and reject stale/unreviewable claims."""

from collections import Counter
import copy
import hashlib
import json
import tempfile
from pathlib import Path
import unittest

import protocol_inventory as inventory


class ProtocolInventoryTests(unittest.TestCase):
    def test_all_nonblank_pinned_lines_have_exactly_one_owner(self):
        source = inventory.PROTOCOL.read_text()
        _, blocks = inventory.source_blocks(source)
        owners = Counter(line for block in blocks
                         for line in range(block["start"], block["end"] + 1))
        expected = {index for index, line in enumerate(source.splitlines(), 1) if line.strip()}
        owned = {line for line in owners if source.splitlines()[line - 1].strip()}
        self.assertEqual(owned, expected)
        self.assertTrue(all(count == 1 for count in owners.values()))
        for block in blocks:
            text = "\n".join(source.splitlines()[block["start"] - 1:block["end"]])
            self.assertEqual(block["sha256"], hashlib.sha256(text.encode()).hexdigest())

    def test_fences_schema_rows_and_list_items_remain_distinct(self):
        source = ("# Section\n\nText with `a | b`.\n\n- One\n  continued\n- Two\n\n"
                  "Name | Type\n-|-\na | Int\n\n```json\n{\"a\": \"|\"}\n\n```\n")
        _, blocks = inventory.source_blocks(source)
        self.assertEqual([b["kind"] for b in blocks],
                         ["heading", "prose", "list", "list", "table", "table", "table", "code"])
        self.assertEqual(blocks[-1]["end"], len(source.splitlines()))
        with self.assertRaisesRegex(ValueError, "unclosed"):
            inventory.source_blocks("```\nmissing closing fence")

    def test_unannotated_prose_and_schema_obligations_default_to_unmodeled(self):
        value = inventory.inventory("# Title\n\nFiles are immutable.\n", {"blocks": {}})
        self.assertEqual([b["status"] for b in value["blocks"]], ["navigation", "unmodeled"])
        self.assertIn("not independent requirements", value["meaning"])

    def test_annotations_require_bound_source_existing_evidence_and_scope(self):
        source = "# Title\n\nFiles are immutable.\n"
        _, blocks = inventory.source_blocks(source)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Proof.lean").write_text("theorem immutable : True := True.intro\n")
            annotation = dict(status="abstract", sourceSha256=blocks[-1]["sha256"],
                evidence=[dict(path="Proof.lean", symbols=["immutable"])],
                remaining="Abstract storage contract; physical persistence is unproved.")
            valid = {"blocks": {"L0003": annotation}}
            self.assertEqual(inventory.inventory(source, valid, root)["blocks"][-1]["status"],
                             "abstract")
            mutations = (
                (lambda a: a.update(status="fully-covered"), "unsupported coverage"),
                (lambda a: a.update(sourceSha256="stale"), "stale source"),
                (lambda a: a.update(evidence=[]), "evidence required"),
                (lambda a: a.update(remaining=""), "scope/remaining"),
                (lambda a: a.update(extra=True), "invalid coverage fields"),
                (lambda a: a["evidence"][0].update(path="missing.lean"), "evidence path"),
                (lambda a: a["evidence"][0].update(path="../outside.lean"), "evidence path"),
                (lambda a: a["evidence"][0].update(symbols=["invented"]), "declaration"),
            )
            for mutate, message in mutations:
                value = copy.deepcopy(valid)
                mutate(value["blocks"]["L0003"])
                with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                    inventory.inventory(source, value, root)
            with self.assertRaisesRegex(ValueError, "outside pinned source"):
                inventory.inventory(source, {"blocks": {"L9999": annotation}}, root)

    def test_checked_in_inventory_and_report_are_current(self):
        source = inventory.PROTOCOL.read_text()
        value = inventory.inventory(source, json.loads(inventory.ANNOTATIONS.read_text()))
        self.assertEqual(json.loads(inventory.OUTPUT.read_text()), value)
        self.assertEqual(inventory.REPORT.read_text(), inventory.render_report(value, source))


if __name__ == "__main__":
    unittest.main()
