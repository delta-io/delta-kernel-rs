#!/usr/bin/env python3
"""Index every source block of the pinned protocol and attach explicit evidence/gaps.

This is a source-coverage inventory, not a count of independently proved requirements. A block
may contain several obligations, and examples/tables can specify semantics without using MUST.
No source block acquires evidence merely because its section has a corresponding Lean module.
"""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys


FORMAL = Path(__file__).resolve().parent
PROTOCOL = FORMAL / "protocol/PROTOCOL.md"
ANNOTATIONS = FORMAL / "protocol/coverage.json"
OUTPUT = FORMAL / "protocol/inventory.json"
REPORT = FORMAL / "PROTOCOL_INVENTORY.md"


def _table_separator(line):
    cells = line.strip().strip("|").split("|")
    return len(cells) > 1 and all(re.fullmatch(r"\s*:?-+:?\s*", cell) for cell in cells)


def source_blocks(source):
    """Partition every nonblank source line, respecting fences, list items and schema rows."""
    lines = source.splitlines()
    section, headings, blocks, index = [], [], [], 0
    slugs = Counter()

    def table_row(at):
        if "|" not in lines[at]:
            return False
        if _table_separator(lines[at]):
            return True
        if at + 1 < len(lines) and _table_separator(lines[at + 1]):
            return True
        return bool(blocks and blocks[-1]["kind"] == "table" and blocks[-1]["end"] == at)

    while index < len(lines):
        line = lines[index]
        if not line.strip():
            index += 1
            continue
        heading = re.match(r"^(#{1,6}) (.+)$", line)
        if heading:
            level, title = len(heading[1]), heading[2]
            slug = re.sub(r"[^\w -]", "", title.lower()).replace(" ", "-")
            ordinal = slugs[slug]
            slugs[slug] += 1
            anchor = slug if not ordinal else f"{slug}-{ordinal}"
            section = [entry for entry in section if entry["level"] < level]
            item = {"line": index + 1, "level": level, "title": title, "anchor": anchor}
            section.append(item)
            headings.append(item)
            kind, end = "heading", index + 1
        elif re.match(r"^\s*(`{3,}|~{3,})", line):
            delimiter = re.match(r"^\s*(`{3,}|~{3,})", line)[1]
            end = index + 1
            while end < len(lines) and not re.match(
                    rf"^\s*{re.escape(delimiter[0])}{{{len(delimiter)},}}\s*$", lines[end]):
                end += 1
            if end == len(lines):
                raise ValueError(f"unclosed code fence at line {index + 1}")
            kind, end = "code", end + 1
        elif table_row(index):
            # Each table row remains independently reviewable. Code fences were handled above.
            kind, end = "table", index + 1
        else:
            kind = "list" if re.match(r"^\s*(?:[-*+] |\d+\. )", line) else "prose"
            end = index + 1
            while end < len(lines) and lines[end].strip():
                next_line = lines[end]
                if (re.match(r"^#{1,6} |^\s*(?:`{3,}|~{3,})|^\s*(?:[-*+] |\d+\. )",
                             next_line) or table_row(end)):
                    break
                end += 1
        text = "\n".join(lines[index:end])
        blocks.append({"id": f"L{index + 1:04d}", "start": index + 1, "end": end,
                       "kind": kind, "section": [item["title"] for item in section],
                       "anchor": section[-1]["anchor"] if section else None,
                       "sha256": hashlib.sha256(text.encode()).hexdigest()})
        index = end
    return headings, blocks


def validate_evidence(evidence, root):
    """Require reviewable local files and named Lean declarations, not unchecked free text."""
    if not isinstance(evidence, list):
        raise ValueError("evidence must be a list")
    for entry in evidence:
        if not isinstance(entry, dict) or set(entry) != {"path", "symbols"}:
            raise ValueError("evidence must contain path and symbols")
        path = (root / entry["path"]).resolve()
        if not path.is_relative_to(root.resolve()) or not path.is_file():
            raise ValueError(f"missing/outside evidence path: {entry['path']}")
        if not isinstance(entry["symbols"], list):
            raise ValueError("evidence symbols must be a list")
        for symbol in entry["symbols"]:
            if path.suffix != ".lean" or not re.search(
                    rf"\b(?:def|theorem|structure|inductive|class)\s+{re.escape(symbol)}\b",
                    path.read_text()):
                raise ValueError(f"missing evidence declaration: {entry['path']}:{symbol}")


def inventory(source, annotations, evidence_root=FORMAL):
    if set(annotations) != {"blocks"} or not isinstance(annotations["blocks"], dict):
        raise ValueError("annotations must contain a blocks mapping")
    headings, blocks = source_blocks(source)
    ids = {block["id"] for block in blocks}
    entries = annotations["blocks"]
    unknown = set(entries) - ids
    if unknown:
        raise ValueError(f"coverage entries outside pinned source: {sorted(unknown)}")
    for block in blocks:
        if block["kind"] == "heading":
            block["status"] = "navigation"
        else:
            block["status"] = "unmodeled"
        if block["id"] in entries:
            annotation = entries[block["id"]]
            if set(annotation) != {"status", "sourceSha256", "evidence", "remaining"}:
                raise ValueError(f"invalid coverage fields: {block['id']}")
            if annotation["status"] not in ("partial", "abstract", "context"):
                raise ValueError(f"unsupported coverage claim: {block['id']}")
            if annotation["sourceSha256"] != block["sha256"]:
                raise ValueError(f"stale source annotation: {block['id']}")
            if annotation["status"] != "context" and not annotation["evidence"]:
                raise ValueError(f"evidence required: {block['id']}")
            if not isinstance(annotation["remaining"], str) or not annotation["remaining"].strip():
                raise ValueError(f"scope/remaining explanation required: {block['id']}")
            validate_evidence(annotation["evidence"], evidence_root)
            block.update(annotation)
    return {"sourceSha256": hashlib.sha256(source.encode()).hexdigest(),
            "meaning": "Source blocks, not independent requirements or percent completion.",
            "headings": headings, "blocks": blocks}


def render_report(value, source):
    lines = source.splitlines()
    result = ["# Complete protocol source inventory", "",
        "Every nonblank line in the pinned [PROTOCOL.md](protocol/PROTOCOL.md) belongs to a",
        "source block below. Prose, list items, schema rows, and fenced formats/examples",
        "are all retained. A block may contain several obligations; these counts are not a measure",
        "of semantic completeness. Unmodeled is the default, including implicit requirements",
        "without normative keywords. Heading blocks are navigation only.", "",
        "`abstract` means the named law is proved under explicit semantic/storage inputs;",
        "`partial` means only some clauses/fields in the block have evidence. Neither certifies",
        "the entire block. `context` explains non-obligation material explicitly reviewed as such.",
        "", "The exact ranges/digests and per-block evidence are in",
        "[inventory.json](protocol/inventory.json); human evidence annotations are maintained in",
        "[coverage.json](protocol/coverage.json). Regenerate/check with `protocol_inventory.py`.",
        "Annotations bind to the source-block digest and validate local evidence paths and named",
        "Lean declarations. Their semantic adequacy still needs human review. Most blocks have",
        "not been semantically reviewed; indexing every line does not close that work.",
        "See [REQUIREMENTS.md](REQUIREMENTS.md) for readable theorem/test mappings.", ""]
    counts = Counter(block["status"] for block in value["blocks"])
    result += [f"Source blocks: {len(value['blocks'])}; status counts: " +
               ", ".join(f"{key}={count}" for key, count in sorted(counts.items())) + ".", ""]
    for block in value["blocks"]:
        if block["kind"] == "heading":
            title = lines[block["start"] - 1].lstrip("# ")
            result += [f"### {title} (line {block['start']})", ""]
            continue
        excerpt = " ".join(line.strip() for line in lines[block["start"] - 1:block["end"]])
        excerpt = excerpt.replace("`", "").replace("[", "\\[").replace("]", "\\]")
        excerpt = excerpt[:130] + ("…" if len(excerpt) > 130 else "")
        result.append(f"- [{block['id']}](protocol/PROTOCOL.md#L{block['start']}) "
                      f"**{block['status']}**, {block['kind']}: {excerpt}")
    return "\n".join(line.rstrip() for line in result) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    source = PROTOCOL.read_text()
    pinned = json.loads((FORMAL / "protocol/source.json").read_text())
    if hashlib.sha256(source.encode()).hexdigest() != pinned["sha256"]:
        raise ValueError("protocol digest differs from pinned source")
    value = inventory(source, json.loads(ANNOTATIONS.read_text()))
    outputs = {OUTPUT: json.dumps(value, indent=2) + "\n", REPORT: render_report(value, source)}
    for path, expected in outputs.items():
        if args.check:
            if not path.exists() or path.read_text() != expected:
                print(f"stale protocol inventory: {path}", file=sys.stderr)
                return 1
        else:
            path.write_text(expected)
    print(f"Protocol inventory: {len(value['blocks'])} source blocks; every nonblank line indexed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
