"""Format the per-JDK JMH results without extending the Rust regression gate."""

import html
import json
import math
from pathlib import Path
import sys


def cell(value):
    return (
        html.escape(str(value))
        .replace("|", "&#124;")
        .replace("`", "&#96;")
        .replace("\n", " ")
        .replace("\r", " ")
    )


def load(path, jdk):
    if not path.exists():
        return {}
    results = {}
    for row in json.loads(path.read_text()):
        if row["jdkVersion"].split(".")[0] != str(jdk):
            raise ValueError(f"Expected JDK {jdk}, got {row['jdkVersion']}")
        name = row["params"]["caseName"]
        if name in results:
            raise ValueError(f"Duplicate JMH case: {name}")
        metric = row["primaryMetric"]
        if row["mode"] != "avgt" or not math.isfinite(metric["score"]) or metric["score"] <= 0:
            raise ValueError(f"Invalid average-time result: {name}")
        results[name] = row
    return results


def format_results(root):
    if not root.exists():
        return ""
    lines = [
        "### Unified Kernel (JMH)",
        "",
        "Informational results; the regression gate applies to Rust Criterion only.",
        "",
    ]
    for phase in ("base", "changes"):
        revision = root / phase / "rust-kernel-revision.txt"
        commit = root / phase / "commit.txt"
        if revision.exists() and commit.exists():
            lines.append(
                f"{phase.capitalize()}: commit `{cell(commit.read_text().strip()[:12])}`, native `{cell(revision.read_text().strip()[:12])}`."
            )
        else:
            lines.append(
                f"{phase.capitalize()}: Unified Kernel suite unavailable at this revision."
            )
    lines += [
        "",
        "Each JDK is compared only against the same JDK on the base revision.",
        "Java and Rust timings are not directly comparable; their native revisions can differ.",
        "",
    ]
    for jdk in (17, 25):
        base = load(root / "base" / f"jdk{jdk}" / "jmh.json", jdk)
        changes = load(root / "changes" / f"jdk{jdk}" / "jmh.json", jdk)
        if not base and not changes:
            lines += [f"JDK {jdk}: no matching workloads were measured.", ""]
            continue
        lines += [
            f"<details><summary>JDK {jdk}</summary>",
            "",
            "| Workload | Base | Changes | Changes/base |",
            "| --- | ---: | ---: | ---: |",
        ]
        for name in sorted(base.keys() | changes.keys()):
            before, after = base.get(name), changes.get(name)

            def score(row):
                if row is None:
                    return "unavailable"
                metric = row["primaryMetric"]
                return f"{metric['score']:.4g} {cell(metric['scoreUnit'])}"

            ratio = "unavailable"
            if (
                before
                and after
                and before["primaryMetric"]["scoreUnit"] == after["primaryMetric"]["scoreUnit"]
            ):
                ratio = f"{after['primaryMetric']['score'] / before['primaryMetric']['score']:.3f}x"
            lines.append(f"| `{cell(name)}` | {score(before)} | {score(after)} | {ratio} |")
        lines += ["", "</details>", ""]
    return "\n".join(lines)


if __name__ == "__main__":
    print(format_results(Path(sys.argv[1])))
