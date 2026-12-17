"""Resolve the JMH jar and select workload parameters for the CI runner."""

import argparse
from pathlib import Path
import re
import xml.etree.ElementTree as ET


def jar_path(module):
    pom = ET.parse(module / "pom.xml").getroot()
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    artifact = pom.findtext("m:artifactId", namespaces=namespace)
    version = pom.findtext("m:version", namespaces=namespace)
    if not artifact or not version:
        raise ValueError("Benchmark POM must declare artifactId and version")
    return (module / "target" / f"{artifact}-{version}.jar").resolve()


def select_cases(pattern, cases_file):
    regex = re.compile(pattern)
    names = [name for name in cases_file.read_text().splitlines() if regex.search(name)]
    if any("," in name for name in names):
        raise ValueError("JMH case names containing commas cannot be selected by CI")
    return ",".join(names)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    jar = commands.add_parser("jar")
    jar.add_argument("module", type=Path)
    select = commands.add_parser("select")
    select.add_argument("pattern")
    select.add_argument("cases_file", type=Path)
    args = parser.parse_args()
    if args.command == "jar":
        print(jar_path(args.module))
    else:
        print(select_cases(args.pattern, args.cases_file))


if __name__ == "__main__":
    main()
