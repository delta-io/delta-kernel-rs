"""Read invariants across the filesystem/catalog authority boundaries described for CCv2.

The pinned protocol defines commit authority, reconciliation, and ordered publication. The
maintainer's migration contract additionally places upgrade on the filesystem and serializes
downgrade through catalog ratification before its filesystem publication. Catalog RPCs and locks
are not modeled as table actions, and these tests do not exercise a live catalog service.
"""

import copy
import itertools

import harness
from invariant_cases import checkpoint, checksum


def history_with_migrations(race, ict_initial, v2):
    """Keep one canonical immutable history, including an optional filesystem upgrade winner."""
    first = harness.creation()
    if v2:
        for field in ("readerFeatures", "writerFeatures"):
            first[0]["protocol"][field].append("v2Checkpoint")
    if ict_initial:
        first[0]["protocol"]["writerFeatures"].append("inCommitTimestamp")
        first[1]["metaData"]["configuration"]["delta.enableInCommitTimestamps"] = "true"
    upgrade = 3 if race else 2
    downgrade = upgrade + 4
    managed = copy.deepcopy(first[0])
    for field in ("readerFeatures", "writerFeatures"):
        managed["protocol"][field].append("catalogManaged")
    if not ict_initial:
        managed["protocol"]["writerFeatures"].append("inCommitTimestamp")
    enabled = copy.deepcopy(first[1])
    enabled["metaData"]["configuration"].update({"delta.enableInCommitTimestamps": "true"})
    if not ict_initial:
        enabled["metaData"]["configuration"].update({
            "delta.inCommitTimestampEnablementVersion": str(upgrade),
            "delta.inCommitTimestampEnablementTimestamp": str(1000 + upgrade)})
    downgraded = copy.deepcopy(managed)
    for field in ("readerFeatures", "writerFeatures"):
        downgraded["protocol"][field].remove("catalogManaged")
    history, records, files = [], [], []
    protocol, metadata = first
    for version in range(downgrade + 3):
        if version == 0:
            actions = first
        else:
            added = harness.add_file(f"part-{version}.parquet", version)
            files.append(added)
            actions = [added]
            if version == upgrade:
                protocol, metadata = managed, enabled
                actions = [protocol, metadata, added]
            elif version == downgrade:
                protocol = downgraded
                actions = [protocol, added]
        provenance = {"operation": "WRITE", "txnId": f"00000000-0000-0000-0000-{version:012}"}
        if ict_initial or version >= upgrade:
            provenance["inCommitTimestamp"] = 1000 + version
        history.append([{"commitInfo": provenance}, *copy.deepcopy(actions)])
        records.append(copy.deepcopy([protocol, metadata, *files]))
    return history, records, upgrade, downgrade


def migration_cases():
    """Cross asynchronous ordinary publication with both authority changes and optional roots."""
    publication = {"deferred": (0, 0, 0), "eager": (1, 2, 3), "lag-one": (0, 1, 2),
                   "catch-up": (0, 0, 3), "burst": (0, 2, 2)}
    for race, ict_initial, form, crc_mode, (schedule, offsets) in itertools.product(
            (False, True), (False, True), ("json", "v1", "v2"),
            ("none", "partial", "full"), publication.items()):
        history, records, upgrade, downgrade = history_with_migrations(
            race, ict_initial, form == "v2")
        stages, checkpoints, checksums, remembered = [], [], [], []
        staged_versions = set()

        def stage(phase, published, latest, catalog, new_base):
            # Staged copies remain immutable after their ratified entries are published.
            if catalog:
                staged_versions.update(range(published + 1, latest + 1))
            storage = {"commitVersions": list(range(published + 1)),
                "stagedVersions": sorted(staged_versions),
                "checkpoints": copy.deepcopy(checkpoints), "checksums": copy.deepcopy(checksums)}
            if catalog:
                storage["catalog"] = {"latestVersion": latest,
                    "ratifiedVersions": list(range(published + 1, latest + 1))}
            facts = ({"maxCatalogVersion": latest,
                "logTail": harness.staged_tail(range(published + 1, latest + 1))}
                if catalog else {})
            loads = [{"id": f"{phase}-cold", "crcReplay": False, **facts}]
            for base in remembered:
                for policy in (False, 0, 1, True):
                    loads.append({"id": f"{phase}-from-{base}-budget-{policy}", "baseId": base,
                                  "crcReplay": policy, **copy.deepcopy(facts)})
            if new_base:
                remembered.append(loads[0]["id"])
            stages.append({"phase": phase, "publishedThrough": published,
                "ratifiedThrough": latest, "storage": storage, "loads": loads})

        # STAGING_UPGRADE adds no ratified commit and cannot reserve the next filesystem name.
        stage("upgrade-intent", 1, 1, False, True)
        if race:
            stage("filesystem-wins-race", 2, 2, False, True)
        stage("upgrade-published", upgrade, upgrade, True, True)
        stage("upgrade-finished", upgrade, upgrade, True, False)
        for step, offset in enumerate(offsets, 1):
            latest, published = upgrade + step, upgrade + offset
            if crc_mode != "none" and step == 1:
                crc = checksum(latest, records[latest], 7 if crc_mode == "full" else 0)
                crc["contents"]["inCommitTimestampOpt"] = 1000 + latest
                checksums.append(crc)
            if form != "json" and step == 3:
                checkpoints.append(checkpoint(upgrade, records[upgrade], form == "v2"))
            stage(f"ordinary-{step}", published, latest, True, step in (1, 3))
        # The old catalog prefix is fully published before downgrade ratification.
        stage("pre-downgrade-backfill", downgrade - 1, downgrade - 1, True, False)
        # Keep each boundary query independent; subsequent publication controls use older bases.
        stage("downgrade-ratified", downgrade - 1, downgrade, True, False)
        # The boundary must exist in the filesystem before it can authorize later FS writes.
        stage("downgrade-published", downgrade, downgrade, False, True)
        stage("downgrade-finished", downgrade, downgrade, False, False)
        stage("filesystem-after-downgrade-1", downgrade + 1, downgrade + 1, False, True)
        stage("filesystem-after-downgrade-2", downgrade + 2, downgrade + 2, False, False)
        yield (f"migration-race-{int(race)}-ict-initial-{int(ict_initial)}-{form}"
               f"-crc-{crc_mode}-{schedule}"), {
            "commits": history, "layout": "json", "readerOnly": True, "timeline": stages}
