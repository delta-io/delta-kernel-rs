#!/usr/bin/env python3
"""Probe the real CRC caller without hiding application bodies or disabling diagnostics."""

from extract import HERE, pinned_configuration, translate


def main():
    lock, aeneas, charon, environment = pinned_configuration()
    probe = dict(lock, targets=[
        "delta_kernel::log_segment::crc_replay::CrcReplayAccumulator::on_add",
        "delta_kernel::log_segment::crc_replay::CrcReplayAccumulator::on_remove",
    ])
    output = HERE / "build/producer-probe"
    translate((probe, aeneas, charon, environment), output, output)
    print("Extraction completed; caller correctness still requires a proof.")


if __name__ == "__main__":
    main()
