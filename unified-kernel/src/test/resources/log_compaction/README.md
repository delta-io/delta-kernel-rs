This log-only fixture contains original commits 0-4 and a compaction covering 0-2.
Only the log files are needed: the test loads snapshot metadata without reading data files.
The original-commit and compacted replay byte totals differ. The regression test verifies
that statistics describe the original commits while scans replay the compaction, including
after snapshot externalization and reconstruction.
