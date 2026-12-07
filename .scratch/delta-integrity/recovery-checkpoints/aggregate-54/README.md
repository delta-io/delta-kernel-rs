# Aggregate source recovery checkpoint

These eight files were recovered literally from saved source reads. Every file matches its
recorded accepted source hash in the accompanying manifest. Original whitespace is preserved.
The checkpoint stores 114,657 recovered source bytes while the remaining dependencies and
checker source are recovered separately. It is a partial source backup, not a complete checker.

Files are stored outside the Cargo module tree. Validation checks their hashes and the repository
build/test gate for this backup commit; it does not claim the partial checker is integrated.
No transcript logs, private research or credentials are included.
