### rule_12: deletion-vector descriptors locate the intended bitmap

**Applies when:** Reviewing DV descriptor serialization, locator resolution, or bitmap loading.

**Question:** Does `storageType` select the correct interpretation of `pathOrInlineDv`? Do the
descriptor's offset and raw serialized size select the intended DV within its storage format,
and does `cardinality` describe the number of deleted rows? For an on-disk DV, `sizeInBytes`
counts the magic value and serialized bitmap, excluding the file-version byte, per-DV size prefix,
and CRC. Inline size is the raw byte count before base85 encoding, excluding any encoding padding.

**A finding must show:** A valid descriptor and stored bitmap, the changed locator, offset, size,
or cardinality interpretation, and the wrong bitmap, incorrect deleted-row count, or read failure.

**Do not flag:** Inline DVs having no file path or offset, optional fields omitted where allowed,
or multiple DVs sharing one file with different offsets. Resolving a UUID-relative DV against the
table's data directory (table root) and using an already absolute DV path are distinct valid
operations. Equivalent implementations that locate and decode the same bitmap are legitimate.
A reader may reject an unsupported DV format under its feature-support contract.

**Example input (illustrative):** One file stores a first DV deleting row 1 and a second DV
deleting row 4. An Add's descriptor points to the second DV's offset and serialized size.

**Incorrect:** Ignore the descriptor's offset and load the first bitmap, suppressing row 1 and
returning deleted row 4.

**Correct:** Use the second DV's offset and size with the file format's framing, decode that
bitmap, and obtain the deletion set containing row 4 with cardinality 1.

**Basis:** Delta protocol,
[Deletion Vector Descriptor Schema](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-descriptor-schema)
and [Deletion Vector File Storage Format](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-file-storage-format).
