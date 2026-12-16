### DELETION_VECTOR_DESCRIPTOR

**Applies when:** A change serializes, locates or reads a deletion vector (DV).

**Question:** Does `storageType` select the correct interpretation of `pathOrInlineDv`? Does
`cardinality` count deleted rows?

- Inline DVs have no path or offset. Measure `sizeInBytes` before base85 encoding,
  excluding padding.
- Resolve UUID-relative paths from the table root and use absolute paths directly. Select
  the DV by offset and `sizeInBytes`. Count magic and serialized bitmap bytes, excluding the
  file-version byte, per-DV size prefix and CRC.

**A finding must show:** Valid descriptor and bitmap, the changed locator, offset, size or
cardinality decision and the wrong bitmap, deletion count or read failure.

**Do not flag:** Permitted omissions, shared files with distinct offsets, equivalent decoding
or rejection of unsupported formats under the reader's feature contract.

**Example input (illustrative):** One file stores DVs deleting row 1 and row 4 respectively.
An Add points to the second offset and size.

**Incorrect:** Read the first bitmap, hiding row 1 and returning deleted row 4.

**Correct:** Respect offset, size and framing to decode only row 4 with cardinality 1.

**Basis:** Delta protocol,
[Deletion Vector Descriptor Schema](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-descriptor-schema)
and [Deletion Vector File Storage Format](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-file-storage-format).
