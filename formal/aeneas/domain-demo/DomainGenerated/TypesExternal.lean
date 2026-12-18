module
public import StdHashing
@[expose] public section

/-! Trusted logical-content model of the String-key HashMaps used by this extraction.
Hash-table layout, capacity, allocation, and hashing are outside this model. -/

/-- Association-list representation of logical map contents; insertion replaces a key. -/
abbrev std.collections.hash.map.HashMap (K V _S _A : Type) := List (K × V)
