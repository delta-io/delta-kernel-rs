module
public import StdHashing
@[expose] public section

/-- Logical set contents; duplicates are harmless to membership observations. -/
abbrev std.collections.hash.set.HashSet (T _S _A : Type) := List T

/-- Uninterpreted URL payload, preserved without inspection by the extracted checkpoint method. -/
structure url.Url where
  payload : String
