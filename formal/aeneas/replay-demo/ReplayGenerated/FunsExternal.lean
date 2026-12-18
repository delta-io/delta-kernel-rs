module
public import ReplayGenerated.Types
public import StdEquality
@[expose] public section

open Aeneas.Std ReplayKernel

namespace SetModel

/-- Logical membership invokes the supplied key comparison rather than assuming key identity. -/
def contains {T : Type} (predicate : T → Result Bool) : List T → Result Bool
  | [] => .ok false
  | entry :: rest => do
    let found ← predicate entry
    if found then .ok true else contains predicate rest

end SetModel

/-- Logical HashSet membership for the modeled pure key equality and borrowing operations. -/
def std.collections.hash.set.HashSet.contains {T S A Q Hasher : Type}
    (_eq : core.cmp.Eq T) (_hash : core.hash.Hash T)
    (_build : ReplayKernel.core.hash.BuildHasher S Hasher)
    (borrow : core.borrow.Borrow T Q) (_queryHash : core.hash.Hash Q)
    (queryEq : core.cmp.Eq Q) (entries : std.collections.hash.set.HashSet T S A) (query : Q) :
    Result Bool :=
  SetModel.contains (fun entry => do
    let borrowed ← borrow.borrow entry
    queryEq.partialEqInst.eq borrowed query) entries

/-- Logical insertion retains an existing equal key and reports whether a new key was added. -/
def std.collections.hash.set.HashSet.insert {T S A Hasher : Type}
    (keyEq : core.cmp.Eq T) (_hash : core.hash.Hash T)
    (_build : ReplayKernel.core.hash.BuildHasher S Hasher)
    (entries : std.collections.hash.set.HashSet T S A) (key : T) :
    Result (Bool × std.collections.hash.set.HashSet T S A) := do
  let present ← SetModel.contains (fun entry => keyEq.partialEqInst.eq entry key) entries
  if present then .ok (false, entries) else .ok (true, key :: entries)
