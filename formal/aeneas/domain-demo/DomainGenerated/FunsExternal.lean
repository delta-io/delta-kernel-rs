module
public import DomainGenerated.Types
public import StdEquality
@[expose] public section

/-! Standard-library boundary for String equality and HashMap insert/remove.
No Delta functions are modeled here. Direct hashing fails closed if a future caller uses it. -/

open Aeneas Aeneas.Std DomainKernel

namespace MapModel

/-- Erases matching keys and returns the first removed value. Valid Rust maps have unique keys. -/
def erase {K V : Type} (predicate : K → Result Bool) :
    List (K × V) → Result (Option V × List (K × V))
  | [] => .ok (none, [])
  | (key, value) :: rest => do
    let matched ← predicate key
    let (old, kept) ← erase predicate rest
    if matched then .ok (some value, kept) else .ok (old, (key, value) :: kept)

end MapModel

/-- Logical insertion; the previous key value is returned alongside updated contents. -/
def std.collections.hash.map.HashMap.insert
    {K V S A Hasher : Type} (eqInst : core.cmp.Eq K) (_hashInst : core.hash.Hash K)
    (_buildInst : DomainKernel.core.hash.BuildHasher S Hasher)
    (base : std.collections.hash.map.HashMap K V S A) (key : K) (value : V) :
    Result (Option V × std.collections.hash.map.HashMap K V S A) := do
  let (old, kept) ← MapModel.erase (fun existing => eqInst.partialEqInst.eq existing key) base
  .ok (old, (key, value) :: kept)

/-- Logical removal using Rust's borrowed-key equality interface. -/
def std.collections.hash.map.HashMap.remove
    {K V S A Q Hasher : Type} (_eqInst : core.cmp.Eq K) (_hashInst : core.hash.Hash K)
    (_buildInst : DomainKernel.core.hash.BuildHasher S Hasher)
    (borrowInst : core.borrow.Borrow K Q) (_queryHash : core.hash.Hash Q)
    (queryEq : core.cmp.Eq Q) (base : std.collections.hash.map.HashMap K V S A) (key : Q) :
    Result (Option V × std.collections.hash.map.HashMap K V S A) :=
  MapModel.erase (fun existing => do
    let borrowed ← borrowInst.borrow existing
    queryEq.partialEqInst.eq borrowed key) base
