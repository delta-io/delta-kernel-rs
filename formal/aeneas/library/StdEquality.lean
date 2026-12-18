module
public import Aeneas
@[expose] public section

/-! Trusted standard-library equality models, shared by the production extraction demos. -/

open Aeneas.Std

/-- Rust String equality compares string contents. -/
def alloc.string.String.Insts.CoreCmpPartialEqString.eq (left right : String) : Result Bool :=
  .ok (left == right)

/-- Rust Option equality compares variants and invokes the supplied equality for two payloads. -/
def core.option.Option.Insts.CoreCmpPartialEqOption.eq {T : Type}
    (eqInst : core.cmp.PartialEq T T) (left right : Option T) : Result Bool :=
  match left, right with
  | none, none => .ok true
  | some left, some right => eqInst.eq left right
  | _, _ => .ok false
