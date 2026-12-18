module
public import Aeneas
@[expose] public section

/-! Logical collections hide hashing layout. Direct hashing is unsupported and fails closed. -/

open Aeneas.Std

/-- Random seeds are unobservable through logical collection operations. -/
def std.hash.random.RandomState := Unit

/-- Concrete hasher state is outside the logical collection models. -/
def std.hash.random.DefaultHasher := Unit

/-- Unsupported direct hasher operation. -/
def std.hash.random.DefaultHasher.Insts.CoreHashHasher.finish
    (_state : std.hash.random.DefaultHasher) : Result U64 := .fail .panic

/-- Unsupported direct hasher operation. -/
def std.hash.random.DefaultHasher.Insts.CoreHashHasher.write
    (_state : std.hash.random.DefaultHasher) (_bytes : Slice U8) :
    Result std.hash.random.DefaultHasher := .fail .panic

/-- Unsupported direct hasher construction. -/
def std.hash.random.RandomState.Insts.CoreHashBuildHasherDefaultHasher.build_hasher
    (_state : std.hash.random.RandomState) : Result std.hash.random.DefaultHasher := .fail .panic

/-- Unsupported direct String hashing; logical collection operations do not invoke it. -/
def alloc.string.String.Insts.CoreHashHash.hash {H : Type}
    (_hasher : core.hash.Hasher H) (_value : String) (_state : H) : Result H := .fail .panic

/-- Unsupported direct Option hashing. -/
def core.option.Option.Insts.CoreHashHash.hash {T H : Type}
    (_hash : core.hash.Hash T) (_hasher : core.hash.Hasher H) (_value : Option T) (_state : H) :
    Result H := .fail .panic
