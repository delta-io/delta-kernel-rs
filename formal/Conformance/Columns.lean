import DeltaProtocol
import Lean

/-!
Explicit finite interpretations for column-write laws. Nullable integers stand for stored cells;
generated expressions use a small named vocabulary. Rows actually written, default requests,
identity proposals, and column-addition commands are supplied independently of Add actions.
This is neither SQL evaluation nor an inference of write intent from a client's implementation.
-/

namespace DeltaProtocol.Conformance

open Lean

private abbrev Row := Option Int

private def cell (value : Json) : Except String Row :=
  if value.isNull then .ok none else some <$> value.getInt?

private def expression (value : Json) : Except String (Row → Option Int) := do
  match ← value.getStr? with
  | "identity" => return id
  | "null" => return fun _ => none
  | "zero" => return fun _ => some 0
  | "negate" => return fun row => row.map Int.neg
  | name => throw s!"generated expression outside finite vocabulary: {name}"

private def identityMetadata (value : Json) : Except String (String × IdentityMetadata) := do
  let name ← value.getObjVal? "name" >>= Json.getStr?
  let metadata : IdentityMetadata := {
    config := {
      start := ← value.getObjVal? "start" >>= Json.getInt?
      step := ← value.getObjVal? "step" >>= Json.getInt?
      allowExplicitInsert := ← value.getObjVal? "allowExplicitInsert" >>= Json.getBool? }
    highWaterMark := ← value.getObjVal? "highWaterMark" >>= cell }
  return (name, metadata)

private def requirements (value : Json) : Except String (ColumnRequirements Row Int) := do
  let generated ← (← value.getObjVal? "generated" >>= Json.getArr?).toList.mapM fun rule => do
    return { stored := id, evaluate := ← expression rule : GenerationRule Row Int }
  let identities ← (← value.getObjVal? "identities" >>= Json.getArr?).toList.mapM identityMetadata
  unless (identities.map Prod.fst).Nodup do throw "duplicate identity column metadata"
  return {
    generated
    defaults := ← fromJson? (← value.getObjVal? "defaults")
    variantDefaultsNull := ← value.getObjVal? "variantDefaultsNull" >>= Json.getBool?
    identities }

private def assignment (value : Json) : Except String (DefaultAssignment Int) := do
  let request ← match ← value.getObjVal? "request" >>= Json.getStr? with
    | "omitted" => pure DefaultRequest.omitted
    | "default" => pure DefaultRequest.useDefault
    | "explicit" => DefaultRequest.explicit <$> (value.getObjVal? "explicit" >>= cell)
    | name => throw s!"unknown default request: {name}"
  return {
    request
    evaluated := ← value.getObjVal? "evaluated" >>= cell
    written := ← value.getObjVal? "written" >>= cell }

private def identityWrite (value : Json) : Except String (String × IdentityWrite) := do
  let generated ← (← value.getObjVal? "generated" >>= Json.getArr?).toList.mapM fun candidate => do
    let proposal : IdentityCandidate := {
      index := ← candidate.getObjVal? "index" >>= Json.getNat?
      value := ← candidate.getObjVal? "value" >>= Json.getInt? }
    return proposal
  return (← value.getObjVal? "name" >>= Json.getStr?, {
    generated, explicitValues := ← fromJson? (← value.getObjVal? "explicitValues") })

private structure WriteMeaning where
  rows : List Row
  defaults : List (DefaultAssignment Int)
  addedColumns : List String
  identities : List (String × IdentityWrite)

private def writeMeaning (value : Json) : Except String WriteMeaning := do
  let identities ← (← value.getObjVal? "identities" >>= Json.getArr?).toList.mapM identityWrite
  unless (identities.map Prod.fst).Nodup do throw "duplicate identity write meaning"
  return {
    rows := ← (← value.getObjVal? "rows" >>= Json.getArr?).toList.mapM cell
    defaults := ← (← value.getObjVal? "defaults" >>= Json.getArr?).toList.mapM assignment
    addedColumns := ← fromJson? (← value.getObjVal? "addedColumns")
    identities }

/-- Decodes optional column meanings, requiring explicit metadata and per-version write inputs. -/
def decodeColumns (value : Json) (commits : List Commit) :
    Except String (Option (ColumnWriteSemantics Row Int)) := do
  if value.isNull then return none
  let metadata ← (← value.getObjVal? "metadata" >>= Json.getArr?).toList.mapM fun entry => do
    let version ← entry.getObjVal? "version" >>= Json.getNat?
    let some commit := commits.find? (fun commit => commit.version == version)
      | throw "column metadata interpretation outside history"
    let some payload := commit.actions.findSome? (fun action => match action with
      | .metadata payload => some payload | _ => none)
      | throw "column metadata interpretation requires a metadata action"
    return (payload, ← requirements entry)
  unless (metadata.map Prod.fst).Nodup do throw "duplicate column metadata interpretation"
  let writes ← (← value.getObjVal? "commits" >>= Json.getArr?).toList.mapM fun entry => do
    return (← entry.getObjVal? "version" >>= Json.getNat?, ← writeMeaning entry)
  unless (writes.map Prod.fst).Nodup do throw "duplicate column-write version"
  unless writes.all (fun entry => commits.any (fun commit => commit.version == entry.1)) do
    throw "column-write interpretation outside history"
  let mut current : ColumnRequirements Row Int := {}
  for commit in commits do
    for action in commit.actions do
      if let .metadata payload := action then
        let some (_, requirements) := metadata.find? (fun entry => entry.1 == payload)
          | throw "missing column metadata interpretation"
        current := requirements
    let some (_, write) := writes.find? (fun entry => entry.1 == commit.version)
      | throw "missing column-write interpretation"
    unless (write.identities.map Prod.fst).Perm (current.identities.map Prod.fst) do
      throw "identity write meanings must name each current identity column exactly once"
  let atVersion := fun commit =>
    (writes.find? fun entry => entry.1 == commit.version).map Prod.snd
  return some {
    metadata := fun payload =>
      ((metadata.find? fun entry => entry.1 == payload).map Prod.snd).getD {}
    writtenRows := fun commit => ((atVersion commit).map WriteMeaning.rows).getD []
    defaultAssignments := fun commit => ((atVersion commit).map WriteMeaning.defaults).getD []
    addedColumns := fun commit => ((atVersion commit).map WriteMeaning.addedColumns).getD []
    identityWrites := fun commit name =>
      (((atVersion commit).bind fun write =>
        write.identities.find? fun entry => entry.1 == name).map Prod.snd).getD {}
    identityValue := fun _ row => row }

/-- Additional rejection categories stay separate from public Delta error identities. -/
def columnObligationName : ColumnObligation → String
  | .supported => "supported" | .generated => "generated" | .defaults => "defaults"
  | .newColumns => "newColumns" | .variantDefaults => "variantDefaults"
  | .identities => "identities"
  | .identityFreshness => "identityFreshness"

end DeltaProtocol.Conformance
