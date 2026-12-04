import DeltaProtocol
import Lean
import Conformance.ReadCertificate
import Conformance.SnapshotCertificate

/-! Finite physical inventories and certificates for actual read outputs. Codecs stay external. -/

namespace DeltaProtocol.Conformance

open Lean

private instance : Hashable RowOccurrence where
  hash occurrence := hash (occurrence.file.path, occurrence.file.dvId, occurrence.index)

-- Include every stored file key, then test semantic visibility. Tombstones contribute no rows.
private def physicalCandidates {Row : Type} (state : TableState) (meaning : PhysicalRows Row) :
    List RowOccurrence :=
  state.entries.toList.flatMap fun (key, _) => match key with
    | .file file => (List.range (meaning.rowCount file.path)).map (RowOccurrence.mk file)
    | _ => []

private theorem visible_in_candidates {Row : Type} {state : TableState}
    {meaning : PhysicalRows Row} {occurrence : RowOccurrence}
    (visible : state.rowVisible meaning occurrence) :
    occurrence ∈ physicalCandidates state meaning := by
  cases found : state.entries[ActionKey.file occurrence.file]? with
  | none => simp [TableState.rowVisible, TableState.activeFile, found] at visible
  | some action =>
    apply List.mem_flatMap.mpr
    refine ⟨(ActionKey.file occurrence.file, action),
      Std.ExtTreeMap.mem_toList_iff_getElem?_eq_some.mpr found, ?_⟩
    exact List.mem_map.mpr ⟨occurrence.index, List.mem_range.mpr visible.2.1, rfl⟩

/-- Enumerates a decoded snapshot's complete visible occurrence domain; not a read algorithm. -/
def visibleOccurrences {Row : Type} (state : TableState) (meaning : PhysicalRows Row) :
    Std.HashSet RowOccurrence :=
  Std.HashSet.ofList ((physicalCandidates state meaning).filter fun occurrence =>
    decide (state.rowVisible meaning occurrence))

/-- The executable inventory agrees with the core predicate at every file and row index.
In particular it cannot omit an eligible row and still certify a partial result as complete. -/
theorem visibleOccurrences_exact {Row : Type} (state : TableState) (meaning : PhysicalRows Row)
    (occurrence : RowOccurrence) :
    occurrence ∈ visibleOccurrences state meaning ↔ state.rowVisible meaning occurrence := by
  simp only [visibleOccurrences, Std.HashSet.mem_ofList, List.contains_iff_mem,
    List.mem_filter, decide_eq_true_eq]
  exact ⟨And.right, fun visible => ⟨visible_in_candidates visible, visible⟩⟩

/-- A checked output is a correct read of the replayed snapshot under its decoded physical meaning.
No output from the inventory generator is used as the observed rows. -/
theorem physical_certificate_sound {Row : Type} [DecidableEq Row] (state : TableState)
    (meaning : PhysicalRows Row) (output : List Row) (certificate : List RowOccurrence)
    (accepted : checkReadCertificate (visibleOccurrences state meaning) meaning.rowValue
      output certificate = true) : state.CorrectRead meaning output :=
  checkReadCertificate_sound (visibleOccurrences_exact state meaning) accepted

/-- Every correct snapshot read has an accepted certificate, including every permitted output
ordering and multiplicity. The generator need not be trusted to establish this existence. -/
theorem physical_certificate_complete {Row : Type} [DecidableEq Row] (state : TableState)
    (meaning : PhysicalRows Row) (output : List Row) (correct : state.CorrectRead meaning output) :
    ∃ certificate, checkReadCertificate (visibleOccurrences state meaning) meaning.rowValue
      output certificate = true :=
  checkReadCertificate_complete (visibleOccurrences_exact state meaning) correct

/-- Accepted snapshot and row certificates compose into correctness of the original history's
read output. Actual decoded snapshot records supply the observed row domain. -/
theorem snapshot_and_rows_sound {history : List Commit} {projection : ActionProjection}
    {keep : Action → Bool} {fileSize : FileKey → String → Nat} {output : SnapshotOutput}
    {observed canonical : TableState} {Row : Type} [DecidableEq Row]
    {meaning : PhysicalRows Row} {rows : List Row} {certificate : List RowOccurrence}
    (snapshotAccepted : checkSnapshot history projection keep fileSize output = true)
    (observedEntries : observed.entries = reconcile ∅ output.records)
    (replayed : replay history = .ok canonical)
    (preservesFiles : ∀ action,
      ((some (projection.project action)).filter keep).any Action.isLiveAdd = action.isLiveAdd)
    (rowsAccepted : checkReadCertificate (visibleOccurrences observed meaning) meaning.rowValue
      rows certificate = true) : canonical.CorrectRead meaning rows :=
  checked_snapshot_reads_sound snapshotAccepted observedEntries replayed preservesFiles
    (physical_certificate_sound observed meaning rows certificate rowsAccepted)

private def nullableRows (value : Json) : Except String (List (Option Int)) := do
  (← value.getArr?).toList.mapM fun row =>
    if row.isNull then pure none else some <$> row.getInt?

private def parseOccurrence (value : Json) : Except String RowOccurrence := do
  let path ← value.getObjVal? "path" >>= Json.getStr?
  let dvId ← if (value.getObjValD "dvId").isNull then pure none
    else some <$> (value.getObjVal? "dvId" >>= Json.getStr?)
  return {
    file := { path, dvId }
    index := ← value.getObjVal? "index" >>= Json.getNat? }

/-- Decodes physical meanings independently supplied by the fixture author. Every live file and
DV must be present; actual Parquet/DV byte decoding remains a separate refinement obligation. -/
private def physicalMeaning (request : Json) (states : Array TableState) :
    Except String (PhysicalRows (Option Int)) := do
  let files ← (← request.getObjVal? "physicalRead" >>= fun program =>
    program.getObjVal? "files" >>= Json.getArr?).toList.mapM fun value => do
      return (← value.getObjVal? "path" >>= Json.getStr?,
        (← value.getObjVal? "rows" >>= nullableRows).toArray)
  unless (files.map Prod.fst).Nodup do throw "duplicate physical file path"
  let mut deletions : List (String × Std.HashSet Nat) := []
  for state in states do
    for (_, action) in state.entries.toList do
      if let .add key _ := action then
        let some (_, rows) := files.find? (fun entry => entry.1 == key.path)
          | throw "missing physical file meaning"
        if let some identity := key.dvId then
          let value ← request.getObjVal? "deletions" >>= fun values => values.getObjVal? identity
          let deleted ← (← value.getArr?).toList.mapM Json.getNat?
          unless deleted.all (· < rows.size) do throw "DV index exceeds physical file rows"
          deletions := (identity, Std.HashSet.ofList deleted) :: deletions
  let rows := fun path => ((files.find? fun entry => entry.1 == path).map Prod.snd).getD #[]
  return {
    rowCount := fun path => (rows path).size
    value := fun path index => (rows path)[index]?.getD none
    deleted := fun identity index =>
      ((deletions.find? fun entry => entry.1 == identity).map fun entry =>
        entry.2.contains index).getD false }

/-- Keeps diagnostic expected rows outside the specification and checks separately supplied,
observed outputs against the proved certificate checker. -/
def physicalRowObservations (request : Json) (states : Array TableState)
    (readStates : Array (Option TableState)) : Except String Json := do
  let meaning ← physicalMeaning request states
  let inventories := states.map fun state => visibleOccurrences state meaning
  let rows := inventories.map fun inventory => toJson (inventory.toList.map meaning.rowValue)
  let mut checks := #[]
  if !(request.getObjValD "readCertificates").isNull then
    let observations ← request.getObjVal? "readCertificates" >>= Json.getArr?
    for (observation, index) in observations.toList.zipIdx do
      let version ← observation.getObjVal? "version" >>= Json.getNat?
      unless version < states.size do throw "read certificate outside history"
      let some (some observed) := readStates[index]? | do
        checks := checks.push (toJson false)
        continue
      let inventory := visibleOccurrences observed meaning
      let output ← observation.getObjVal? "rows" >>= nullableRows
      let certificate ← (← observation.getObjVal? "occurrences" >>= Json.getArr?).toList.mapM
        parseOccurrence
      checks := checks.push (toJson
        (checkReadCertificate inventory meaning.rowValue output certificate))
  return Json.mkObj [("physicalRows", .arr rows), ("readChecks", .arr checks)]

end DeltaProtocol.Conformance
