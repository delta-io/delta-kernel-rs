import DeltaProtocol.Snapshot

/-! Finite snapshot checking, separately proved against declarative latest-reference semantics. -/

namespace DeltaProtocol.Conformance

/-- Checks a finite output map at every source or output key. Checking output keys rejects extras;
checking source keys rejects omissions, including records suppressed by later tombstones. -/
def checkSnapshotRecords (source : List Action) (projection : ActionProjection)
    (keep : Action → Bool) (records : List Action) : Bool :=
  let expected := reconcile ∅ source
  let observed := reconcile ∅ records
  decide (records.map Action.key).Nodup &&
    ((source ++ records).map Action.key).all fun key =>
      observed[key]? == (expected[key]?.map projection.project).filter keep

/-- Finite checking is equivalent to correctness at every possible reconciliation key.
Keys outside the checked support are absent from both histories, by the latest-reference lemma. -/
theorem checkSnapshotRecords_iff (source : List Action) (projection : ActionProjection)
    (keep : Action → Bool) (records : List Action) :
    checkSnapshotRecords source projection keep records = true ↔
      SnapshotResult source projection keep records := by
  simp only [checkSnapshotRecords, Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true,
    beq_iff_eq, reconcile_lookup_latest, Std.ExtTreeMap.getElem?_empty,
    Option.orElse_eq_or, Option.or_none]
  constructor
  · rintro ⟨unique, checked⟩
    refine ⟨unique, fun key => ?_⟩
    by_cases inSupport : key ∈ (source ++ records).map Action.key
    · exact checked key inSupport
    · have absent : key ∉ source.map Action.key ∧ key ∉ records.map Action.key := by
        simpa only [List.map_append, List.mem_append, not_or] using inSupport
      rw [(latestAction_eq_none_iff key records).mpr absent.2,
        (latestAction_eq_none_iff key source).mpr absent.1]
      rfl
  · rintro ⟨unique, correct⟩
    exact ⟨unique, fun key _ => correct key⟩

/-- Checks an actual decoded output, including target version and required file totals. -/
def checkSnapshot (history : List Commit) (projection : ActionProjection) (keep : Action → Bool)
    (fileSize : FileKey → String → Nat) (output : SnapshotOutput) : Bool :=
  output.version == history.getLast?.map Commit.version &&
  checkSnapshotRecords (history.flatMap Commit.actions) projection keep output.records &&
  output.numFiles == (snapshotFileSizes fileSize output.records).length &&
  output.tableSizeBytes == (snapshotFileSizes fileSize output.records).sum

/-- The checker accepts exactly the independent core snapshot contract. No generated expected
snapshot is supplied as a premise; the authoritative input is the decoded commit history. -/
theorem checkSnapshot_iff (history : List Commit) (projection : ActionProjection)
    (keep : Action → Bool) (fileSize : FileKey → String → Nat) (output : SnapshotOutput) :
    checkSnapshot history projection keep fileSize output = true ↔
      output.Correct history projection keep fileSize := by
  simp only [checkSnapshot, SnapshotOutput.Correct, Bool.and_eq_true, beq_iff_eq,
    checkSnapshotRecords_iff, and_assoc]

/-- An accepted snapshot plus a correct read of its observed files yields a correct history read.
This composes the finite checker, latest-reference semantics, and the declarative row contract. -/
theorem checked_snapshot_reads_sound {history : List Commit} {projection : ActionProjection}
    {keep : Action → Bool} {fileSize : FileKey → String → Nat} {output : SnapshotOutput}
    {observed canonical : TableState} {Row : Type} {meaning : PhysicalRows Row} {rows : List Row}
    (accepted : checkSnapshot history projection keep fileSize output = true)
    (observedEntries : observed.entries = reconcile ∅ output.records)
    (replayed : replay history = .ok canonical)
    (preservesFiles : ∀ action,
      ((some (projection.project action)).filter keep).any Action.isLiveAdd = action.isLiveAdd)
    (read : observed.CorrectRead meaning rows) : canonical.CorrectRead meaning rows :=
  ((checkSnapshot_iff history projection keep fileSize output).mp accepted).2.1.reads_sound
    observedEntries replayed preservesFiles read

end DeltaProtocol.Conformance
