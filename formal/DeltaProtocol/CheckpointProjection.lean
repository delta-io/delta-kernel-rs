import DeltaProtocol.Artifacts

/-!
Checkpoint and log-compaction representations may project information from commit records. PROTOCOL.md
explicitly omits Remove statistics and tags; retention and Add statistics need their own policies.
A key-preserving payload projection makes the retained observation precise without putting JSON
fields in the state machine. Its faithfulness to a physical schema remains a decoder obligation.
-/

namespace DeltaProtocol

/-- An information projection preserves the reconciliation identity of every action. -/
structure ActionProjection where
  project : Action → Action
  preserves_key : ∀ action, (project action).key = action.key

/-- Projects only Remove payloads; Add contents and every other action remain intact. -/
def ActionProjection.tombstonePayload (eraseDetails : String → String) : ActionProjection where
  project
    | .remove file payload => .remove file (eraseDetails payload)
    | action => action
  preserves_key action := by cases action <;> rfl

/-- Induction over history shows that projection commutes with latest-reference reconciliation.

Preserving keys is essential: erasing a key before reconciliation could expose an older action.
-/
theorem ActionProjection.latest (projection : ActionProjection) (actions : List Action)
    (key : ActionKey) :
    latestAction key (actions.map projection.project) =
      (latestAction key actions).map projection.project := by
  induction actions with
  | nil => rfl
  | cons action rest projectRest =>
    cases later : latestAction key rest <;>
      simp [latestAction, projectRest, later, projection.preserves_key]

/-- Checks a checkpoint against the history's retained information, rather than opaque bytes.

`keep` specifies which reconciled records remain observable, for example a fixed retention
projection. Neither erasure nor expiry can excuse a missing live Add, protocol, or metadata unless
the supplied policy itself discards that information; choosing a faithful policy is explicit.
-/
def StoredCheckpoint.validProjectedForHistory (checkpoint : StoredCheckpoint)
    (history : List Commit) (projection : ActionProjection)
    (keep : Action → Bool := snapshotRecord) : Bool :=
  checkpoint.version + 1 == history.length && checkpoint.usable &&
  representsProjection ((history.flatMap Commit.actions).map projection.project)
    (checkpoint.decoded.actions.map projection.project) keep

/-- A validated checkpoint preserves every projected observation after any common replay tail.

The tail may refresh or remove any prior key. The argument reuses latest-reference composition;
it does not assume the prefix still contains the full JSON payload of an omitted field.
-/
theorem StoredCheckpoint.projected_with_tail {checkpoint : StoredCheckpoint}
    {history : List Commit} {projection : ActionProjection} {keep : Action → Bool}
    (valid : checkpoint.validProjectedForHistory history projection keep = true)
    (tail : List Action) (key : ActionKey) :
    ((latestAction key (checkpoint.decoded.actions ++ tail)).map projection.project).filter keep =
      ((latestAction key (history.flatMap Commit.actions ++ tail)).map projection.project).filter
        keep := by
  have represented := representsProjection_sound (Bool.and_eq_true_iff.mp valid).2
  have composed := represented_prefix_then_tail represented (tail.map projection.project) key
  simpa only [← List.map_append, projection.latest] using composed

/-- Checks a compacted range's retained information without treating it as an atomic commit.

The projection states exactly which payload information is retained. Suppressing records and
every action key remain mandatory; unlike checkpoints, a partial range cannot discard them.
-/
def CompactedRange.validProjectedForHistory (range : CompactedRange)
    (history : List Commit) (projection : ActionProjection) : Bool :=
  range.startVersion < range.endVersion &&
  history.map Commit.version ==
    List.range' range.startVersion (range.endVersion + 1 - range.startVersion) &&
  representsProjection ((history.flatMap Commit.actions).map projection.project)
    (range.actions.map projection.project) (fun _ => true)

/-- An accepted range preserves projected reconciliation from every prior map.

This reuses the inductive latest-reference reconciliation proof on projected action lists.
It proves replacement of a partial interval, including suppression of keys from its prefix;
it makes no claim about information explicitly discarded by the projection.
-/
theorem CompactedRange.projected_preserves_reconcile {range : CompactedRange}
    {history : List Commit} {projection : ActionProjection}
    (valid : range.validProjectedForHistory history projection = true) (entries : ActionMap) :
    reconcile entries (range.actions.map projection.project) =
      reconcile entries ((history.flatMap Commit.actions).map projection.project) := by
  have represented := representsProjection_sound (Bool.and_eq_true_iff.mp valid).2
  apply reconcile_eq_of_latest_eq entries
  intro key
  have latest := represented key
  cases originalLatest : latestAction key
      ((history.flatMap Commit.actions).map projection.project) <;>
    simpa [originalLatest, Option.filter] using latest

end DeltaProtocol
