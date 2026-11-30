import DeltaProtocol.CheckpointProjection

/-! Checkpoints, Add File and Remove File, and Metadata Cleanup in PROTOCOL.md. -/

namespace DeltaProtocol

/-- Clock and retention interval at checkpoint creation. Timestamp decoding applies to each
Remove payload individually and must agree before and after checkpoint payload projection. -/
structure CheckpointRetention where
  now : Int
  interval : Nat
  deletionTime : String → Option Int

/-- Records necessary at this clock. An undated Remove has no established expiry. -/
def CheckpointRetention.required (policy : CheckpointRetention) : Action → Bool
  | .remove _ payload =>
    !(policy.deletionTime payload).any (tombstoneExpired policy.now policy.interval)
  | action => snapshotRecord action

/-- Advancing the clock under a fixed retention interval cannot make an expired record required. -/
theorem CheckpointRetention.required_earlier (policy : CheckpointRetention) (later : Int)
    (ordered : policy.now ≤ later) (action : Action)
    (required : ({ policy with now := later } : CheckpointRetention).required action = true) :
    policy.required action = true := by
  cases action <;> try exact required
  case remove file payload =>
    cases dated : policy.deletionTime payload with
    | none => simp [CheckpointRetention.required, dated]
    | some removedAt =>
      simp [CheckpointRetention.required, dated, tombstoneExpired] at required ⊢
      omega

-- The required records cannot be omitted. A retained expired Remove must still be the
-- latest record at its key. The presence test grants no exception to removed-domain suppression.
private def retainedProjection (stored : StoredCheckpoint) (policy : CheckpointRetention)
    (action : Action) : Bool :=
  snapshotRecord action && (policy.required action || (stored.state.entries[action.key]?).isSome)

/-- Validates a decoded checkpoint at its production clock. Expiry may omit only expired
Remove records, after reconciliation. A retained record must agree with the latest projected
action, and protocol, metadata, live Adds, active domains, and transaction identifiers are required.
-/
def StoredCheckpoint.validRetainedForHistory (stored : StoredCheckpoint)
    (history : List Commit) (projection : ActionProjection) (policy : CheckpointRetention) : Bool :=
  stored.validProjectedForHistory history projection (retainedProjection stored policy)

/-- A time-aware checkpoint and any faithfully represented tail preserve every record required
at a later clock with the same retention interval. A timestamp belongs to the winning action,
so a later Remove of the same key is tested at its own timestamp. -/
theorem StoredCheckpoint.retained_with_tail {stored : StoredCheckpoint} {history : List Commit}
    {projection : ActionProjection} {policy : CheckpointRetention}
    (valid : stored.validRetainedForHistory history projection policy = true)
    (later : Int) (ordered : policy.now ≤ later) (tail : List Action) (key : ActionKey) :
    ((latestAction key (stored.decoded.actions ++ tail)).map projection.project).filter
        ({ policy with now := later } : CheckpointRetention).required =
      ((latestAction key (history.flatMap Commit.actions ++ tail)).map projection.project).filter
        ({ policy with now := later } : CheckpointRetention).required := by
  have represented := representsProjection_sound (Bool.and_eq_true_iff.mp valid).2
  have covered (action : Action)
      (required : ({ policy with now := later } : CheckpointRetention).required action = true) :
      retainedProjection stored policy action = true := by
    have requiredBefore := policy.required_earlier later ordered action required
    cases action <;> simp_all [retainedProjection, CheckpointRetention.required, snapshotRecord]
  have composed :=
    represented_prefix_then_tail_of_subset represented covered (tail.map projection.project) key
  simpa only [← List.map_append, projection.latest] using composed

/-- A valid retained checkpoint followed by whole commit/compaction segments reconstructs every
required record at a later clock, regardless of the available tail representation. -/
theorem StoredCheckpoint.retained_with_replay {stored : StoredCheckpoint}
    {history tail : List Commit} {batches : List (List Action)}
    {projection : ActionProjection} {policy : CheckpointRetention}
    (valid : stored.validRetainedForHistory history projection policy = true)
    (later : Int) (ordered : policy.now ≤ later)
    (replay : ReplayWitness tail batches) (key : ActionKey) :
    ((latestAction key (stored.decoded.actions ++ batches.flatten)).map projection.project).filter
        ({ policy with now := later } : CheckpointRetention).required =
      ((latestAction key ((history ++ tail).flatMap Commit.actions)).map projection.project).filter
        ({ policy with now := later } : CheckpointRetention).required := by
  rw [replay.latest, List.flatMap_append]
  exact stored.retained_with_tail valid later ordered (tail.flatMap Commit.actions) key

/-- An accepted load from a retained checkpoint has a whole available suffix, and the
loaded state agrees on every required record with replay of the original history and that suffix.
-/
theorem StoredCheckpoint.retained_load_sound {stored : StoredCheckpoint} {history : List Commit}
    {projection : ActionProjection} {policy : CheckpointRetention}
    (valid : stored.validRetainedForHistory history projection policy = true)
    (later : Int) (ordered : policy.now ≤ later)
    {available : List Commit} {count : Nat} {loaded : TableState}
    (accepted : loadTail available count stored.state = .ok loaded) :
    ∃ tail : List Commit, tail.length = count ∧ (∀ entry ∈ tail, entry ∈ available) ∧
      ∀ key, (loaded.entries[key]?.map projection.project).filter
          ({ policy with now := later } : CheckpointRetention).required =
        ((latestAction key ((history ++ tail).flatMap Commit.actions)).map
          projection.project).filter ({ policy with now := later } : CheckpointRetention).required := by
  obtain ⟨tail, lengthMatches, availableTail, replayed⟩ :=
    loadTail_replays_available available count accepted
  refine ⟨tail, lengthMatches, availableTail, fun key => ?_⟩
  rw [replayFrom_entries tail replayed]
  simp only [StoredCheckpoint.state, ← reconcile_append, reconcile_lookup_latest,
    Std.ExtTreeMap.getElem?_empty, Option.orElse_eq_or, Option.or_none, List.flatMap_append]
  exact stored.retained_with_tail valid later ordered (tail.flatMap Commit.actions) key

private theorem find_after_cutoff (commits : List Commit) {cutoff cursor : Nat}
    (retained : cutoff ≤ cursor) :
    (commits.filter (fun commit => retainLogVersion cutoff commit.version)).find?
        (fun commit => commit.version == cursor) =
      commits.find? (fun commit => commit.version == cursor) := by
  rw [List.find?_filter]
  apply congrArg (fun predicate : Commit → Bool => commits.find? predicate)
  funext commit
  by_cases wanted : commit.version = cursor
  · simp [retainLogVersion, wanted, retained]
  · simp [wanted]

/-- Deleting canonical commits before a cutoff leaves every load from a cursor at or beyond it
unchanged. The induction preserves missing-entry and malformed-entry failures as well as successes.
-/
theorem loadTail_after_cleanup (commits : List Commit) (cutoff count : Nat)
    (root : TableState) (covered : cutoff ≤ root.nextVersion) :
    loadTail (commits.filter (fun commit => retainLogVersion cutoff commit.version)) count root =
      loadTail commits count root := by
  induction count generalizing root with
  | zero => rfl
  | succ count sameTail =>
    simp only [loadTail, find_after_cutoff commits covered]
    cases commits.find? (fun commit => commit.version == root.nextVersion) with
    | none => rfl
    | some commit =>
      cases applied : applyCommit root commit with
      | error reason => simp only [applied]
      | ok next =>
        have advanced := applyCommit_nextVersion applied
        simpa only [applied] using sameTail next (by omega)

/-- Cleanup preserves the cutoff commit used to obtain checkpoint-version provenance. -/
theorem cleanup_retains_anchor (commits : List Commit) (cutoff : Nat) :
    (commits.filter (fun commit => retainLogVersion cutoff commit.version)).find?
        (fun commit => commit.version == cutoff) =
      commits.find? (fun commit => commit.version == cutoff) :=
  find_after_cutoff commits (Nat.le_refl cutoff)

end DeltaProtocol
