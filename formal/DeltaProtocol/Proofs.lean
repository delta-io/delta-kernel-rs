import DeltaProtocol.Model

/-!
Properties of action reconciliation. Permutation results concern complete atomic commits;
the history-splitting result partitions histories only at commit boundaries.

The argument follows three steps: map updates implement the latest-reference rule, independent
updates commute, and those facts lift to whole commits and histories. The final lemmas describe
what readers observe for individual action types.
-/

namespace DeltaProtocol

/-- Describes the latest matching action directly, without constructing a snapshot map. -/
def latestAction (key : ActionKey) : List Action → Option Action
  | [] => none
  | action :: rest =>
    match latestAction key rest with
    | some latest => some latest
    | none => if action.key = key then some action else none

/-- A latest reference is an actual input action, rather than a fabricated map entry. -/
theorem latestAction_mem (key : ActionKey) (actions : List Action) (action : Action)
    (latest : latestAction key actions = some action) : action ∈ actions := by
  induction actions with
  | nil => simp [latestAction] at latest
  | cons head rest fromRest =>
    cases later : latestAction key rest with
    | some value =>
      have same : value = action := by simpa [latestAction, later] using latest
      exact List.mem_cons_of_mem head (fromRest (same ▸ later))
    | none =>
      by_cases sameKey : head.key = key
      · have same : head = action := by simpa [latestAction, later, sameKey] using latest
        exact same ▸ List.mem_cons_self
      · simp [latestAction, later, sameKey] at latest

/-- An action at another key cannot affect this key's latest reference. -/
theorem latestAction_cons_of_ne {key : ActionKey} {action : Action} (rest : List Action)
    (different : action.key ≠ key) :
    latestAction key (action :: rest) = latestAction key rest := by
  cases latest : latestAction key rest <;> simp [latestAction, different, latest]

/-- A key has no latest reference exactly when the action history never mentions it. -/
theorem latestAction_eq_none_iff (key : ActionKey) (actions : List Action) :
    latestAction key actions = none ↔ key ∉ actions.map Action.key := by
  induction actions with
  | nil => simp [latestAction]
  | cons action rest absentRest =>
    cases latest : latestAction key rest <;> simp_all [latestAction, eq_comm]

/-- In a duplicate-free representation, every included action is its key's latest reference. -/
theorem latestAction_of_unique {actions : List Action} (unique : (actions.map Action.key).Nodup)
    {action : Action} (present : action ∈ actions) :
    latestAction action.key actions = some action := by
  induction actions with
  | nil => simp at present
  | cons head rest fromRest =>
    obtain ⟨absent, restUnique⟩ := List.nodup_cons.mp unique
    rcases List.mem_cons.mp present with rfl | inRest
    · have noLater := (latestAction_eq_none_iff action.key rest).mpr absent
      simp [latestAction, noLater]
    · simp [latestAction, fromRest restUnique inRest]

/-- An action replaces exactly the previous value at its key. -/
theorem putAction_lookup (entries : ActionMap) (action : Action) (key : ActionKey) :
    (putAction entries action)[key]? =
      if action.key = key then some action else entries[key]? := by
  simp [putAction, Std.ExtTreeMap.getElem?_insert]

/-- Forward map replay implements the protocol's latest-reference rule at every key. -/
theorem reconcile_lookup_latest (entries : ActionMap) (actions : List Action)
    (key : ActionKey) :
    (reconcile entries actions)[key]? =
      (latestAction key actions).orElse (fun _ => entries[key]?) := by
  induction actions generalizing entries with
  | nil => rfl
  | cons action rest replayRest =>
    change (reconcile (putAction entries action) rest)[key]? = _
    rw [replayRest]
    cases latestInRest : latestAction key rest with
    -- A later matching action overrides the head; otherwise the head can supply the value.
    | some value => simp [latestAction, latestInRest]
    | none =>
      simp only [latestAction, latestInRest, Option.orElse_none, putAction_lookup]
      split <;> rfl

/-- Equal latest references imply equal reconciliation from every prior table state. -/
theorem reconcile_eq_of_latest_eq (entries : ActionMap) {first second : List Action}
    (same : ∀ key, latestAction key first = latestAction key second) :
    reconcile entries first = reconcile entries second := by
  apply Std.ExtTreeMap.ext_getElem?
  intro key
  rw [reconcile_lookup_latest, reconcile_lookup_latest, same]

/-- Equal reconciled maps from creation give the same independent latest-reference observations. -/
theorem latestAction_eq_of_reconcile_eq {first second : List Action}
    (same : reconcile ∅ first = reconcile ∅ second) (key : ActionKey) :
    latestAction key first = latestAction key second := by
  have lookup := congrArg (fun entries : ActionMap => entries[key]?) same
  simpa [reconcile_lookup_latest] using lookup

/-- Each reconciled action comes from the prior map or the newly replayed actions. -/
theorem reconcile_lookup_origin {entries : ActionMap} {actions : List Action}
    {key : ActionKey} {action : Action}
    (found : (reconcile entries actions)[key]? = some action) :
    entries[key]? = some action ∨ action ∈ actions := by
  rw [reconcile_lookup_latest] at found
  cases latest : latestAction key actions with
  | none => exact .inl (by simpa [latest] using found)
  | some value =>
    have same : value = action := by simpa [latest] using found
    exact .inr (latestAction_mem key actions action (same ▸ latest))

/-- Updating distinct reconciliation keys commutes. -/
theorem putAction_commute (entries : ActionMap) (a b : Action)
    (distinct : a.key ≠ b.key) :
    putAction (putAction entries a) b = putAction (putAction entries b) a := by
  -- At an arbitrary lookup key, at most one of these updates can change the value.
  apply Std.ExtTreeMap.ext_getElem?
  intro key
  by_cases firstMatches : a.key = key
  · have secondDoesNotMatch : b.key ≠ key := by
      intro secondMatches
      exact distinct (firstMatches.trans secondMatches.symm)
    simp [putAction_lookup, firstMatches, secondDoesNotMatch]
  · simp [putAction_lookup, firstMatches]

private theorem key_injective_of_nodup {actions : List Action}
    (unique : (actions.map Action.key).Nodup) {a b : Action}
    (firstInActions : a ∈ actions) (secondInActions : b ∈ actions)
    (sameKey : a.key = b.key) : a = b := by
  have firstLatest := latestAction_of_unique unique firstInActions
  have secondLatest := latestAction_of_unique unique secondInActions
  rw [sameKey, secondLatest] at firstLatest
  exact (Option.some.inj firstLatest).symm

/-- Reordering a list of actions with unique reconciliation keys preserves the finite map. -/
theorem reconcile_permutation (entries : ActionMap) {actions reordered : List Action}
    (permutation : actions.Perm reordered) (unique : (actions.map Action.key).Nodup) :
    reconcile entries actions = reconcile entries reordered := by
  apply permutation.foldl_eq'
  intro a firstInActions b secondInActions current
  -- The fold theorem asks about any two members, including an action paired with itself.
  by_cases same : a.key = b.key
  · have equal := key_injective_of_nodup unique firstInActions secondInActions same
    subst b
    rfl
  · exact putAction_commute current a b same

/-- The structural uniqueness checks do not depend on action order. -/
theorem commit_unique_permutation (commit : Commit) {reordered : List Action}
    (permutation : commit.actions.Perm reordered) :
    ({ commit with actions := reordered } : Commit).Unique ↔ commit.Unique := by
  unfold Commit.Unique
  have sameKeyUniqueness := (permutation.map Action.key).nodup_iff.symm
  have sameAddPathUniqueness := (permutation.filterMap Action.addPath).nodup_iff.symm
  have sameRemovePathUniqueness := (permutation.filterMap Action.removePath).nodup_iff.symm
  exact and_congr sameKeyUniqueness
    (and_congr sameAddPathUniqueness sameRemovePathUniqueness)

/-- Both accepted states and structural rejection are invariant under within-commit reordering. -/
theorem applyCommit_permutation (state : TableState) (commit : Commit)
    {reordered : List Action} (permutation : commit.actions.Perm reordered) :
    applyCommit state commit = applyCommit state { commit with actions := reordered } := by
  have sameUniquenessChecks := commit_unique_permutation commit permutation
  by_cases unique : commit.Unique
  · have reorderedUnique := sameUniquenessChecks.mpr unique
    have sameReconciledState := reconcile_permutation state.entries permutation unique.1
    simp [applyCommit, unique, reorderedUnique, sameReconciledState]
  · have reorderedNotUnique : ¬({ commit with actions := reordered } : Commit).Unique :=
      fun reorderedUnique => unique (sameUniquenessChecks.mp reorderedUnique)
    simp [applyCommit, unique, reorderedNotUnique]

private structure CommitFacts (state : TableState) (commit : Commit)
    (next : TableState) : Prop where
  version : commit.version = state.nextVersion
  cursor : next.nextVersion = state.nextVersion + 1
  provenance : next.commitInfo = commit.commitInfo
  wellFormed : next.WellFormed
  entries : next.entries = reconcile state.entries commit.actions

private theorem accepted_commit_facts {state next : TableState} {commit : Commit}
    (accepted : applyCommit state commit = .ok next) : CommitFacts state commit next := by
  unfold applyCommit at accepted
  split at accepted
  · contradiction
  · rename_i versionMatches
    split at accepted
    · contradiction
    · dsimp only at accepted
      split at accepted
      · rename_i candidateWellFormed
        cases accepted
        exact ⟨Decidable.of_not_not versionMatches, rfl, rfl, candidateWellFormed, rfl⟩
      · contradiction

/-- Every accepted commit produces a well-formed snapshot; rejection leaves the input immutable. -/
theorem applyCommit_preserves_invariants {state next : TableState} {commit : Commit}
    (accepted : applyCommit state commit = .ok next) : next.WellFormed := by
  exact (accepted_commit_facts accepted).wellFormed

/-- Accepted commit replay uses the same action reconciliation as the latest-reference theorem. -/
theorem applyCommit_entries {state next : TableState} {commit : Commit}
    (accepted : applyCommit state commit = .ok next) :
    next.entries = reconcile state.entries commit.actions := by
  exact (accepted_commit_facts accepted).entries

/-- Accepted commits advance by exactly one version and replace commit-local information. -/
theorem applyCommit_advances {state next : TableState} {commit : Commit}
    (accepted : applyCommit state commit = .ok next) :
    next.nextVersion = commit.version + 1 ∧ next.commitInfo = commit.commitInfo := by
  have facts := accepted_commit_facts accepted
  exact ⟨by rw [facts.version]; exact facts.cursor, facts.provenance⟩

/-- Each accepted atomic commit advances the prior replay cursor by exactly one version. -/
theorem applyCommit_nextVersion {state next : TableState} {commit : Commit}
    (accepted : applyCommit state commit = .ok next) :
    next.nextVersion = state.nextVersion + 1 := by
  exact (accepted_commit_facts accepted).cursor

/-- Successful nonempty replay consists of one accepted commit and a successful suffix. -/
theorem replayFrom_cons_ok {state next : TableState} {commit : Commit} {rest : List Commit}
    (accepted : replayFrom state (commit :: rest) = .ok next) :
    ∃ middle, applyCommit state commit = .ok middle ∧ replayFrom middle rest = .ok next := by
  cases applied : applyCommit state commit with
  | error reason => simp [replayFrom, applied] at accepted
  | ok middle => exact ⟨middle, rfl, by simpa [replayFrom, applied] using accepted⟩

/-- An invariant preserved by every accepted commit holds after any successful replay.

Induction over the history handles replay once; callers supply only their initial invariant
and its single-commit preservation argument.
-/
theorem replayFrom_preserves (invariant : TableState → Prop)
    (step : ∀ {before after : TableState} {commit : Commit},
      applyCommit before commit = .ok after → invariant before → invariant after)
    (history : List Commit) {state next : TableState}
    (initial : invariant state) (accepted : replayFrom state history = .ok next) :
    invariant next := by
  induction history generalizing state with
  | nil => cases accepted; exact initial
  | cons commit rest preserveRest =>
    obtain ⟨middle, applied, replayed⟩ := replayFrom_cons_ok accepted
    exact preserveRest (step applied initial) replayed

/-- Successful replay advances by the number of whole commits, from every starting state. -/
theorem replayFrom_nextVersion (history : List Commit) {state next : TableState}
    (accepted : replayFrom state history = .ok next) :
    next.nextVersion = state.nextVersion + history.length := by
  induction history generalizing state with
  | nil =>
    have sameState : state = next := Except.ok.inj accepted
    simp [sameState]
  | cons commit rest replayRest =>
    obtain ⟨middle, applied, replayed⟩ := replayFrom_cons_ok accepted
    rw [replayRest replayed, applyCommit_nextVersion applied]
    simp [Nat.add_comm, Nat.add_left_comm]

/-- Replaying two history segments agrees with replaying their concatenation, including errors. -/
theorem replayFrom_append (state : TableState)
    (firstPart secondPart : List Commit) :
    replayFrom state (firstPart ++ secondPart) =
      (replayFrom state firstPart >>= fun intermediate => replayFrom intermediate secondPart) := by
  induction firstPart generalizing state with
  | nil => rfl
  | cons commit rest replayRest =>
    simp only [List.cons_append, replayFrom]
    cases commitResult : applyCommit state commit with
    | error reason => rfl
    | ok next => exact replayRest next

/-- Successful replay from a well-formed state preserves its invariants. -/
theorem replayFrom_preserves_invariants {state next : TableState} (history : List Commit)
    (initial : state.WellFormed) (accepted : replayFrom state history = .ok next) :
    next.WellFormed := by
  exact replayFrom_preserves TableState.WellFormed
    (fun accepted _ => applyCommit_preserves_invariants accepted) history initial accepted

/-- A successful nonempty history creates a well-formed table. -/
theorem replay_creates_wellFormed {first : Commit} {rest : List Commit} {next : TableState}
    (accepted : replay (first :: rest) = .ok next) : next.WellFormed := by
  obtain ⟨created, applied, replayed⟩ := replayFrom_cons_ok accepted
  exact replayFrom_preserves_invariants rest (applyCommit_preserves_invariants applied) replayed

/-- In a well-formed snapshot, a stored action belongs to its actual reconciliation key. -/
theorem TableState.lookup_key {state : TableState} (wellFormed : state.WellFormed)
    {key : ActionKey} {action : Action} (found : state.entries[key]? = some action) :
    key = action.key := by
  have member := Std.ExtTreeMap.mem_toList_iff_getElem?_eq_some.mpr found
  exact of_decide_eq_true (List.all_eq_true.mp wellFormed.2.2.2.2 (key, action) member)

/-- A live-file observation in a well-formed table identifies the complete stored Add action. -/
theorem TableState.activeFile_lookup {state : TableState} (wellFormed : state.WellFormed)
    {file : FileKey} {payload : String} (live : state.activeFile file = some payload) :
    state.entries[ActionKey.file file]? = some (.add file payload) := by
  unfold TableState.activeFile at live
  cases found : state.entries[ActionKey.file file]? with
  | none => simp [found] at live
  | some action =>
    have coherent := TableState.lookup_key wellFormed found
    cases action <;> simp_all [Action.key]

/-- A property of retained and newly added logical files holds for every live file after a commit.

This lifts the latest-reference invariant to file observations, so constraint and data invariants
need not repeat action-map case analysis.
-/
theorem applyCommit_preserves_file_property {before after : TableState} {commit : Commit}
    (accepted : applyCommit before commit = .ok after) (property : FileKey → String → Prop)
    (retained : ∀ file payload, before.activeFile file = some payload → property file payload)
    (written : ∀ file payload, Action.add file payload ∈ commit.actions → property file payload) :
    ∀ file payload, after.activeFile file = some payload → property file payload := by
  intro file payload live
  have found := TableState.activeFile_lookup (applyCommit_preserves_invariants accepted) live
  rw [applyCommit_entries accepted] at found
  rcases reconcile_lookup_origin found with old | added
  · exact retained file payload (by simp [TableState.activeFile, old])
  · exact written file payload added

/-- A logical file cannot simultaneously be live and have a remove tombstone. -/
theorem activeFile_tombstone_disjoint (state : TableState) (file : FileKey) :
    state.activeFile file = none ∨ state.tombstone file = none := by
  unfold TableState.activeFile TableState.tombstone
  cases h : state.entries[ActionKey.file file]? with
  | none => simp
  | some action => cases action <;> simp

/-- Adding a logical file replaces its payload and clears its remove tombstone. -/
theorem add_replaces_tombstone (state : TableState) (file : FileKey) (payload : String) :
    let updated := { state with entries := putAction state.entries (.add file payload) }
    updated.activeFile file = some payload ∧ updated.tombstone file = none := by
  simp [TableState.activeFile, TableState.tombstone, putAction_lookup, Action.key]

/-- Removing a logical file suppresses its earlier Add and records a tombstone. -/
theorem remove_suppresses_add (state : TableState) (file : FileKey) (payload : String) :
    let updated := { state with entries := putAction state.entries (.remove file payload) }
    updated.activeFile file = none ∧ updated.tombstone file = some payload := by
  simp [TableState.activeFile, TableState.tombstone, putAction_lookup, Action.key]

/-- Transaction reconciliation keeps the last recorded value without a monotonicity assumption. -/
theorem transaction_latest_wins (state : TableState) (appId : String) (version : Int)
    (lastUpdated : Option Int) :
    let updated := { state with
      entries := putAction state.entries (.transaction appId version lastUpdated) }
    updated.transactionVersion appId = some version := by
  simp [TableState.transactionVersion, putAction_lookup, Action.key]

/-- Domain tombstones suppress earlier configurations in snapshot observations. -/
theorem removed_domain_is_absent (state : TableState) (name configuration : String) :
    let updated := { state with
      entries := putAction state.entries (.domain name configuration true) }
    updated.domain name = none := by
  simp [TableState.domain, putAction_lookup, Action.key]

end DeltaProtocol
