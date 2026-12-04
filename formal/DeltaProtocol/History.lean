import DeltaProtocol.Proofs

/-!
Atomic log history from PROTOCOL.md Delta Log Entries and Add File and Remove File.
History observations retain each version and its provenance, including file-action flags.
Within a version action order is immaterial. Reconciliation is a separate, lossy observation.
-/

namespace DeltaProtocol

/-- Two observations of one atomic version preserve every action and its provenance. -/
def Commit.SameEntry (source observed : Commit) : Prop :=
  source.version = observed.version ∧ source.commitInfo = observed.commitInfo ∧
    source.actions.Perm observed.actions

instance (source observed : Commit) : Decidable (source.SameEntry observed) :=
  inferInstanceAs (Decidable (_ ∧ _ ∧ _))

/-- A history observation preserves atomic boundaries and every version's complete entry. -/
inductive HistoryResult : List Commit → List Commit → Prop
  | nil : HistoryResult [] []
  | cons {source observed : Commit} {rest output : List Commit}
      (entry : source.SameEntry observed) (tail : HistoryResult rest output) :
      HistoryResult (source :: rest) (observed :: output)

/-- A faithful entry yields the same accepted state or structural error from any prior state. -/
theorem Commit.SameEntry.applyCommit {source observed : Commit}
    (same : source.SameEntry observed) (state : TableState) :
    applyCommit state source = applyCommit state observed := by
  rcases source with ⟨version, actions, info⟩
  rcases observed with ⟨observedVersion, observedActions, observedInfo⟩
  rcases same with ⟨rfl, rfl, permuted⟩
  exact applyCommit_permutation state _ permuted

/-- Induction over atomic entries transfers replay, including rejection, from every prior state.
A snapshot-equivalence certificate alone cannot supply the entry-preservation premise.
-/
theorem HistoryResult.replayFrom_eq {source observed : List Commit}
    (correct : HistoryResult source observed) (state : TableState) :
    replayFrom state source = replayFrom state observed := by
  induction correct generalizing state with
  | nil => rfl
  | cons entry tail replayTail =>
    simp only [replayFrom]
    rw [entry.applyCommit state]
    cases applyCommit state _ with
    | error error => rfl
    | ok next => exact replayTail next

/-- Faithful adjacent history observations compose without reconciling away earlier entries. -/
theorem HistoryResult.append {first second firstOutput secondOutput : List Commit}
    (earlier : HistoryResult first firstOutput) (later : HistoryResult second secondOutput) :
    HistoryResult (first ++ second) (firstOutput ++ secondOutput) := by
  induction earlier with
  | nil => exact later
  | cons entry tail composed => exact .cons entry composed

/-- Any prefix of a faithful history is faithful, including an empty projected commit. -/
theorem HistoryResult.take {source observed : List Commit}
    (correct : HistoryResult source observed) (count : Nat) :
    HistoryResult (source.take count) (observed.take count) := by
  induction correct generalizing count with
  | nil => simp only [List.take_nil]; exact .nil
  | cons entry tail keptTail =>
    cases count with
    | zero => exact .nil
    | succ count => exact .cons entry (keptTail count)

/-- Resuming after any number of observed entries preserves the remaining atomic history. -/
theorem HistoryResult.drop {source observed : List Commit}
    (correct : HistoryResult source observed) (count : Nat) :
    HistoryResult (source.drop count) (observed.drop count) := by
  induction correct generalizing count with
  | nil => simp only [List.drop_nil]; exact .nil
  | cons entry tail remainingTail =>
    cases count with
    | zero => exact .cons entry tail
    | succ count => exact remainingTail count

/-- Every observed prefix yields the same state or rejection from every prior state.
This gives history consumers a guarantee at arbitrary batch boundaries, not only at the end.
-/
theorem HistoryResult.prefix_replay {source observed : List Commit}
    (correct : HistoryResult source observed) (count : Nat) (state : TableState) :
    replayFrom state (source.take count) = replayFrom state (observed.take count) :=
  (correct.take count).replayFrom_eq state

/-- History observations preserve version identity and cardinality, including empty commits. -/
theorem HistoryResult.versions {source observed : List Commit}
    (correct : HistoryResult source observed) :
    source.map Commit.version = observed.map Commit.version := by
  induction correct with
  | nil => rfl
  | cons entry tail versions => simp only [List.map_cons, entry.1, versions]

end DeltaProtocol
