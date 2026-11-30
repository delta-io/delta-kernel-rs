import DeltaProtocol.History

namespace DeltaProtocol.Conformance

/-- Checks a decoded atomic history, retaining all payload fields and commit provenance. -/
def checkHistory : List Commit → List Commit → Bool
  | [], [] => true
  | source :: rest, observed :: output =>
      decide (source.SameEntry observed) && checkHistory rest output
  | _, _ => false

/-- The finite checker accepts exactly the independent atomic-history relation. -/
theorem checkHistory_iff (source observed : List Commit) :
    checkHistory source observed = true ↔ HistoryResult source observed := by
  induction source generalizing observed with
  | nil =>
    cases observed with
    | nil => exact ⟨fun _ => .nil, fun _ => rfl⟩
    | cons observed output =>
      constructor
      · intro impossible; cases impossible
      · intro correct; cases correct
  | cons source rest complete =>
    cases observed with
    | nil =>
      constructor
      · intro impossible; cases impossible
      · intro correct; cases correct
    | cons observed output =>
      simp only [checkHistory, Bool.and_eq_true, decide_eq_true_eq, complete]
      constructor
      · rintro ⟨entry, tail⟩; exact .cons entry tail
      · intro correct; cases correct with | cons entry tail => exact ⟨entry, tail⟩

/-- Checking an observed history certifies replay from any prior state by induction. -/
theorem checked_history_replay {source observed : List Commit}
    (accepted : checkHistory source observed = true) (state : TableState) :
    replayFrom state source = replayFrom state observed :=
  ((checkHistory_iff source observed).mp accepted).replayFrom_eq state

end DeltaProtocol.Conformance
