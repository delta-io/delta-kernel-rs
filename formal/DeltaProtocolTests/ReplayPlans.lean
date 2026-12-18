import DeltaProtocol.ReplayPlans

/-! Regression examples for complete, whole-segment replay partitions. -/

namespace DeltaProtocol.Tests.ReplayPlans

private def first : Commit := { version := 1, actions := [] }
private def second : Commit := { version := 2, actions := [] }
private def complete : CompactedRange := ⟨1, 2, []⟩
private def crossesRoot : CompactedRange := ⟨0, 2, []⟩
private def crossesTarget : CompactedRange := ⟨1, 3, []⟩

private def available : List ReplaySegment :=
  [.commit first, .commit second, .compacted complete,
   .compacted crossesRoot, .compacted crossesTarget]

/-- Both complete representations appear; overlapping the root or target is never allowed. -/
private theorem exactly_the_whole_interval_choices :
    replayPlans available 2 1 3 =
      [[.commit first, .commit second], [.compacted complete]] := by decide

/-- A content witness plus the universal partition law certifies the chosen replacement. -/
private theorem checked_compaction_preserves_every_prior_map (earlier : ActionMap) :
    reconcile earlier complete.actions =
      reconcile earlier ([first, second].flatMap Commit.actions) :=
  (checkPlan_sound [first, second] [.compacted complete] (by decide)).preserves_reconcile earlier

/-- Shorter targets cannot consume a prefix of an available compaction. -/
private theorem no_partial_consumption :
    replayPlans [.compacted complete] 1 1 2 = [] := by decide

end DeltaProtocol.Tests.ReplayPlans
