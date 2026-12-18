import DeltaProtocol.Artifacts

/-!
Protocol-permitted replay partitions. Each segment is one authoritative commit or an entire
compacted interval. A checkpoint/base boundary cannot split a compaction, and a compaction cannot
cross the target. Enumeration retains all choices; consuming compactions remains optional.
-/

namespace DeltaProtocol

/-- A replay segment replaces exactly one commit or one closed compacted interval. -/
inductive ReplaySegment where
  | commit (entry : Commit)
  | compacted (range : CompactedRange)
  deriving DecidableEq, Repr

/-- The first version represented by a segment. -/
def ReplaySegment.first : ReplaySegment → Nat
  | .commit entry => entry.version
  | .compacted range => range.startVersion

/-- The exclusive version immediately following a segment. -/
def ReplaySegment.next : ReplaySegment → Nat
  | .commit entry => entry.version + 1
  | .compacted range => range.endVersion + 1

/-- Decoded actions to reconcile when consuming a whole segment. -/
def ReplaySegment.actions : ReplaySegment → List Action
  | .commit entry => entry.actions
  | .compacted range => range.actions

/-- Exact interval coverage, independent of a reader's strategy or action interpretation. -/
inductive PlanCovers : Nat → Nat → List ReplaySegment → Prop where
  | nil (cursor : Nat) : PlanCovers cursor cursor []
  | cons {cursor target : Nat} {segment : ReplaySegment} {rest : List ReplaySegment}
      (starts : segment.first = cursor) (progress : cursor < segment.next)
      (within : segment.next ≤ target) (tail : PlanCovers segment.next target rest) :
      PlanCovers cursor target (segment :: rest)

/-- Every exact plan progresses and has at most one segment per represented version. -/
theorem PlanCovers.bounds {cursor target : Nat} {plan : List ReplaySegment}
    (covers : PlanCovers cursor target plan) : cursor ≤ target ∧ plan.length ≤ target - cursor := by
  induction covers with
  | nil => simp
  | cons starts progress within tail bounds => simp only [List.length_cons]; omega

/-- Extending a replay interval at its exact endpoint preserves gap-free, nonoverlapping coverage. -/
theorem PlanCovers.append {start boundary target : Nat} {earlier later : List ReplaySegment}
    (first : PlanCovers start boundary earlier) (second : PlanCovers boundary target later) :
    PlanCovers start target (earlier ++ later) := by
  induction first with
  | nil => exact second
  | cons starts progress within tail extended =>
    exact .cons starts progress (Nat.le_trans within second.bounds.1) (extended second)

/-- Consecutive authoritative commits cover exactly their version interval.
This uses only version labels; validity and reconciliation of their actions are separate obligations. -/
theorem PlanCovers.of_commit_versions (history : List Commit) (start : Nat)
    (numbered : ∀ i (within : i < history.length), (history[i]).version = start + i) :
    PlanCovers start (start + history.length) (history.map ReplaySegment.commit) := by
  induction history generalizing start with
  | nil => exact .nil start
  | cons entry rest coveredTail =>
    have firstVersion : entry.version = start := by
      have first := numbered 0 (by simp)
      change entry.version = start + 0 at first
      exact first
    have tailVersions : ∀ i (within : i < rest.length), (rest[i]).version = (start + 1) + i := by
      intro i within
      have next := numbered (i + 1) (by simpa using Nat.succ_lt_succ within)
      simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using next
    have covered := coveredTail (start + 1) tailVersions
    apply PlanCovers.cons
    · exact firstVersion
    · simp [ReplaySegment.next, firstVersion]
    · simp [ReplaySegment.next, firstVersion]
    · simpa [ReplaySegment.next, firstVersion, Nat.add_assoc, Nat.add_comm,
        Nat.add_left_comm] using covered

/-- Finite enumeration of every whole-segment choice, bounded by the number of segments. -/
def replayPlans (available : List ReplaySegment) : Nat → Nat → Nat → List (List ReplaySegment)
  | 0, cursor, target => if cursor == target then [[]] else []
  | fuel + 1, cursor, target =>
    if cursor == target then [[]]
    else available.flatMap fun segment =>
      if segment.first == cursor && cursor < segment.next && segment.next ≤ target then
        (replayPlans available fuel segment.next target).map (segment :: ·)
      else []

/-- Enumeration never skips, overlaps, truncates, or invents a segment. -/
theorem replayPlans_sound (available : List ReplaySegment) (fuel cursor target : Nat)
    {plan : List ReplaySegment} (enumerated : plan ∈ replayPlans available fuel cursor target) :
    PlanCovers cursor target plan ∧ ∀ segment ∈ plan, segment ∈ available := by
  induction fuel generalizing cursor plan with
  | zero =>
    by_cases finished : cursor == target
    · have same : cursor = target := by simpa using finished
      have empty : plan = [] := by simpa [replayPlans, finished] using enumerated
      subst plan
      exact ⟨same ▸ .nil cursor, by simp⟩
    · simp [replayPlans, finished] at enumerated
  | succ fuel soundTail =>
    by_cases finished : cursor == target
    · have same : cursor = target := by simpa using finished
      have empty : plan = [] := by simpa [replayPlans, finished] using enumerated
      subst plan
      exact ⟨same ▸ .nil cursor, by simp⟩
    · simp only [replayPlans, finished, Bool.false_eq_true, ↓reduceIte] at enumerated
      obtain ⟨segment, present, continuation⟩ := List.mem_flatMap.mp enumerated
      by_cases eligible : (segment.first == cursor && cursor < segment.next &&
          segment.next ≤ target) = true
      · simp only [eligible, ↓reduceIte] at continuation
        obtain ⟨rest, listed, rfl⟩ := List.mem_map.mp continuation
        have facts := eligible
        simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at facts
        obtain ⟨covered, members⟩ := soundTail segment.next listed
        refine ⟨.cons facts.1.1 facts.1.2 facts.2 covered, ?_⟩
        intro chosen member
        rcases List.mem_cons.mp member with rfl | inRest
        · exact present
        · exact members chosen inRest
      · simp [eligible] at continuation

/-- Every exact plan over available segments appears whenever the fuel bounds its length. -/
theorem replayPlans_complete (available : List ReplaySegment) (fuel : Nat)
    {cursor target : Nat} {plan : List ReplaySegment}
    (covers : PlanCovers cursor target plan)
    (members : ∀ segment ∈ plan, segment ∈ available) (enough : plan.length ≤ fuel) :
    plan ∈ replayPlans available fuel cursor target := by
  induction fuel generalizing cursor plan with
  | zero =>
    have empty : plan = [] := List.eq_nil_of_length_eq_zero (by omega)
    subst plan
    cases covers
    simp [replayPlans]
  | succ fuel completeTail =>
    cases covers with
    | nil => simp [replayPlans]
    | @cons cursor target segment rest starts progress within tail =>
      have unfinished : cursor ≠ target := by omega
      simp only [replayPlans, beq_iff_eq, unfinished, ↓reduceIte]
      apply List.mem_flatMap.mpr
      refine ⟨segment, members segment (by simp), ?_⟩
      have eligible : (segment.first == cursor && cursor < segment.next &&
          segment.next ≤ target) = true := by simp [starts, progress, within]
      simp only [eligible, ↓reduceIte]
      apply List.mem_map.mpr
      refine ⟨rest, ?_, rfl⟩
      apply completeTail tail
      · intro chosen present
        exact members chosen (by simp [present])
      · simp only [List.length_cons] at enough
        omega

/-- Using one unit of fuel per requested version enumerates all exact available partitions. -/
theorem replayPlans_iff (available : List ReplaySegment) (cursor target : Nat)
    (plan : List ReplaySegment) :
    plan ∈ replayPlans available (target - cursor) cursor target ↔
      PlanCovers cursor target plan ∧ ∀ segment ∈ plan, segment ∈ available := by
  constructor
  · exact replayPlans_sound available _ _ _
  · rintro ⟨covers, members⟩
    exact replayPlans_complete available _ covers members covers.bounds.2

/-- Content refinement connects a chosen partition to the authoritative commits it represents. -/
inductive PlanWitness : List Commit → List ReplaySegment → Prop where
  | nil : PlanWitness [] []
  | commit (entry : Commit) {history : List Commit} {rest : List ReplaySegment}
      (tail : PlanWitness history rest) : PlanWitness (entry :: history) (.commit entry :: rest)
  | compacted (range : CompactedRange) (covered : List Commit)
      {history : List Commit} {rest : List ReplaySegment}
      (valid : range.validForHistory covered = true) (tail : PlanWitness history rest) :
      PlanWitness (covered ++ history) (.compacted range :: rest)

/-- Every refined plan supplies the existing reusable reconstruction witness. -/
theorem PlanWitness.replayWitness {history : List Commit} {plan : List ReplaySegment}
    (witness : PlanWitness history plan) : ReplayWitness history (plan.map ReplaySegment.actions) := by
  induction witness with
  | nil => exact .nil
  | commit entry tail refinedTail => exact .commit entry refinedTail
  | compacted range covered valid tail refinedTail => exact .compacted range covered valid refinedTail

/-- Induction over segment boundaries preserves reconciliation from every possible prior map. -/
theorem PlanWitness.preserves_reconcile {history : List Commit} {plan : List ReplaySegment}
    (witness : PlanWitness history plan) (earlier : ActionMap) :
    reconcile earlier (plan.flatMap ReplaySegment.actions) =
      reconcile earlier (history.flatMap Commit.actions) := by
  simpa [List.flatMap_def] using witness.replayWitness.preserves_reconcile earlier

/-- Checks a selected plan's exact content against its independently authoritative source history. -/
def checkPlan : List Commit → List ReplaySegment → Bool
  | history, [] => history.isEmpty
  | [], .commit _ :: _ => false
  | entry :: history, .commit chosen :: rest => entry == chosen && checkPlan history rest
  | history, .compacted range :: rest =>
    let count := range.endVersion + 1 - range.startVersion
    range.validForHistory (history.take count) && checkPlan (history.drop count) rest

/-- A checked plan supplies a semantic content witness; interval labels alone are insufficient. -/
theorem checkPlan_sound (history : List Commit) (plan : List ReplaySegment)
    (checked : checkPlan history plan = true) : PlanWitness history plan := by
  induction plan generalizing history with
  | nil =>
    have empty : history = [] := by simpa [checkPlan] using checked
    subst history
    exact .nil
  | cons segment rest checkedRest =>
    cases segment with
    | commit chosen =>
      cases history with
      | nil => simp [checkPlan] at checked
      | cons entry history =>
        have facts := checked
        simp only [checkPlan, Bool.and_eq_true, beq_iff_eq] at facts
        rcases facts with ⟨rfl, tailChecked⟩
        exact .commit entry (checkedRest _ tailChecked)
    | compacted range =>
      have facts : range.validForHistory
          (history.take (range.endVersion + 1 - range.startVersion)) = true ∧
          checkPlan (history.drop (range.endVersion + 1 - range.startVersion)) rest = true := by
        simpa only [checkPlan, Bool.and_eq_true] using checked
      have tail := checkedRest _ facts.2
      have represented := PlanWitness.compacted range _ facts.1 tail
      simpa only [List.take_append_drop] using represented

/-- Semantic content witnesses are accepted by the finite checker. -/
theorem checkPlan_complete {history : List Commit} {plan : List ReplaySegment}
    (witness : PlanWitness history plan) : checkPlan history plan = true := by
  induction witness with
  | nil => rfl
  | commit entry tail checkedTail => simp [checkPlan, checkedTail]
  | compacted range covered valid tail checkedTail =>
    have versions := (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp valid).1).2
    have versionList : covered.map Commit.version =
        List.range' range.startVersion (range.endVersion + 1 - range.startVersion) := by
      simpa using versions
    have lengthMatches := congrArg List.length versionList
    simp only [List.length_map, List.length_range'] at lengthMatches
    simp [checkPlan, ← lengthMatches, valid, checkedTail]

/-- A candidate reconstruction records the whole segments it actually consumes. -/
structure PlannedPath where
  source : ReplaySource
  segments : List ReplaySegment
  state : TableState

/-- Enumerates optional commit/compaction paths from every eligible logical root.

Compactions are consumed whole and cannot cross the root or target. A nonempty path obtains target
provenance from the retained target JSON; compactions cannot manufacture it. Content refinement is
checked separately against authoritative history. The result does not mandate consumption of an
optional artifact, nor does it make missing required raw history valid producer storage.
-/
def loadPlanPaths (inventory : LoadInventory) (ranges : List CompactedRange) (target : Nat)
    (requireRetainedAnchor : Bool := true) : List PlannedPath :=
  let available := inventory.commits.map ReplaySegment.commit ++ ranges.map ReplaySegment.compacted
  (inventory.replayRoots requireRetainedAnchor).flatMap fun root =>
    if root.state.nextVersion > target + 1 then []
    else
      let plans := replayPlans available (target + 1 - root.state.nextVersion)
        root.state.nextVersion (target + 1)
      plans.filterMap fun plan =>
        let provenance := if plan.isEmpty then some root.state.commitInfo
          else (inventory.commits.find? fun entry => entry.version == target).map Commit.commitInfo
        provenance.bind fun info =>
          let state : TableState := {
            nextVersion := target + 1
            entries := reconcile root.state.entries (plan.flatMap ReplaySegment.actions)
            commitInfo := info }
          if decide state.WellFormed then some ⟨root.source, plan, state⟩ else none

end DeltaProtocol
