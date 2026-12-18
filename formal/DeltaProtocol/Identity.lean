import DeltaProtocol.WriteRequirements

/-!
Identity generation from PROTOCOL.md Identity Columns. Sequence indices and long values are
semantic inputs, independent of SQL/column decoding. A batch is unordered: every proposal is
checked against the committed threshold, and its final watermark is the directional extremum.
-/

namespace DeltaProtocol

/-- Immutable identity-column properties from column metadata. -/
structure IdentityConfig where
  start : Int
  step : Int
  allowExplicitInsert : Bool
  deriving DecidableEq, Repr

/-- The column's current generation threshold, including the initially absent threshold. -/
structure IdentityMetadata where
  config : IdentityConfig
  highWaterMark : Option Int := none
  deriving DecidableEq, Repr

/-- A proposed generated long and its nonnegative arithmetic-sequence index. -/
structure IdentityCandidate where
  index : Nat
  value : Int
  deriving DecidableEq, Repr

/-- Arithmetic is checked against the signed 64-bit range before narrowing. -/
def fitsLong (value : Int) : Bool :=
  -(2 ^ 63 : Int) ≤ value && value < (2 ^ 63 : Int)

/-- Progress is increasing for positive steps and decreasing for negative steps. -/
def IdentityConfig.precedes (config : IdentityConfig) (first second : Int) : Prop :=
  if 0 < config.step then first < second else second < first

instance (config : IdentityConfig) (first second : Int) :
    Decidable (config.precedes first second) := by
  unfold IdentityConfig.precedes
  infer_instance

/-- Directional non-strict order, used to express the final watermark bound. -/
def IdentityConfig.atOrBefore (config : IdentityConfig) (first second : Int) : Prop :=
  first = second ∨ config.precedes first second

/-- Strict progress is transitive in either direction. -/
theorem IdentityConfig.precedes_trans (config : IdentityConfig) {first middle last : Int}
    (earlier : config.precedes first middle) (later : config.precedes middle last) :
    config.precedes first last := by
  unfold IdentityConfig.precedes at *
  split at earlier <;> simp_all only [ite_true, ite_false] <;> omega

/-- No generated value can strictly precede itself. -/
theorem IdentityConfig.precedes_irrefl (config : IdentityConfig) (value : Int) :
    ¬config.precedes value value := by
  unfold IdentityConfig.precedes
  split <;> omega

/-- Directional watermark bounds compose. -/
theorem IdentityConfig.atOrBefore_trans (config : IdentityConfig) {first middle last : Int}
    (earlier : config.atOrBefore first middle) (later : config.atOrBefore middle last) :
    config.atOrBefore first last := by
  rcases earlier with rfl | earlier
  · exact later
  rcases later with rfl | later
  · exact Or.inr earlier
  · exact Or.inr (config.precedes_trans earlier later)

/-- A candidate is a long on the declared sequence, strictly beyond a present old threshold. -/
def IdentityCandidate.valid (candidate : IdentityCandidate) (config : IdentityConfig)
    (threshold : Option Int) : Bool :=
  config.step != 0 && fitsLong config.start && fitsLong config.step && fitsLong candidate.value &&
  candidate.value == config.start + (candidate.index : Int) * config.step &&
  threshold.all (fun previous => decide (config.precedes previous candidate.value))

/-- Incorporates one generated value into the largest/smallest watermark for the step direction. -/
def extendWatermark (config : IdentityConfig) (value : Int) : Option Int → Int
  | none => value
  | some previous => if config.precedes previous value then value else previous

/-- Both the new value and an existing watermark are bounded by the combined watermark. -/
theorem extendWatermark_bounds (config : IdentityConfig) (value : Int) (threshold : Option Int) :
    config.atOrBefore value (extendWatermark config value threshold) ∧
      ∀ previous, threshold = some previous →
        config.atOrBefore previous (extendWatermark config value threshold) := by
  cases threshold with
  | none => simp [extendWatermark, IdentityConfig.atOrBefore]
  | some previous =>
    by_cases progress : config.precedes previous value
    · simp [extendWatermark, progress, IdentityConfig.atOrBefore]
    · have reversed : config.atOrBefore value previous := by
        unfold IdentityConfig.atOrBefore IdentityConfig.precedes at *
        split at progress <;> simp_all only [ite_true, ite_false] <;> omega
      simp only [extendWatermark, progress, ↓reduceIte]
      exact ⟨reversed, by intro old same; cases same; exact Or.inl rfl⟩

/-- Checks an unordered batch; rejected proposals publish neither values nor watermark. -/
def generateIdentityBatch (config : IdentityConfig) :
    Option Int → List IdentityCandidate → Except Unit (Option Int)
  | threshold, [] => .ok threshold
  | threshold, candidate :: rest =>
    if candidate.valid config threshold && !(rest.any fun other => other.value == candidate.value)
    then match generateIdentityBatch config threshold rest with
      | .ok watermark => .ok (some (extendWatermark config candidate.value watermark))
      | .error reason => .error reason
    else .error ()

/-- An accepted nonempty batch has a valid head, no duplicate head value, and an accepted tail. -/
private theorem accepted_cons {config : IdentityConfig} {threshold final : Option Int}
    {candidate : IdentityCandidate} {rest : List IdentityCandidate}
    (accepted : generateIdentityBatch config threshold (candidate :: rest) = .ok final) :
    candidate.valid config threshold = true ∧
      (∀ other ∈ rest, other.value ≠ candidate.value) ∧
      ∃ watermark, generateIdentityBatch config threshold rest = .ok watermark ∧
        final = some (extendWatermark config candidate.value watermark) := by
  cases tail : generateIdentityBatch config threshold rest with
  | error reason => simp [generateIdentityBatch, tail] at accepted
  | ok watermark =>
    by_cases checked : (candidate.valid config threshold &&
        !(rest.any fun other => other.value == candidate.value)) = true
    · have facts := Bool.and_eq_true_iff.mp checked
      refine ⟨facts.1, ?_, watermark, rfl, ?_⟩
      · simpa using facts.2
      · simpa [generateIdentityBatch, tail, checked] using accepted.symm
    · simp [generateIdentityBatch, checked] at accepted

/-- Every generated value exceeds the committed threshold, regardless of batch order. -/
theorem generated_values_beyond {config : IdentityConfig} (candidates : List IdentityCandidate)
    {threshold final : Option Int}
    (accepted : generateIdentityBatch config threshold candidates = .ok final)
    {previous : Int} (present : threshold = some previous) :
    ∀ candidate ∈ candidates, config.precedes previous candidate.value := by
  induction candidates generalizing final with
  | nil => simp
  | cons candidate rest later =>
    obtain ⟨valid, _, watermark, tailAccepted, _⟩ := accepted_cons accepted
    intro chosen member
    rcases List.mem_cons.mp member with rfl | inRest
    · simpa [IdentityCandidate.valid, present] using (Bool.and_eq_true_iff.mp valid).2
    · exact later tailAccepted chosen inRest

/-- Accepted generation never repeats a value, for positive or negative steps. -/
theorem generated_values_unique {config : IdentityConfig} (candidates : List IdentityCandidate)
    {threshold final : Option Int}
    (accepted : generateIdentityBatch config threshold candidates = .ok final) :
    (candidates.map IdentityCandidate.value).Nodup := by
  induction candidates generalizing final with
  | nil => simp
  | cons candidate rest uniqueRest =>
    obtain ⟨_, fresh, watermark, tailAccepted, _⟩ := accepted_cons accepted
    apply List.nodup_cons.mpr
    constructor
    · intro repeated
      obtain ⟨duplicate, member, sameValue⟩ := List.mem_map.mp repeated
      exact fresh duplicate member sameValue
    · exact uniqueRest tailAccepted

/-- Old values cannot recur when the committed watermark bounds the previously generated values. -/
theorem generated_values_fresh {config : IdentityConfig} (candidates : List IdentityCandidate)
    {threshold final : Option Int} (previous : List Int)
    (accepted : generateIdentityBatch config threshold candidates = .ok final)
    (bounded : ∀ old ∈ previous, ∃ mark, threshold = some mark ∧
      config.atOrBefore old mark) :
    ∀ candidate ∈ candidates, candidate.value ∉ previous := by
  intro candidate member wasPresent
  obtain ⟨mark, present, atOrBefore⟩ := bounded candidate.value wasPresent
  have progress := generated_values_beyond candidates accepted present candidate member
  rcases atOrBefore with atMark | earlier
  · rw [atMark] at progress
    exact config.precedes_irrefl _ progress
  · exact config.precedes_irrefl _ (config.precedes_trans earlier progress)

/-- Successful generation keeps every proposed value within the Delta long range and sequence. -/
theorem generated_values_well_formed {config : IdentityConfig}
    (candidates : List IdentityCandidate) {threshold final : Option Int}
    (accepted : generateIdentityBatch config threshold candidates = .ok final) :
    ∀ candidate ∈ candidates, fitsLong candidate.value = true ∧
      candidate.value = config.start + (candidate.index : Int) * config.step := by
  induction candidates generalizing final with
  | nil => simp
  | cons candidate rest validRest =>
    obtain ⟨valid, _, watermark, tailAccepted, _⟩ := accepted_cons accepted
    intro chosen member
    rcases List.mem_cons.mp member with rfl | inRest
    · have facts := valid
      simp only [IdentityCandidate.valid, Bool.and_eq_true, bne_iff_ne, beq_iff_eq] at facts
      exact ⟨facts.1.1.2, facts.1.2⟩
    · exact validRest tailAccepted chosen inRest

/-- The final committed watermark bounds every value in an accepted batch.

Induction combines the tail's bound with the directional maximum/minimum, so the statement holds
for arbitrary batch lengths and permutations, rather than just a fixed collection of examples.
-/
theorem generated_values_bounded {config : IdentityConfig}
    (candidates : List IdentityCandidate) {threshold final : Option Int}
    (accepted : generateIdentityBatch config threshold candidates = .ok final) :
    ∀ candidate ∈ candidates, ∃ mark, final = some mark ∧
      config.atOrBefore candidate.value mark := by
  induction candidates generalizing final with
  | nil => simp
  | cons candidate rest boundedRest =>
    obtain ⟨_, _, watermark, tailAccepted, finalMark⟩ := accepted_cons accepted
    have bounds := extendWatermark_bounds config candidate.value watermark
    intro chosen member
    refine ⟨_, finalMark, ?_⟩
    rcases List.mem_cons.mp member with rfl | inRest
    · exact bounds.1
    · obtain ⟨tailMark, present, bounded⟩ := boundedRest tailAccepted chosen inRest
      exact config.atOrBefore_trans bounded (bounds.2 tailMark present)

/-- An accepted batch never moves a present committed watermark backwards. -/
theorem generated_threshold_bounded {config : IdentityConfig}
    (candidates : List IdentityCandidate) {threshold final : Option Int}
    (accepted : generateIdentityBatch config threshold candidates = .ok final)
    {previous : Int} (present : threshold = some previous) :
    ∃ mark, final = some mark ∧ config.atOrBefore previous mark := by
  induction candidates generalizing final with
  | nil =>
    have same : threshold = final := Except.ok.inj accepted
    exact ⟨previous, same.symm.trans present, Or.inl rfl⟩
  | cons candidate rest boundedRest =>
    obtain ⟨_, _, watermark, tailAccepted, finalMark⟩ := accepted_cons accepted
    obtain ⟨tailMark, tailPresent, bounded⟩ := boundedRest tailAccepted
    exact ⟨_, finalMark, config.atOrBefore_trans bounded
      ((extendWatermark_bounds config candidate.value watermark).2 tailMark tailPresent)⟩

/-- A final watermark is the old watermark or a generated value, never an invented upper bound. -/
theorem generated_watermark_origin {config : IdentityConfig}
    (candidates : List IdentityCandidate) {threshold final : Option Int}
    (accepted : generateIdentityBatch config threshold candidates = .ok final) :
    final = threshold ∨ ∃ candidate ∈ candidates, final = some candidate.value := by
  induction candidates generalizing final with
  | nil => exact Or.inl (Except.ok.inj accepted).symm
  | cons candidate rest originRest =>
    obtain ⟨_, _, watermark, tailAccepted, finalMark⟩ := accepted_cons accepted
    by_cases chosen : some (extendWatermark config candidate.value watermark) = some candidate.value
    · exact Or.inr ⟨candidate, by simp, finalMark.trans chosen⟩
    · have tailChosen : some (extendWatermark config candidate.value watermark) = watermark := by
        cases watermark with
        | none => simp [extendWatermark] at chosen
        | some old =>
          by_cases progress : config.precedes old candidate.value
          · simp [extendWatermark, progress] at chosen
          · simp [extendWatermark, progress]
      have same := finalMark.trans tailChosen
      rcases originRest tailAccepted with old | ⟨source, member, generated⟩
      · exact Or.inl (same.trans old)
      · exact Or.inr ⟨source, by simp [member], same.trans generated⟩

end DeltaProtocol
