import DeltaProtocol.Model

/-!
Declarative full-table reads, from PROTOCOL.md Add File and Remove File, Deletion Vectors,
Reader Requirements for Deletion Vectors, and Deletion Vector Format.

Occurrences, rather than just values, distinguish equal rows at different physical positions.
The specification prescribes no traversal, batching, decoding, or output order. Physical
interpretation is an explicit assumption; executable enumeration belongs in Conformance.
-/

namespace DeltaProtocol

/-- A physical position within a snapshot's logical file, including its DV identity. -/
structure RowOccurrence where
  file : FileKey
  index : Nat
  deriving DecidableEq, Repr

/-- Interprets immutable physical files and decoded DVs independently of any reader algorithm.
Positions start at zero. Values outside `rowCount` never participate in a correct read. -/
structure PhysicalRows (Row : Type) where
  rowCount : String → Nat
  value : String → Nat → Row
  deleted : String → Nat → Bool

/-- Exactly the occurrences belonging to a full-table read: a live logical file, an in-bounds
physical position, and no invalidation by its DV. The DV creation property is irrelevant here. -/
def TableState.rowVisible {Row : Type} (state : TableState) (meaning : PhysicalRows Row)
    (occurrence : RowOccurrence) : Prop :=
  state.activeFile occurrence.file ≠ none ∧
  occurrence.index < meaning.rowCount occurrence.file.path ∧
  occurrence.file.dvId.any (fun identity => meaning.deleted identity occurrence.index) = false

instance {Row : Type} (state : TableState) (meaning : PhysicalRows Row)
    (occurrence : RowOccurrence) : Decidable (state.rowVisible meaning occurrence) :=
  inferInstanceAs (Decidable (_ ∧ _ ∧ _))

/-- The decoded value at an occurrence; visibility separately establishes its bounds. -/
def PhysicalRows.rowValue {Row : Type} (meaning : PhysicalRows Row)
    (occurrence : RowOccurrence) : Row := meaning.value occurrence.file.path occurrence.index

/-- Every visible occurrence appears exactly once, in any output order.

The witness is a bijective enumeration of the visible domain. Uniqueness applies to occurrences,
never row values, preserving duplicates and NULLs. This is the full-table contract before
predicates, projection, or aggregation.
-/
def ReadResult {Occurrence Row : Type} (visible : Occurrence → Prop)
    (value : Occurrence → Row) (output : List Row) : Prop :=
  ∃ occurrences : List Occurrence, occurrences.Nodup ∧
    (∀ occurrence, occurrence ∈ occurrences ↔ visible occurrence) ∧
    output.Perm (occurrences.map value)

private theorem lift_row_permutation {Occurrence Row : Type} (value : Occurrence → Row)
    {output : List Row} {occurrences : List Occurrence}
    (permuted : output.Perm (occurrences.map value)) :
    ∃ reordered : List Occurrence, reordered.Perm occurrences ∧ reordered.map value = output := by
  classical
  induction output generalizing occurrences with
  | nil =>
    have empty : occurrences = [] := List.eq_nil_of_length_eq_zero (by
      simpa only [List.length_map, List.length_nil] using permuted.length_eq.symm)
    subst occurrences
    exact ⟨[], .nil, rfl⟩
  | cons row rest inductionHypothesis =>
    have present := permuted.subset List.mem_cons_self
    obtain ⟨occurrence, inOccurrences, sameValue⟩ := List.mem_map.mp present
    -- Remove one matching occurrence, rather than all occurrences of this row value.
    have moveOccurrence := List.perm_cons_erase inOccurrences
    have restPermuted : rest.Perm ((occurrences.erase occurrence).map value) := by
      simpa only [List.map_cons, sameValue, List.perm_cons] using
        permuted.trans (moveOccurrence.map value)
    obtain ⟨reordered, sameOccurrences, sameRows⟩ := inductionHypothesis restPermuted
    exact ⟨occurrence :: reordered, (sameOccurrences.cons occurrence).trans moveOccurrence.symm,
      by simp only [List.map_cons, sameValue, sameRows]⟩

/-- Every correct output admits a witness in its own output order, even with repeated values.
Induction matches one occurrence at a time, so a certificate checker can use simple alignment
without imposing an output order or assuming injective row values. -/
theorem ReadResult.aligned_witness {Occurrence Row : Type} {visible : Occurrence → Prop}
    {value : Occurrence → Row} {output : List Row} (correct : ReadResult visible value output) :
    ∃ occurrences : List Occurrence, occurrences.Nodup ∧
      (∀ occurrence, occurrence ∈ occurrences ↔ visible occurrence) ∧
      occurrences.map value = output := by
  obtain ⟨occurrences, unique, complete, values⟩ := correct
  obtain ⟨reordered, sameOccurrences, sameRows⟩ := lift_row_permutation value values
  exact ⟨reordered, sameOccurrences.symm.nodup unique, fun occurrence =>
    sameOccurrences.mem_iff.trans (complete occurrence), sameRows⟩

/-- A full read of a snapshot, conditional on faithful physical interpretation. -/
abbrev TableState.CorrectRead {Row : Type} (state : TableState) (meaning : PhysicalRows Row)
    (output : List Row) : Prop := ReadResult (state.rowVisible meaning) meaning.rowValue output

private theorem occurrence_enumerations_perm {Occurrence : Type}
    {first second : List Occurrence} (firstUnique : first.Nodup) (secondUnique : second.Nodup)
    (sameMembers : ∀ occurrence, occurrence ∈ first ↔ occurrence ∈ second) : first.Perm second := by
  classical
  apply List.perm_iff_count.mpr
  intro occurrence
  simp only [firstUnique.count, secondUnique.count, sameMembers occurrence]

/-- Two correct reads of the same domain agree on the entire row multiset, even with duplicates. -/
theorem ReadResult.unique {Occurrence Row : Type} {visible : Occurrence → Prop}
    {value : Occurrence → Row} {first second : List Row}
    (firstRead : ReadResult visible value first) (secondRead : ReadResult visible value second) :
    first.Perm second := by
  obtain ⟨firstOccurrences, firstUnique, firstComplete, firstValues⟩ := firstRead
  obtain ⟨secondOccurrences, secondUnique, secondComplete, secondValues⟩ := secondRead
  have sameOccurrences := occurrence_enumerations_perm firstUnique secondUnique
    (fun occurrence => (firstComplete occurrence).trans (secondComplete occurrence).symm)
  exact firstValues.trans ((sameOccurrences.map value).trans secondValues.symm)

/-- Any predicate counts the same number of rows in two correct reads, including predicates
selecting NULL or a repeated value. This is stronger than set-membership agreement. -/
theorem ReadResult.countP_eq {Occurrence Row : Type} {visible : Occurrence → Prop}
    {value : Occurrence → Row} {first second : List Row}
    (firstRead : ReadResult visible value first) (secondRead : ReadResult visible value second)
    (predicate : Row → Bool) : first.countP predicate = second.countP predicate :=
  (firstRead.unique secondRead).countP_eq predicate

/-- Output order has no bearing on correctness. -/
theorem ReadResult.reorder {Occurrence Row : Type} {visible : Occurrence → Prop}
    {value : Occurrence → Row} {first second : List Row}
    (correct : ReadResult visible value first) (reordered : second.Perm first) :
    ReadResult visible value second := by
  obtain ⟨occurrences, unique, complete, values⟩ := correct
  exact ⟨occurrences, unique, complete, reordered.trans values⟩

/-- Equivalent snapshot representations have the same read contract. Checkpoint choice or replay
partitioning cannot change rows when visibility and physical interpretation are preserved. -/
theorem ReadResult.congr {Occurrence Row : Type} {before after : Occurrence → Prop}
    {value : Occurrence → Row} {output : List Row}
    (sameVisible : ∀ occurrence, before occurrence ↔ after occurrence)
    (correct : ReadResult before value output) : ReadResult after value output := by
  obtain ⟨occurrences, unique, complete, values⟩ := correct
  exact ⟨occurrences, unique, fun occurrence =>
    (complete occurrence).trans (sameVisible occurrence), values⟩

/-- Equality of live-file observations transfers read correctness between reconstructed snapshots.
Metadata, tombstones, provenance, and the chosen replay root do not affect this implication. -/
theorem TableState.correctRead_of_same_files {Row : Type} {before after : TableState}
    {meaning : PhysicalRows Row} {output : List Row}
    (sameFiles : ∀ file, before.activeFile file = after.activeFile file)
    (correct : before.CorrectRead meaning output) : after.CorrectRead meaning output := by
  apply ReadResult.congr _ correct
  intro occurrence
  simp only [TableState.rowVisible, sameFiles occurrence.file]

/-- Reads of disjoint occurrence domains compose. Equal values in different files or batches
are retained because disjointness concerns physical positions. -/
theorem ReadResult.union {Occurrence Row : Type} {firstDomain secondDomain : Occurrence → Prop}
    {value : Occurrence → Row} {first second : List Row}
    (firstRead : ReadResult firstDomain value first)
    (secondRead : ReadResult secondDomain value second)
    (disjoint : ∀ occurrence, firstDomain occurrence → secondDomain occurrence → False) :
    ReadResult (fun occurrence => firstDomain occurrence ∨ secondDomain occurrence)
      value (first ++ second) := by
  obtain ⟨firstOccurrences, firstUnique, firstComplete, firstValues⟩ := firstRead
  obtain ⟨secondOccurrences, secondUnique, secondComplete, secondValues⟩ := secondRead
  refine ⟨firstOccurrences ++ secondOccurrences, ?_, ?_, ?_⟩
  · apply List.nodup_append.mpr
    refine ⟨firstUnique, secondUnique, ?_⟩
    intro firstOccurrence inFirst secondOccurrence inSecond sameOccurrence
    subst secondOccurrence
    exact disjoint firstOccurrence ((firstComplete _).mp inFirst)
      ((secondComplete _).mp inSecond)
  · intro occurrence
    simp only [List.mem_append, firstComplete occurrence, secondComplete occurrence]
  · simpa only [List.map_append] using firstValues.append secondValues

/-- A declarative partition into any finite number of disjoint occurrence domains.
It does not specify how a decoder discovers, orders, or executes the parts. -/
inductive ReadPartition {Occurrence Row : Type} (value : Occurrence → Row) :
    (Occurrence → Prop) → List (List Row) → Prop where
  | empty : ReadPartition value (fun _ => False) []
  | part {firstDomain restDomain : Occurrence → Prop} {first : List Row} {rest : List (List Row)}
      (head : ReadResult firstDomain value first)
      (tail : ReadPartition value restDomain rest)
      (disjoint : ∀ occurrence, firstDomain occurrence → restDomain occurrence → False) :
      ReadPartition value (fun occurrence => firstDomain occurrence ∨ restDomain occurrence)
        (first :: rest)

/-- Induction proves correctness for arbitrary partitions, including empty parts and repeated
values. No bound on the number or size of decoder batches enters the theorem. -/
theorem ReadPartition.correct {Occurrence Row : Type} {value : Occurrence → Row}
    {visible : Occurrence → Prop} {parts : List (List Row)}
    (partition : ReadPartition value visible parts) : ReadResult visible value parts.flatten := by
  induction partition with
  | empty => exact ⟨[], by simp, by simp, .refl _⟩
  | part head tail disjoint tailCorrect => exact head.union tailCorrect disjoint

/-- A DV-invalidated occurrence cannot belong to a correct snapshot read's witness. -/
theorem TableState.deleted_not_visible {Row : Type} (state : TableState)
    (meaning : PhysicalRows Row) (occurrence : RowOccurrence) (identity : String)
    (hasDV : occurrence.file.dvId = some identity)
    (invalidated : meaning.deleted identity occurrence.index = true) :
    ¬ state.rowVisible meaning occurrence := by
  simp [TableState.rowVisible, hasDV, invalidated]

end DeltaProtocol
