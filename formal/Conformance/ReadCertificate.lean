import DeltaProtocol.ReadRows
import Std.Data.HashSet.Lemmas

/-! Executable certificates for observed outputs. No output generator is trusted by these proofs. -/

namespace DeltaProtocol.Conformance

/-- Distinct selections from a finite inventory cover it when their lengths agree.
Induction removes one selected occurrence from the inventory at each step. -/
theorem distinct_cover {Occurrence : Type} [DecidableEq Occurrence]
    {selected inventory : List Occurrence} (unique : selected.Nodup)
    (included : selected ⊆ inventory) (sameLength : selected.length = inventory.length) :
    selected.Perm inventory := by
  induction selected generalizing inventory with
  | nil =>
    have empty : inventory = [] := List.eq_nil_of_length_eq_zero sameLength.symm
    subst inventory
    exact .nil
  | cons occurrence rest inductionHypothesis =>
    have selectedOnce := List.nodup_cons.mp unique
    have present : occurrence ∈ inventory := included (by simp)
    apply List.cons_perm_iff_perm_erase.mpr
    refine ⟨present, inductionHypothesis selectedOnce.2 ?_ ?_⟩
    · intro other inRest
      have different : other ≠ occurrence := by
        intro same
        subst other
        exact selectedOnce.1 inRest
      exact (List.mem_erase_of_ne different).mpr (included (by simp [inRest]))
    · simp only [List.length_erase_of_mem present, ← sameLength, List.length_cons,
        Nat.add_one_sub_one]

private theorem hash_inventory_unique {Occurrence : Type} [DecidableEq Occurrence]
    [Hashable Occurrence] (inventory : Std.HashSet Occurrence) : inventory.toList.Nodup := by
  simpa using inventory.distinct_toList

private theorem selected_unique {Occurrence : Type} [DecidableEq Occurrence]
    [Hashable Occurrence] {selected : List Occurrence}
    (sameSize : (Std.HashSet.ofList selected).size = selected.length) : selected.Nodup := by
  let indexed := Std.HashSet.ofList selected
  have distinct := hash_inventory_unique indexed
  have included : indexed.toList ⊆ selected := by
    intro occurrence present
    simpa [indexed] using present
  have sameLength : indexed.toList.length = selected.length := by
    simpa only [Std.HashSet.length_toList] using sameSize
  exact (distinct_cover distinct included sameLength).nodup distinct

/-- Checks uniqueness, domain membership, cardinality, and observed-value alignment.
The certificate may come from any untrusted generator. Hashing only accelerates finite checks. -/
def checkReadCertificate {Occurrence Row : Type} [DecidableEq Occurrence] [Hashable Occurrence]
    [DecidableEq Row] (inventory : Std.HashSet Occurrence) (value : Occurrence → Row)
    (output : List Row) (certificate : List Occurrence) : Bool :=
  (Std.HashSet.ofList certificate).size == certificate.length &&
  certificate.all inventory.contains && certificate.length == inventory.size &&
  output == certificate.map value

/-- Acceptance proves the independent core contract, including completeness and duplicate counts.

The inventory must enumerate exactly the semantic visible domain. This premise is proved for the
physical adapter separately; the checker does not assume correctness of the observed output.
-/
theorem checkReadCertificate_sound {Occurrence Row : Type} [DecidableEq Occurrence]
    [Hashable Occurrence] [DecidableEq Row] {inventory : Std.HashSet Occurrence}
    {visible : Occurrence → Prop} {value : Occurrence → Row} {output : List Row}
    {certificate : List Occurrence}
    (enumerates : ∀ occurrence, occurrence ∈ inventory ↔ visible occurrence)
    (accepted : checkReadCertificate inventory value output certificate = true) :
    ReadResult visible value output := by
  simp only [checkReadCertificate, Bool.and_eq_true, beq_iff_eq] at accepted
  obtain ⟨⟨⟨sameSize, members⟩, sameLength⟩, values⟩ := accepted
  have unique := selected_unique sameSize
  have included : certificate ⊆ inventory.toList := by
    intro occurrence present
    simpa using List.all_eq_true.mp members occurrence present
  have cover := distinct_cover unique included
    (sameLength.trans inventory.length_toList.symm)
  refine ⟨certificate, unique, ?_, ?_⟩
  · intro occurrence
    exact cover.mem_iff.trans (inventory.mem_toList.trans (enumerates occurrence))
  · rw [values]

/-- The checker accepts a complete enumeration with correctly aligned values. This supplies a
non-vacuous certificate for every finite visible domain, independently of any Delta fixture. -/
theorem checkReadCertificate_inventory {Occurrence Row : Type} [DecidableEq Occurrence]
    [Hashable Occurrence] [DecidableEq Row] (inventory : Std.HashSet Occurrence)
    (value : Occurrence → Row) :
    checkReadCertificate inventory value (inventory.toList.map value) inventory.toList = true := by
  have distinct := inventory.distinct_toList
  simp only [checkReadCertificate, Std.HashSet.size_ofList distinct,
    Std.HashSet.length_toList, beq_self_eq_true, Bool.true_and, Bool.and_true]
  apply List.all_eq_true.mpr
  intro occurrence present
  simpa using present

/-- Every semantically correct output has an accepted certificate. Combined with soundness,
this rules out hidden ordering or distinct-value restrictions in certificate acceptance. -/
theorem checkReadCertificate_complete {Occurrence Row : Type} [DecidableEq Occurrence]
    [Hashable Occurrence] [DecidableEq Row] {inventory : Std.HashSet Occurrence}
    {visible : Occurrence → Prop} {value : Occurrence → Row} {output : List Row}
    (enumerates : ∀ occurrence, occurrence ∈ inventory ↔ visible occurrence)
    (correct : ReadResult visible value output) :
    ∃ certificate, checkReadCertificate inventory value output certificate = true := by
  obtain ⟨certificate, unique, complete, values⟩ := correct.aligned_witness
  have canonical : ReadResult visible (fun occurrence => occurrence) inventory.toList :=
    ⟨inventory.toList, hash_inventory_unique inventory,
      fun occurrence => inventory.mem_toList.trans (enumerates occurrence), by simp⟩
  have selected : ReadResult visible (fun occurrence => occurrence) certificate :=
    ⟨certificate, unique, complete, by simp⟩
  have sameLength : certificate.length = inventory.size :=
    (selected.unique canonical).length_eq.trans inventory.length_toList
  have distinct : certificate.Pairwise (fun first second => (first == second) = false) := by
    simpa using unique
  refine ⟨certificate, ?_⟩
  simp only [checkReadCertificate, Std.HashSet.size_ofList distinct, sameLength,
    beq_self_eq_true, Bool.true_and, values, Bool.and_true]
  apply List.all_eq_true.mpr
  intro occurrence present
  simpa using ((enumerates occurrence).mpr ((complete occurrence).mp present))

/-- Certificate existence is equivalent to the independent semantic read contract. -/
theorem checkReadCertificate_iff {Occurrence Row : Type} [DecidableEq Occurrence]
    [Hashable Occurrence] [DecidableEq Row] {inventory : Std.HashSet Occurrence}
    {visible : Occurrence → Prop} {value : Occurrence → Row} {output : List Row}
    (enumerates : ∀ occurrence, occurrence ∈ inventory ↔ visible occurrence) :
    (∃ certificate, checkReadCertificate inventory value output certificate = true) ↔
      ReadResult visible value output := by
  constructor
  · rintro ⟨certificate, accepted⟩
    exact checkReadCertificate_sound enumerates accepted
  · exact checkReadCertificate_complete enumerates

end DeltaProtocol.Conformance
