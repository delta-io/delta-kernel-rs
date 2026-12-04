import DeltaProtocol.ReadRows
import Conformance.ReadCertificate

/-! Non-vacuity and rejection examples for the declarative occurrence contract. -/

namespace DeltaProtocol.Tests

private def duplicateRows (index : Nat) : Option Int :=
  if index == 0 then none else some 7

private theorem complete_duplicate_read :
    ReadResult (fun index : Nat => index < 3) duplicateRows [none, some 7, some 7] := by
  refine ⟨[0, 1, 2], by decide, ?_, by decide⟩
  intro index
  simp only [List.mem_cons, List.not_mem_nil, or_false]
  omega

private theorem deleting_one_occurrence_keeps_the_equal_valued_other :
    ReadResult (fun index : Nat => index < 3 ∧ index ≠ 1) duplicateRows [none, some 7] := by
  refine ⟨[0, 2], by decide, ?_, by decide⟩
  intro index
  simp only [List.mem_cons, List.not_mem_nil, or_false]
  omega

private theorem losing_one_duplicate_is_incorrect :
    ¬ ReadResult (fun index : Nat => index < 3) duplicateRows [none, some 7] := by
  intro incomplete
  have multiplicities := incomplete.countP_eq complete_duplicate_read (· == some 7)
  contradiction

private theorem reordering_is_correct :
    ReadResult (fun index : Nat => index < 3) duplicateRows [some 7, none, some 7] :=
  complete_duplicate_read.reorder (by decide)

private def inventory : Std.HashSet Nat := Std.HashSet.ofList [0, 1, 2]

private theorem finite_inventory_is_certifiable :
    Conformance.checkReadCertificate inventory duplicateRows (inventory.toList.map duplicateRows)
      inventory.toList = true := Conformance.checkReadCertificate_inventory _ _

private theorem no_certificate_can_hide_a_lost_duplicate (certificate : List Nat) :
    Conformance.checkReadCertificate inventory duplicateRows [none, some 7] certificate ≠ true := by
  intro accepted
  apply losing_one_duplicate_is_incorrect
  apply Conformance.checkReadCertificate_sound (inventory := inventory) _ accepted
  intro index
  simp only [inventory, Std.HashSet.mem_ofList, List.contains_iff_mem,
    List.mem_cons, List.not_mem_nil, or_false]
  omega

end DeltaProtocol.Tests
