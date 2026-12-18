import DomainGenerated
import DeltaProtocol.Reconstruction

/-! Protocol refinement for the unchanged production domain-metadata merge. -/

set_option backward.isDefEq.respectTransparency false

namespace DomainProof

open Aeneas Aeneas.Std DomainKernel
open DeltaProtocol

abbrev Domain := actions.DomainMetadata
abbrev Domains := std.collections.hash.map.HashMap String Domain
  std.hash.random.RandomState alloc.alloc.Global
abbrev Entry := String × Domain

/-- Observe the logical contents of a Rust map, without repairing them. -/
def observe (base : Domains) (query : String) : Option String :=
  (base.lookup query).map actions.DomainMetadata.configuration

/-- Decode a domain action; its externally supplied map key must match the action's domain. -/
def action (entry : Entry) : Action :=
  .domain entry.2.domain entry.2.configuration entry.2.removed

/-- Transport consistency, independent of reconciliation or any expected output. -/
def WellKeyed (entries : List Entry) : Prop := ∀ entry ∈ entries, entry.1 = entry.2.domain

/-- The Rust result agrees pointwise with the independent protocol snapshot observation. -/
def Represents (base : Domains) (state : TableState) : Prop :=
  ∀ query, observe base query = state.domain query

private theorem erase_eq (base : List (String × Domain)) (key : String) :
    MapModel.erase (fun existing => .ok (existing == key)) base =
      .ok (base.lookup key, base.filter fun entry => entry.1 != key) := by
  induction base with
  | nil => rfl
  | cons entry rest erased =>
    rcases entry with ⟨query, value⟩
    by_cases same : query = key
    · subst query
      simp [MapModel.erase, erased]
    · have different : (key == query) = false := beq_eq_false_iff_ne.mpr (Ne.symm same)
      simp [MapModel.erase, erased, List.lookup_cons, same, different]

private theorem lookup_cons_if (base : List (String × Domain)) (key query : String)
    (value : Domain) :
    ((key, value) :: base).lookup query =
      if query = key then some value else base.lookup query := by
  simp only [List.lookup_cons]
  split <;> simp_all

private theorem lookup_filter (base : List (String × Domain)) (key query : String) :
    (base.filter fun entry => entry.1 != key).lookup query =
      if query = key then none else base.lookup query := by
  induction base with
  | nil => simp
  | cons entry rest remaining =>
    rcases entry with ⟨entryKey, value⟩
    by_cases removed : entryKey = key <;> by_cases queried : query = entryKey <;>
      by_cases target : query = key <;>
      simp_all only [List.filter_cons, bne_iff_ne, ne_eq, not_true_eq_false,
        not_false_eq_true, ite_true, ite_false, lookup_cons_if]

/-- Abstract HashMap removal has the documented logical effect for String keys. -/
@[step]
theorem remove_spec (base : Domains) (key : String) :
    std.collections.hash.map.HashMap.remove
      alloc.string.String.Insts.CoreCmpEq alloc.string.String.Insts.CoreHashHash
      std.hash.random.RandomState.Insts.CoreHashBuildHasherDefaultHasher
      (core.borrow.Borrow.Blanket String) alloc.string.String.Insts.CoreHashHash
      alloc.string.String.Insts.CoreCmpEq base key ⦃ _old result =>
        ∀ query, observe result query = if query = key then none else observe base query ⦄ := by
  simp only [std.collections.hash.map.HashMap.remove,
    core.borrow.Borrow.Blanket.borrow, bind_ok,
    alloc.string.String.Insts.CoreCmpPartialEqString.eq]
  rw [erase_eq, WP.spec_ok]
  simp only [WP.uncurry'_pair]
  intro query
  simp only [observe, lookup_filter]
  split <;> rfl

/-- Abstract HashMap insertion changes exactly the named domain. -/
@[step]
theorem insert_spec (base : Domains) (key : String) (value : Domain) :
    std.collections.hash.map.HashMap.insert
      alloc.string.String.Insts.CoreCmpEq alloc.string.String.Insts.CoreHashHash
      std.hash.random.RandomState.Insts.CoreHashBuildHasherDefaultHasher base key value
      ⦃ _old result =>
        ∀ query, observe result query =
          if query = key then some value.configuration else observe base query ⦄ := by
  simp only [std.collections.hash.map.HashMap.insert,
    alloc.string.String.Insts.CoreCmpPartialEqString.eq]
  rw [erase_eq]
  simp only [bind_ok]
  simp only [WP.spec_ok, uncurry, WP.uncurry'_pair]
  intro query
  by_cases same : query = key <;> simp [observe, lookup_cons_if, lookup_filter, same]

/-- The extracted accessor reads the actual tombstone flag. -/
@[step]
theorem removed_spec (value : Domain) :
    value.is_removed ⦃ result => result = value.removed ⦄ := by
  simp [actions.DomainMetadata.is_removed]

/-- One protocol action changes its own domain observation and preserves all others. -/
private theorem protocol_step (state : TableState) (entry : Entry)
    (keyed : entry.1 = entry.2.domain)
    (query : String) :
    ({state with entries := putAction state.entries (action entry)} : TableState).domain query =
      if query = entry.1 then
        (if entry.2.removed then none else some entry.2.configuration)
      else state.domain query := by
  unfold TableState.domain
  rw [putAction_lookup]
  cases entry with
  | mk key value =>
    cases value with
    | mk domain configuration removed =>
      simp only at keyed
      subst key
      by_cases same : query = domain <;> cases removed <;>
        simp [action, Action.key, same, Ne.symm, eq_comm]

set_option linter.unusedTactic false in
set_option linter.unreachableTactic false in
/-- The complete extracted production merge preserves the protocol's reconciled domain view.
The inputs may contain arbitrary finite updates and tombstones, including repeated domains.
The starting relation describes only input contents; it assumes nothing about the output. -/
theorem merge_refines_protocol (base : Domains) (entries : alloc.vec.Vec Entry)
    (state : TableState) (keyed : WellKeyed entries.val) (initial : Represents base state) :
    crc.delta.merge_domain_metadata (core.iter.traits.collect.IntoIteratorVec Entry) base entries
      ⦃ result => Represents result
        {state with entries := reconcile state.entries (entries.val.map action)} ⦄ := by
  unfold crc.delta.merge_domain_metadata
  dsimp only [core.iter.traits.collect.IntoIteratorVec, alloc.vec.IntoIteratorVec.into_iter]
  simp only [bind_ok]
  unfold crc.delta.merge_domain_metadata_loop
  let target := reconcile state.entries (entries.val.map action)
  let invariant := fun pair : alloc.vec.Vec Entry × Domains =>
    WellKeyed pair.1.val ∧ ∃ current : TableState,
      Represents pair.2 current ∧ reconcile current.entries (pair.1.val.map action) = target
  apply loop.spec_decr_nat (fun pair => pair.1.val.length) invariant
  · rintro ⟨iter, currentMap⟩ ⟨remainingKeyed, current, represents, pending⟩
    unfold crc.delta.merge_domain_metadata_loop.body
    dsimp only [core.iter.traits.collect.IntoIteratorVec,
      core.iter.traits.iterator.IteratorVecIntoIter, uncurry]
    unfold alloc.vec.into_iter.IteratorIntoIter.next
    split
    · rename_i sequence
      simp only [bind_ok, uncurry, WP.spec_ok]
      have reached : current.entries = target := by simpa [sequence, reconcile] using pending
      intro query
      simpa [TableState.domain, reached, target] using represents query
    · rename_i entry rest sequence
      rcases entry with ⟨key, value⟩
      have keyMatches : key = value.domain := remainingKeyed (key, value) (by simp [sequence])
      have tailKeyed : WellKeyed rest := by
        intro entry present
        exact remainingKeyed entry (by simp [sequence, present])
      have restFits : rest.length ≤ Usize.max := by
        have bound := iter.property
        simp [sequence] at bound
        omega
      let nextIter : alloc.vec.Vec Entry := .from rest restFits
      let updated : TableState :=
        {current with entries := putAction current.entries (action (key, value))}
      have advanced (nextMap : Domains) (consistent : Represents nextMap updated) :
          invariant (nextIter, nextMap) ∧ nextIter.val.length < iter.val.length := by
        refine ⟨⟨by simpa [nextIter] using tailKeyed, updated, consistent, ?_⟩, ?_⟩
        · simpa [nextIter, updated, sequence, reconcile] using pending
        · simp [nextIter, sequence]
      simp only [bind_ok, uncurry, actions.DomainMetadata.is_removed]
      -- Generated continuations can destructure the map result or keep its pair intact.
      cases removed : value.removed with
      | false =>
        set_option linter.unusedSimpArgs false in
          simp only [Bool.false_eq_true, ↓reduceIte, Aeneas.Std.bind_assoc, bind_ok, uncurry]
        first
        | (step as ⟨old, nextMap, changed⟩; apply advanced nextMap)
        | (step as ⟨result, changed⟩; apply advanced result.2)
        intro query
        rw [changed query, protocol_step current (key, value) keyMatches query]
        simp [removed, represents query]
      | true =>
        set_option linter.unusedSimpArgs false in
          simp only [↓reduceIte, Aeneas.Std.bind_assoc, bind_ok, uncurry]
        first
        | (step as ⟨old, nextMap, changed⟩; apply advanced nextMap)
        | (step as ⟨result, changed⟩; apply advanced result.2)
        intro query
        rw [changed query, protocol_step current (key, value) keyMatches query]
        simp [removed, represents query]
  · exact ⟨keyed, state, initial, rfl⟩

/-- The last update to a domain determines its configuration; a last tombstone makes it absent. -/
theorem latest_domain_wins (base : Domains) (entries : alloc.vec.Vec Entry)
    (state : TableState) (keyed : WellKeyed entries.val) (initial : Represents base state)
    (query configuration : String) (removed : Bool)
    (latest : latestAction (.domain query) (entries.val.map action) =
      some (.domain query configuration removed)) :
    crc.delta.merge_domain_metadata (core.iter.traits.collect.IntoIteratorVec Entry) base entries
      ⦃ result => observe result query = if removed then none else some configuration ⦄ := by
  apply WP.spec_mono (merge_refines_protocol base entries state keyed initial)
  intro result agrees
  rw [agrees query]
  cases removed <;> simp [TableState.domain, reconcile_lookup_latest, latest]

/-- Merging updates preserves every domain that those updates do not mention. -/
theorem unrelated_domain_preserved (base : Domains) (entries : alloc.vec.Vec Entry)
    (state : TableState) (keyed : WellKeyed entries.val) (initial : Represents base state)
    (query : String) (untouched : latestAction (.domain query) (entries.val.map action) = none) :
    crc.delta.merge_domain_metadata (core.iter.traits.collect.IntoIteratorVec Entry) base entries
      ⦃ result => observe result query = observe base query ⦄ := by
  apply WP.spec_mono (merge_refines_protocol base entries state keyed initial)
  intro result agrees
  rw [agrees query, initial query]
  simp [TableState.domain, reconcile_lookup_latest, untouched]

/-- Two incremental merges and one full merge produce identical domain observations.
The split preserves action order; each vector is bounded only by Rust's vector size limit. -/
theorem incremental_matches_full (base : Domains) (whole earlier laterUpdates : alloc.vec.Vec Entry)
    (state : TableState) (keyed : WellKeyed whole.val) (initial : Represents base state)
    (splitAt : whole.val = earlier.val ++ laterUpdates.val) :
    (do
      let full ← crc.delta.merge_domain_metadata
        (core.iter.traits.collect.IntoIteratorVec Entry) base whole
      let middle ← crc.delta.merge_domain_metadata
        (core.iter.traits.collect.IntoIteratorVec Entry) base earlier
      let incremental ← crc.delta.merge_domain_metadata
        (core.iter.traits.collect.IntoIteratorVec Entry) middle laterUpdates
      Result.ok (full, incremental))
      ⦃ result => ∀ query, observe result.1 query = observe result.2 query ⦄ := by
  have earlierKeyed : WellKeyed earlier.val := by
    intro entry present
    exact keyed entry (by simp [splitAt, present])
  have laterKeyed : WellKeyed laterUpdates.val := by
    intro entry present
    exact keyed entry (by simp [splitAt, present])
  apply WP.spec_bind (merge_refines_protocol base whole state keyed initial)
  intro full fullAgrees
  apply WP.spec_bind (merge_refines_protocol base earlier state earlierKeyed initial)
  intro middle middleAgrees
  apply WP.spec_bind (merge_refines_protocol middle laterUpdates _ laterKeyed middleAgrees)
  intro incremental incrementalAgrees
  rw [WP.spec_ok]
  intro query
  rw [fullAgrees query, incrementalAgrees query]
  simp only [splitAt, List.map_append, reconcile_append]

end DomainProof
