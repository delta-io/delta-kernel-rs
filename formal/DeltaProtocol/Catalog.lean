import DeltaProtocol.Model

/-!
Catalog-managed read authority from PROTOCOL.md Reading Catalog-managed Tables and Reader
Requirements for Catalog-managed Tables. Ratified commits are immutable; publication changes
their physical availability without changing their contents. Staged file existence alone conveys
no authority.
-/

namespace DeltaProtocol

/-- A bounded authoritative read view contains ratified references and published commits. -/
structure CatalogView where
  latestVersion : Nat
  ratified : List Commit
  published : List Commit

/-- Catalog-supplied commits take precedence over published copies within the catalog's bound. -/
def CatalogView.commit (view : CatalogView) (version : Nat) : Option Commit :=
  if version > view.latestVersion then none
  else (view.ratified.find? (fun entry => entry.version == version)).or
    (view.published.find? (fun entry => entry.version == version))

/-- Converts authoritative references to replay inputs; missing entries remain genuine gaps. -/
def CatalogView.commits (view : CatalogView) : List Commit :=
  (List.range (view.latestVersion + 1)).filterMap view.commit

/-- Published files beyond the catalog's reported version cannot enter the reader's history. -/
theorem catalog_ignores_later_versions (view : CatalogView) (version : Nat)
    (beyondCatalog : version > view.latestVersion) : view.commit version = none := by
  simp [CatalogView.commit, beyondCatalog]

/-- A ratified reference wins at its version independently of the filesystem's copy. -/
theorem catalog_reference_has_precedence (view : CatalogView) (version : Nat) (entry : Commit)
    (withinCatalog : version ≤ view.latestVersion)
    (ratifiedReference : view.ratified.find? (fun item => item.version == version) = some entry) :
    view.commit version = some entry := by
  simp [CatalogView.commit, Nat.not_lt.mpr withinCatalog, ratifiedReference]

/-- Different publication inventories cannot change a retained authoritative catalog reference.

Publication changes the location from which an immutable commit may be read, not its logical
contents. The proof applies the same precedence law to both filesystem inventories.
-/
theorem retained_ratification_survives_publication (latest version : Nat)
    (ratified before after : List Commit) (entry : Commit)
    (withinCatalog : version ≤ latest)
    (retainedReference : ratified.find? (fun item => item.version == version) = some entry) :
    (CatalogView.mk latest ratified before).commit version =
      (CatalogView.mk latest ratified after).commit version := by
  calc
    _ = some entry := catalog_reference_has_precedence _ _ _ withinCatalog retainedReference
    _ = _ := (catalog_reference_has_precedence _ _ _ withinCatalog retainedReference).symm

/-- Transfers ratified references through a version to identical published copies.

This describes the logical inventory after ordered publication, including a catalog forgetting
references that the filesystem now supplies. It performs no I/O and assumes the copies preserve
the immutable commit contents; actual publication must still obey the protocol's prefix order.
-/
def CatalogView.publishThrough (view : CatalogView) (through : Nat) : CatalogView where
  latestVersion := view.latestVersion
  ratified := view.ratified.filter (fun entry => decide (through < entry.version))
  published := view.ratified.filter (fun entry => decide (entry.version ≤ through)) ++ view.published

private theorem find_version_after_filter (references : List Commit) (keep : Nat → Bool)
    (version : Nat) :
    (references.filter (fun entry => keep entry.version)).find?
        (fun entry => entry.version == version) =
      if keep version then references.find? (fun entry => entry.version == version) else none := by
  induction references with
  | nil => simp
  | cons entry rest earlier =>
    by_cases sameVersion : entry.version = version
    · by_cases retained : keep version = true
      · simp [sameVersion, retained]
      · simp [sameVersion, retained, earlier]
    · by_cases retained : keep entry.version = true
      · simp [sameVersion, retained, earlier]
      · simp [sameVersion, retained, earlier]

/-- Moving an immutable ratified commit to its published copy preserves every version lookup.

This also covers dropping the catalog reference after publication. References above the
publication boundary stay authoritative, independently of how far ratification has advanced.
-/
theorem catalog_publication_preserves_commit (view : CatalogView) (through version : Nat) :
    (view.publishThrough through).commit version = view.commit version := by
  dsimp only [CatalogView.commit, CatalogView.publishThrough]
  rw [List.find?_append,
    find_version_after_filter view.ratified (fun value => decide (through < value)) version,
    find_version_after_filter view.ratified (fun value => decide (value ≤ through)) version]
  by_cases within : version ≤ through
  · simp [within, Nat.not_lt.mpr within]
  · simp [within, Nat.lt_of_not_ge within]

/-- Transferring catalog references to identical published copies preserves logical history. -/
theorem catalog_publication_preserves_history (view : CatalogView) (through : Nat) :
    (view.publishThrough through).commits = view.commits := by
  have sameLookups : (view.publishThrough through).commit = view.commit := by
    funext version
    exact catalog_publication_preserves_commit view through version
  unfold CatalogView.commits
  rw [sameLookups]
  rfl

/-- Snapshot reconstruction cannot change when ratified commits are published byte-for-byte. -/
theorem catalog_publication_preserves_replay (view : CatalogView) (through : Nat) :
    replay (view.publishThrough through).commits = replay view.commits := by
  rw [catalog_publication_preserves_history]

end DeltaProtocol
