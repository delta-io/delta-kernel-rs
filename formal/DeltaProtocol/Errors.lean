import DeltaProtocol.Model
import DeltaProtocol.ErrorCatalog

/-!
The protocol requires contiguous versions and creation metadata. It does not prescribe error
classes or SQLSTATEs. Protocol rejection reasons therefore have their own namespace; catalog
identities and diagnostic shapes come separately from the public Delta error catalog pinned
alongside PROTOCOL.md. Neither definition depends on any implementation being tested.
-/

namespace DeltaProtocol

/-- A catalog-backed failure with the diagnostic inputs required by its selected condition. -/
inductive DeltaFailure where
  | versionsNotContiguous (versions : List Nat) (startVersion endVersion versionToLoad : Nat)
  deriving DecidableEq, Repr

/-- Returns the stable Delta catalog identity, independent of the diagnostic text. -/
def DeltaFailure.code : DeltaFailure → String
  | .versionsNotContiguous .. => "DELTA_VERSIONS_NOT_CONTIGUOUS"

/-- Looks up SQLSTATE in the checked-in catalog instead of inferring it from the failure kind. -/
def DeltaFailure.sqlState (failure : DeltaFailure) : Option String :=
  (ErrorCatalog.entries.find? fun entry => entry.1 == failure.code).bind fun entry => entry.2.1

/-- Preserves the catalog's exact parameter names and template order. -/
def DeltaFailure.parameters : DeltaFailure → List (String × String)
  | .versionsNotContiguous versions startVersion endVersion versionToLoad => [
      ("versionList", String.intercalate ", " (versions.map toString)),
      ("startVersion", toString startVersion),
      ("endVersion", toString endVersion),
      ("versionToLoad", toString versionToLoad)]

/-- Rejection reasons for the modeled Delta Table Specification and Metadata requirements. -/
inductive ProtocolFailure where
  | nonContiguousVersions (version : Nat)
  | missingMetadata
  | missingProtocol
  | missingMetadataAndProtocol
  deriving DecidableEq, Repr

/-- Names a protocol violation without assigning an implementation-specific error condition. -/
def ProtocolFailure.code : ProtocolFailure → String
  | .nonContiguousVersions _ => "nonContiguousVersions"
  | .missingMetadata => "missingMetadata"
  | .missingProtocol => "missingProtocol"
  | .missingMetadataAndProtocol => "missingMetadataAndProtocol"

/-- The selected gap condition uses exactly the diagnostic parameter names in the catalog. -/
theorem versionGap_parameters_match_catalog (versions : List Nat)
    (startVersion endVersion versionToLoad : Nat) :
    let failure := DeltaFailure.versionsNotContiguous versions startVersion endVersion versionToLoad
    failure.parameters.map Prod.fst =
      ((ErrorCatalog.entries.find? fun entry => entry.1 == "DELTA_VERSIONS_NOT_CONTIGUOUS").map
        (fun entry => entry.2.2.1)).getD [] := by
  rfl

end DeltaProtocol
