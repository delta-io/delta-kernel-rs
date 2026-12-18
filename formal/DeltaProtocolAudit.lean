import DeltaProtocolTests
import Conformance
import Lean

/-!
The default build audits every model declaration, regression example, and conformance adapter.
Only Lean's standard logical axioms are allowed; proof placeholders and native-decision axioms
fail the build.
-/

open Lean Elab Command in
/-- Checks the transitive axiom dependencies of all DeltaProtocol declarations. -/
elab "#audit_delta_protocol_axioms" : command => do
  let environment ← getEnv
  let allowed := #[``propext, ``Classical.choice, ``Quot.sound]
  for (name, _) in environment.constants.toList do
    if (`DeltaProtocol).isPrefixOf (privateToUserName name) then
      for dependency in ← collectAxioms name do
        unless allowed.contains dependency do
          throwError "{name} depends on unsupported axiom {dependency}"

#audit_delta_protocol_axioms
