import LogSegmentContracts
import Lean

open Lean Elab Command in
/-- Rejects proof placeholders and nonstandard axioms in the continuity proof and extraction. -/
elab "#audit_refinement_axioms" : command => do
  let environment ← getEnv
  let allowed := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut audited : Nat := 0
  for entry in environment.constants.toList do
    let declarationName := entry.1
    let userName := privateToUserName declarationName
    if (`KernelCrc).isPrefixOf userName || (`LogSegmentContracts).isPrefixOf userName then
      audited := audited + 1
      for dependency in ← collectAxioms declarationName do
        unless allowed.contains dependency do
          throwError "{declarationName} depends on unsupported axiom {dependency}"
  logInfo m!"Audited {audited} refinement and extracted declarations."

#audit_refinement_axioms
