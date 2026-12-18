import LogSegmentContracts
import Accounting
import CrcRefinement
import AbstractionChecks
import Lean

open Lean Elab Command in
/-- Rejects proof placeholders and nonstandard axioms in the refinement and extracted methods. -/
elab "#audit_refinement_axioms" : command => do
  let environment ← getEnv
  let allowed := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut audited : Nat := 0
  for entry in environment.constants.toList do
    let declarationName := entry.1
    let userName := privateToUserName declarationName
    if (`Accounting).isPrefixOf userName || (`KernelCrc).isPrefixOf userName || (`KernelInterface).isPrefixOf userName ||
        (`KernelContracts).isPrefixOf userName || (`CrcRefinement).isPrefixOf userName ||
        (`AbstractionChecks).isPrefixOf userName || (`LogSegmentContracts).isPrefixOf userName then
      audited := audited + 1
      for dependency in ← collectAxioms declarationName do
        unless allowed.contains dependency do
          throwError "{declarationName} depends on unsupported axiom {dependency}"
  logInfo m!"Audited {audited} refinement and extracted declarations."

#audit_refinement_axioms
