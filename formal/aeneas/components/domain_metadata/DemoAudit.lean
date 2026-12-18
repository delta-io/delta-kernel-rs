import DomainProof
import Lean

open Lean Elab Command in
/-- Audit the protocol refinement and its transitive dependencies, including library models. -/
elab "#audit_domain_demo" : command => do
  let environment ← getEnv
  let allowed := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut audited : Nat := 0
  for entry in environment.constants.toList do
    let declarationName := entry.1
    let userName := privateToUserName declarationName
    if (`DomainProof).isPrefixOf userName || (`DomainKernel).isPrefixOf userName ||
        (`MapModel).isPrefixOf userName then
      audited := audited + 1
      for dependency in ← collectAxioms declarationName do
        unless allowed.contains dependency do
          throwError "{declarationName} depends on unsupported axiom {dependency}"
  logInfo m!"Audited {audited} domain demo declarations and their transitive dependencies."

#audit_domain_demo
