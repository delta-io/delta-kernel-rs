import MutableReplay
import Lean

open Lean Elab Command in
/-- Audit extracted code, its protocol connection, and transitive model dependencies. -/
elab "#audit_replay_identity" : command => do
  let allowed := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut audited : Nat := 0
  for entry in (← getEnv).constants.toList do
    let declarationName := entry.1
    let userName := privateToUserName declarationName
    if (`ReplayProof).isPrefixOf userName || (`ReplayKernel).isPrefixOf userName ||
        (`SetModel).isPrefixOf userName || (`MutableReplay).isPrefixOf userName then
      audited := audited + 1
      for dependency in ← collectAxioms declarationName do
        unless allowed.contains dependency do
          throwError "{declarationName} depends on unsupported axiom {dependency}"
  logInfo m!"Audited {audited} replay declarations and their dependencies."

#audit_replay_identity
