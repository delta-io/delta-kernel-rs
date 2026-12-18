import Generated

/-!
Proof-facing names for translated Rust operations. Wrappers call generated functions and
project their actual values; this module has no dependency on the Delta protocol model.
-/

namespace KernelInterface

open Aeneas Aeneas.Std

/-- The translated production input, including its optional histogram. -/
abbrev FileStatsDelta := KernelCrc.crc.file_stats.FileStatsDelta

/-- Runs both translated accounting methods, preserving failures and signed output values. -/
def fileTotalsDelta (delta : FileStatsDelta) : Result (Int × Int) := do
  let files ← delta.net_files
  let bytes ← delta.net_bytes
  pure (files.val, bytes.val)

end KernelInterface
