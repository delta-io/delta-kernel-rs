import Conformance

/-! A persistent JSON-lines interface to the executable model. -/

/-- Reads one history per line and writes one observation or error per line. -/
def main : IO Unit := do
  let input ← IO.getStdin
  let output ← IO.getStdout
  repeat
    let line ← input.getLine
    if line.isEmpty then break
    let result := Lean.Json.parse line >>= DeltaProtocol.runRequest
    let response := match result with
      | .ok observations => observations
      | .error message => Lean.Json.mkObj [("error", Lean.Json.mkObj [
          ("kind", Lean.toJson "input"), ("message", Lean.toJson message)])]
    output.putStrLn response.compress
    output.flush
