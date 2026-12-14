import DocSemanticVerify

open DocSemanticVerify

def main (args : List String) : IO UInt32 := do
  match args with
  | [irPath] =>
      let raw ←
        try
          IO.FS.readFile irPath
        catch err =>
          IO.eprintln s!"IO_ERROR: failed to read '{irPath}': {err}"
          return 2
      match decodeDocumentPairIR raw with
      | .error msg =>
          IO.eprintln s!"FROMJSON_ERROR: {msg}"
          return 2
      | .ok ir =>
          let report := solve ir
          IO.println (reportToJson report).compress
          match report.status with
          | .SAT => return 0
          | .UNSAT => return 1
  | _ =>
      IO.eprintln "USAGE_ERROR: doc-semantic-verify <ir.json>"
      return 2
