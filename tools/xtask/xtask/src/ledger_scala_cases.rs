// SPDX-License-Identifier: Apache-2.0
//! `xtask ledger-scala-cases declarations <file>`: the ScalaTest declarations on each line of a
//! Pekko Scala original, as the ledger reads them.
//!
//! Prints `{"lines": [<count> | "exceeded", ...], "unreadable": null}` with one entry per line,
//! or `{"lines": null, "unreadable": "<reason>"}` when the file cannot be read.

use std::fs;

use ledger_scala_cases_domain::{declaration_lines, LineDeclarations};
use serde_json::{json, Value};

const USAGE: &str = "usage: xtask ledger-scala-cases declarations <file>";

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  let [command, file] = args else {
    return Err(USAGE.to_owned());
  };
  if command != "declarations" {
    return Err(USAGE.to_owned());
  }
  let read = fs::read_to_string(file)
    .map(|text| text.replace("\r\n", "\n").replace('\r', "\n"))
    .map_err(|e| format!("the file cannot be read: {e}"))
    .and_then(|text| declaration_lines(&text));
  println!("{}", to_json(read));
  Ok(())
}

fn to_json(read: Result<Vec<LineDeclarations>, String>) -> Value {
  match read {
    | Ok(lines) => {
      let lines: Vec<Value> = lines
        .into_iter()
        .map(|line| match line {
          | LineDeclarations::Counted(count) => json!(count),
          | LineDeclarations::Exceeded => json!("exceeded"),
        })
        .collect();
      json!({ "lines": lines, "unreadable": null })
    },
    | Err(reason) => json!({ "lines": null, "unreadable": reason }),
  }
}
