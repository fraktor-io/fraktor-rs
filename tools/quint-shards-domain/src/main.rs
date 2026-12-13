//! Reads cases on stdin and prints the verdicts of the domain model, one line
//! per input line, in the format `differential.py` compares. A list is written
//! as comma-separated numbers, or `-` when it is empty.
//!
//! `checks <registry> <workflow>` prints `all=<0|1>`.
//! `agrees <all> <shards> <all> <shards>` prints `agrees=<0|1>`.
//! `empty <shards> <selected>` prints the seven empty flags.

use std::io::{self, BufRead, Write};

use quint_shards_domain::domain::{agrees, empty_shards, ChangeFacts};

fn main() -> Result<(), String> {
  let stdin = io::stdin();
  let mut out = io::BufWriter::new(io::stdout());
  for line in stdin.lock().lines() {
    let line = line.map_err(|e| e.to_string())?;
    let words: Vec<&str> = line.split(' ').collect();
    let verdict = match words.as_slice() {
      | ["checks", registry, workflow] => {
        let facts = ChangeFacts { registry: flag(registry)?, workflow: flag(workflow)? };
        format!("all={}", u8::from(facts.checks_all()))
      },
      | ["agrees", planned_all, planned, mine_all, mine] => {
        let same = agrees(flag(planned_all)?, &numbers(planned)?, flag(mine_all)?, &numbers(mine)?);
        format!("agrees={}", u8::from(same))
      },
      | ["empty", shards, selected] => {
        let selected: Vec<bool> = numbers::<u8>(selected)?.into_iter().map(|value| value == 1).collect();
        let shards = numbers(shards)?;
        if selected.len() != shards.len() {
          return Err(format!("selected and shards differ in length: {line}"));
        }
        list(&empty_shards(&shards, &selected).map(u8::from))
      },
      | _ => return Err(format!("unknown line {line}")),
    };
    writeln!(out, "{verdict}").map_err(|e| e.to_string())?;
  }
  out.flush().map_err(|e| e.to_string())
}

fn flag(word: &str) -> Result<bool, String> {
  match word {
    | "0" => Ok(false),
    | "1" => Ok(true),
    | _ => Err(format!("not a flag: {word}")),
  }
}

fn numbers<T: std::str::FromStr>(word: &str) -> Result<Vec<T>, String> {
  if word == "-" {
    return Ok(Vec::new());
  }
  word.split(',').map(|item| item.parse().map_err(|_| format!("not a number: {item}"))).collect()
}

fn list<T: ToString>(values: &[T]) -> String {
  if values.is_empty() {
    return "-".to_string();
  }
  values.iter().map(ToString::to_string).collect::<Vec<_>>().join(",")
}
