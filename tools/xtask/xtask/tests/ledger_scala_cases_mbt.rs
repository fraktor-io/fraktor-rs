// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::PathBuf,
  process::{id, Command},
  sync::OnceLock,
};

use ledger_scala_cases_domain::{declaration_lines, LineDeclarations, StepsPerCharacter};
use serde_json::Value;

// The CI workflow replay package and xtask both run this test.
fn run_cli(file: &PathBuf, bound: &str) -> Value {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  let binary = CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  });
  let output = Command::new(binary)
    .args(["ledger-scala-cases", "declarations"])
    .arg(file)
    .args(["--steps-per-character", bound])
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

/// A change to the line the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The keyword of the first declaration moves to the next line.
  KeywordOnNextLine,
  /// Four `"".` units, which the scan cannot finish within its bound, open the line.
  DensePrefix,
  /// The keyword after a triple-quoted string is left out, so the string no longer names a case.
  TripleNameWithoutKeyword,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

/// The unit of a shape, split before the keyword that makes it a declaration.
fn unit(shape: &str) -> (&'static str, &'static str) {
  match shape {
    | "case" => ("\"\"", " in {} "),
    | "tagged" => ("\"\" taggedAs T", " in {} "),
    | "ignored" => ("\"\"", " ignore {} "),
    | "heading" => ("\"\"", " must { "),
    | "concat" => ("\"\" + name", " in {} "),
    | "dotted" => ("\"\"", ".can { "),
    | "tag-only" => ("\"\" taggedAs x ", ""),
    | "call" => ("probe.expectMsg(\"\") ", ""),
    | "quoted" => ("\"in {\" ", ""),
    | "dense" => ("\"\".", ""),
    | "plain" => ("val a = 1 ", ""),
    | "triple-value" => ("val c = \"\"\"x\"\"\"", ""),
    | "triple-unclosed" => ("val c = \"\"\"x", ""),
    | "triple-name" => ("\"\"\"x\"\"\"", " in {} "),
    | "triple-interpolated" => ("val s = s\"\"\"${\n  \"\"\"ignored\n  ignored\"\"\"\n}\"\"\"", ""),
    | other => panic!("unknown shape {other}"),
  }
}

/// The line of one trace state, as the Scala source the CLI reads.
fn render(state: &Value, mutant: Mutant) -> String {
  let line = &state["current"];
  let shape = line["shape"].as_str().unwrap();
  let (subject, keyword) = unit(shape);
  let keyword = if mutant == Mutant::TripleNameWithoutKeyword && shape == "triple-name" { "" } else { keyword };
  let repeat: usize = line["repeat"]["#bigint"].as_str().unwrap().parse().unwrap();
  let first = if mutant == Mutant::KeywordOnNextLine && !keyword.is_empty() {
    format!("{subject}\n{}", keyword.trim_start())
  } else {
    format!("{subject}{keyword}")
  };
  let mut text = first + &format!("{subject}{keyword}").repeat(repeat - 1);
  if mutant == Mutant::DensePrefix {
    text = "\"\".".repeat(4) + &text;
  }
  match line["comment"].as_str().unwrap() {
    | "line" => format!("// {text}\n"),
    | "block" => format!("/* {text} */\n"),
    | _ => format!("{text}\n"),
  }
}

/// The reason the trace expects the file to be unreadable, in the CLI's form, or `null`.
fn expected_unreadable(state: &Value) -> String {
  match state["result"]["unreadable"].as_str().unwrap() {
    | "" => "null".to_string(),
    | reason => Value::from(reason).to_string(),
  }
}

/// The declarations the trace expects on the line, in the CLI's form: the count, or `exceeded`.
fn expected(state: &Value) -> String {
  let result = &state["result"];
  if result["exceeded"].as_bool().unwrap() {
    "\"exceeded\"".to_string()
  } else {
    result["count"]["#bigint"].as_str().unwrap().to_string()
  }
}

/// The domain's reading of the unmutated line of one trace state, in the CLI's form: the
/// unreadable reason (or `null`) and the declarations of the first line.
fn decide(state: &Value) -> (String, String) {
  let bound: usize = state["current"]["bound"]["#bigint"].as_str().unwrap().parse().unwrap();
  match declaration_lines(&render(state, Mutant::None), StepsPerCharacter::new(bound).unwrap()) {
    | Err(reason) => (Value::from(reason).to_string(), "null".to_string()),
    | Ok(lines) => ("null".to_string(), match lines[0] {
      | LineDeclarations::Counted(count) => count.to_string(),
      | LineDeclarations::Exceeded => "\"exceeded\"".to_string(),
    }),
  }
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/ledger_scala_cases_declarations.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 22);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let (domain_reason, domain_declarations) = decide(state);
    let expected_reason = expected_unreadable(state);
    if domain_reason != expected_reason {
      return Err(Divergence { step, action, field: "domain", expected: expected_reason, actual: domain_reason });
    }
    if domain_reason == "null" && domain_declarations != expected(state) {
      return Err(Divergence { step, action, field: "domain", expected: expected(state), actual: domain_declarations });
    }
    let file = env::temp_dir().join(format!("ledger-scala-cases-{}-{}-{step}.scala", id(), mutant as u8));
    fs::write(&file, render(state, mutant)).unwrap();
    let output = run_cli(&file, state["current"]["bound"]["#bigint"].as_str().unwrap());
    fs::remove_file(&file).unwrap();
    let actual_reason = output["unreadable"].to_string();
    if actual_reason != expected_reason {
      return Err(Divergence { step, action, field: "unreadable", expected: expected_reason, actual: actual_reason });
    }
    if actual_reason != "null" {
      continue;
    }
    let actual = output["lines"][0].to_string();
    let expected = expected(state);
    if actual != expected {
      return Err(Divergence { step, action, field: "declarations", expected, actual });
    }
  }
  Ok(())
}

#[test]
fn replays_declarations_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn keyword_on_next_line_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "declarations",
    expected: "1".to_string(),
    actual:   "0".to_string(),
  };
  assert_eq!(replay(Mutant::KeywordOnNextLine), Err(divergence));
}

#[test]
fn dense_prefix_diverges() {
  // Four dense units fit beside the other shapes' characters; with the three of step 9 the line
  // passes the bound.
  let divergence = Divergence {
    step:     9,
    action:   "step",
    field:    "declarations",
    expected: "0".to_string(),
    actual:   "\"exceeded\"".to_string(),
  };
  assert_eq!(replay(Mutant::DensePrefix), Err(divergence));
}

#[test]
fn triple_name_without_keyword_diverges() {
  let divergence = Divergence {
    step:     16,
    action:   "step",
    field:    "unreadable",
    expected: "\"line 1: a case or heading named by a triple-quoted string\"".to_string(),
    actual:   "null".to_string(),
  };
  assert_eq!(replay(Mutant::TripleNameWithoutKeyword), Err(divergence));
}
