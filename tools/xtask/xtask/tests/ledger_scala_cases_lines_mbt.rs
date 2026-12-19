// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::PathBuf,
  process::{id, Command},
  sync::OnceLock,
};

use ledger_scala_cases_domain::{line_verdicts, LineKind, StepsPerCharacter};
use serde_json::{json, Value};

// The CI workflow replay package and xtask both run this test.
fn run_cli(file: &PathBuf, bound: &str) -> (Value, usize) {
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
    .args(["ledger-scala-cases", "lines"])
    .arg(file)
    .args(["--steps-per-character", bound])
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  (serde_json::from_slice(&output.stdout).unwrap(), output.stdout.len())
}

/// A change to the file the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// A `should` heading is written as `can` (#141).
  ShouldAsCan,
  /// A plain case name is written as an interpolated string (#1846).
  InterpolatedName,
  /// The dense line holds three `"".` units, which the declaration scan finishes within its
  /// bound.
  DenseShort,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

/// The lines between `class S {` and its closing brace for a scenario.
fn body(name: &str, mutant: Mutant) -> Vec<String> {
  let spaces = " ".repeat(3000);
  let case = if mutant == Mutant::InterpolatedName { "s\"x\" in {}" } else { "\"x\" in {}" };
  let should = if mutant == Mutant::ShouldAsCan { "can" } else { "should" };
  let units = if mutant == Mutant::DenseShort { 3 } else { 300 };
  let lines: Vec<String> = match name {
    | "shape" => vec!["  val kind = \"K\"".into(), "  \"A\" must {".into(), format!("    {case}"), "  }".into()],
    | "should-tagged" => vec![format!("  \"A\" {should} {{"), "    \"x\" taggedAs T in {}".into(), "  }".into()],
    | "concat-within" => vec!["  \"A \" + kind must {".into(), "    \"x\" in within(1.second) {}".into(), "  }".into()],
    | "variable-heading" => vec!["  name should {".into(), "    \"x\" in {}".into(), "  }".into()],
    | "when-heading" => vec!["  \"A\" when {".into(), "    \"x\" in {}".into(), "  }".into()],
    | "pending" => vec!["  \"A\" must {".into(), "    \"x\" in pending".into(), "  }".into()],
    | "interpolated" => vec!["  \"A\" must {".into(), "    s\"x\" in {}".into(), "  }".into()],
    | "it-should-word" => vec!["  it should \"x\" foo".into()],
    | "dense-line" => vec!["  \"A\" must {".into(), format!("    {}", "\"\".".repeat(units)), "  }".into()],
    | "space-run" => {
      vec![
        "  \"A\" must {".into(),
        "    \"x\" in {".into(),
        format!("      foo{spaces}bar"),
        "    }".into(),
        "  }".into(),
      ]
    },
    | "tagged-space-run" => vec!["  \"A\" must {".into(), format!("    \"x\" taggedAs{spaces}T in {{}}"), "  }".into()],
    | "triple-binding" => vec!["  val kind = \"\"\"K\"\"\"".into()],
    | "brace-next-line" => vec!["  \"A\" must".into(), "  {".into(), "    \"x\" in {}".into(), "  }".into()],
    | "plus-next-line" => {
      vec!["  \"A\" must {".into(), "    \"x \" +".into(), "      \"y\" in {}".into(), "  }".into()]
    },
    | "in-next-line" => vec!["  \"A\" must {".into(), "    \"x\"".into(), "      in pending".into(), "  }".into()],
    | "residual-keyword" => vec!["  \"A\" must {".into(), "    \"x\" in { check in {} }".into(), "  }".into()],
    | "residual-declaration" => vec!["  name should { \"x\" in pending }".into()],
    | "two-sites-in-case" => vec!["  \"A\" must {".into(), "    \"x\" taggedAs T in \"y\" in {".into(), "  }".into()],
    | "tagged-in-run" => {
      vec!["  \"A\" must {".into(), format!("    \"x\" taggedAs{}", " in".repeat(200)), "  }".into()]
    },
    | "nested-heading" => {
      vec!["  \"A\" must {".into(), "    \"B\" must {".into(), "      \"x\" in {}".into(), "    }".into(), "  }".into()]
    },
    | "carry-past-bound" => vec!["  in+canmustin      xin".into()],
    | other => panic!("unknown scenario {other}"),
  };
  let mut file = vec!["class S {".to_owned()];
  file.extend(lines);
  file.push("}".to_owned());
  file
}

/// The kind of each line the CLI read, as the trace names it.
fn kinds(read: &Value) -> Value {
  let kinds: Vec<String> = read["lines"]
    .as_array()
    .unwrap()
    .iter()
    .map(|line| match (line["kind"].as_str().unwrap(), &line["binding"]) {
      | ("plain", Value::Null) => "plain".to_owned(),
      | ("plain", binding) if binding[1].is_null() => "bind-other".to_owned(),
      | ("plain", _) => "bind-literal".to_owned(),
      | ("heading", _) => format!("heading-{}", line["keyword"].as_str().unwrap()),
      | (kind, _) => kind.to_owned(),
    })
    .collect();
  json!(kinds)
}

/// The CLI's reason for why reading stopped, for the trace's verdict on the file of `lines`.
fn reason(state: &Value, lines: &[String]) -> Value {
  let result = &state["result"];
  let line: usize = result["unreadLine"]["#bigint"].as_str().unwrap().parse().unwrap();
  let bound = state["current"]["bound"]["#bigint"].as_str().unwrap();
  match result["unread"].as_str().unwrap() {
    | "" => Value::Null,
    | "unread" => json!(format!("line {line}: a declaration this parser does not read: {}", lines[line - 1].trim())),
    | "scan-bound" => {
      json!(format!(
        "line {line}: the declaration scan examined more than {bound} characters per character of the line"
      ))
    },
    | "reader-bound" => {
      json!(format!("line {line}: the reader examined more than {bound} characters per character of the line"))
    },
    | other => panic!("unknown stop {other}"),
  }
}

/// The domain's verdicts on the unmutated file of one trace state, in the trace's form: the kind
/// of each line read and why reading stopped (`null` when it did not).
fn decide(state: &Value) -> (Value, Value) {
  let bound: usize = state["current"]["bound"]["#bigint"].as_str().unwrap().parse().unwrap();
  let text = body(state["current"]["scenario"].as_str().unwrap(), Mutant::None).join("\n") + "\n";
  let lines = line_verdicts(&text, StepsPerCharacter::new(bound).unwrap());
  let kinds: Vec<String> = lines
    .verdicts
    .iter()
    .map(|verdict| match (&verdict.kind, &verdict.binding) {
      | (LineKind::Plain, None) => "plain".to_owned(),
      | (LineKind::Plain, Some((_, None))) => "bind-other".to_owned(),
      | (LineKind::Plain, Some((_, Some(_)))) => "bind-literal".to_owned(),
      | (LineKind::Heading { keyword, .. }, _) => format!("heading-{keyword}"),
      | (LineKind::Case { .. }, _) => "case".to_owned(),
    })
    .collect();
  (json!(kinds), json!(lines.unread))
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/ledger_scala_cases_lines.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 22);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let lines = body(state["current"]["scenario"].as_str().unwrap(), mutant);
    let expected_reason = reason(state, &body(state["current"]["scenario"].as_str().unwrap(), Mutant::None));
    let expected_kinds = json!(state["result"]["kinds"]);
    // The domain decides first, on the file as the trace describes it; the CLI then reads the file
    // the mutant wrote.
    let (domain_kinds, domain_reason) = decide(state);
    if domain_reason != expected_reason {
      let (expected, actual) = (expected_reason.to_string(), domain_reason.to_string());
      return Err(Divergence { step, action, field: "domain", expected, actual });
    }
    if domain_kinds != expected_kinds {
      let (expected, actual) = (expected_kinds.to_string(), domain_kinds.to_string());
      return Err(Divergence { step, action, field: "domain", expected, actual });
    }
    let file = env::temp_dir().join(format!("ledger-scala-cases-lines-{}-{}-{step}.scala", id(), mutant as u8));
    fs::write(&file, lines.join("\n") + "\n").unwrap();
    let (actual, printed) = run_cli(&file, state["current"]["bound"]["#bigint"].as_str().unwrap());
    let written = fs::metadata(&file).unwrap().len() as usize;
    fs::remove_file(&file).unwrap();
    let divergence =
      |field, expected: String, actual: String| Err(Divergence { step, action, field, expected, actual });
    // What the CLI prints is linear in the file it read.
    if printed > 16 * written + 256 {
      return divergence("output", format!("at most {} bytes", 16 * written + 256), format!("{printed} bytes"));
    }
    let expected_reason = reason(state, &lines);
    if actual["unread"] != expected_reason {
      return divergence("unread", expected_reason.to_string(), actual["unread"].to_string());
    }
    if kinds(&actual) != expected_kinds {
      return divergence("kinds", expected_kinds.to_string(), kinds(&actual).to_string());
    }
  }
  Ok(())
}

#[test]
fn replays_lines_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn should_as_can_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "unread",
    expected: "null".to_owned(),
    actual:   "\"line 2: a declaration this parser does not read: \\\"A\\\" can {\"".to_owned(),
  };
  assert_eq!(replay(Mutant::ShouldAsCan), Err(divergence));
}

#[test]
fn interpolated_name_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "unread",
    expected: "null".to_owned(),
    actual:   "\"line 4: a declaration this parser does not read: s\\\"x\\\" in {}\"".to_owned(),
  };
  assert_eq!(replay(Mutant::InterpolatedName), Err(divergence));
}

#[test]
fn dense_short_diverges() {
  let divergence = Divergence {
    step:     8,
    action:   "step",
    field:    "unread",
    expected: "\"line 3: the declaration scan examined more than 8 characters per character of the line\"".to_owned(),
    actual:   "null".to_owned(),
  };
  assert_eq!(replay(Mutant::DenseShort), Err(divergence));
}
