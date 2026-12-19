// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::PathBuf,
  process::{id, Command},
  sync::OnceLock,
};

use ledger_scala_cases_domain::{read_scala_cases, ScalaCases, StepsPerCharacter};
use serde_json::{json, Value};

// The CI workflow replay package and xtask both run this test.
/// What the CLI printed, with each case's heading written out, and the bytes it printed.
fn run_cli(file: &PathBuf, require_heading: bool) -> (Value, usize) {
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
  let mut command = Command::new(binary);
  command.args(["ledger-scala-cases", "read"]).arg(file);
  if require_heading {
    command.arg("--require-heading");
  }
  let output = command.output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let mut read: Value = serde_json::from_slice(&output.stdout).unwrap();
  if let Some(cases) = read["cases"].as_array() {
    let mut cases: Vec<Value> = cases
      .iter()
      .map(|case| json!([case[0].as_u64().map(|i| read["headings"][i as usize].clone()), case[1]]))
      .collect();
    cases.sort_by_key(Value::to_string);
    read["cases"] = json!(cases);
  }
  (read, output.stdout.len())
}

/// The heading text and the cases of the long-heading scenario: copying the heading once per
/// case would make what the CLI prints grow with their product.
fn long_heading() -> String {
  "H".repeat(20_000)
}
const MANY_CASES: usize = 200;

/// A change to the file the CLI reads, never to the trace. Each mirrors a fold that lacked one
/// rule: headings resolved against bindings (#153), the nested-heading refusal, and one heading
/// index per block, so two blocks with the same text still meet in one case set.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The binding of `kind` is not a string literal, so a heading built from it stays unresolved.
  UnboundKind,
  /// The outer heading of the nested-heading file closes before the inner one opens.
  OuterHeadingClosed,
  /// The second of the two blocks with the same heading text is headed `"B"` instead.
  SameHeadingDiffers,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn heading_line(kind: &str) -> Option<&'static str> {
  match kind {
    | "none" => None,
    | "must" => Some("\"A\" must {"),
    | "should" => Some("\"A\" should {"),
    | "concat-bound" => Some("\"A \" + kind must {"),
    | "concat-free" => Some("\"A \" + other must {"),
    | "when" => Some("\"A\" when {"),
    | other => panic!("unknown heading {other}"),
  }
}

fn case_lines(kind: &str) -> Vec<&'static str> {
  match kind {
    | "plain" => vec!["\"x\" in {}"],
    | "tagged" => vec!["\"x\" taggedAs T in {}"],
    | "within" => vec!["\"x\" in within(1.second) {}"],
    | "pending" => vec!["\"x\" in pending"],
    | "interpolated" => vec!["s\"x\" in {}"],
    | "twice" => vec!["\"x\" in {}", "\"x\" in {}"],
    | "none" => vec!["val y = 1"],
    | other => panic!("unknown case {other}"),
  }
}

/// The file of a scenario the shapes do not reach: one rule of the reader each.
fn scenario(name: &str, mutant: Mutant) -> Vec<String> {
  let second = if mutant == Mutant::SameHeadingDiffers { "  \"B\" must {" } else { "  \"A\" must {" };
  let lines: Vec<String> = match name {
    | "nested-heading" if mutant == Mutant::OuterHeadingClosed => {
      vec!["  \"A\" must {".into(), "  } \"B\" must {".into(), "      \"x\" in {}".into(), "  }".into()]
    },
    | "nested-heading" => {
      vec!["  \"A\" must {".into(), "    \"B\" must {".into(), "      \"x\" in {}".into(), "    }".into(), "  }".into()]
    },
    | "closed-heading" => vec!["  \"A\" must {".into(), "  }".into(), "  \"x\" in {}".into()],
    | "binding-out-of-scope" => vec![
      "  class Inner {".into(),
      "    val kind = \"K\"".into(),
      "  }".into(),
      "  \"A \" + kind must {".into(),
      "    \"x\" in {}".into(),
      "  }".into(),
    ],
    | "triple-binding" => {
      vec!["  val kind = \"\"\"K\"\"\"".into(), "  \"A \" + kind must {".into(), "    \"x\" in {}".into(), "  }".into()]
    },
    | "long-heading-many-cases" => {
      let mut lines = vec![format!("  \"{}\" must {{", long_heading())];
      lines.extend((0..MANY_CASES).map(|i| format!("    \"x{i}\" in {{}}")));
      lines.push("  }".into());
      lines
    },
    | "same-heading-twice" => vec![
      "  \"A\" must {".into(),
      "    \"x\" in {}".into(),
      "  }".into(),
      second.into(),
      "    \"x\" in {}".into(),
      "  }".into(),
    ],
    | "outside-before-unread" => {
      vec!["  val y = 1".into(), "  \"x\" in {}".into(), "  \"A\" when {".into(), "  }".into()]
    },
    | other => panic!("unknown scenario {other}"),
  };
  let mut file = vec!["class S {".to_owned()];
  file.extend(lines);
  file.push("}".to_owned());
  file
}

/// The lines of the file for one trace state.
fn render(state: &Value, mutant: Mutant) -> Vec<String> {
  let file = &state["current"];
  if let Some(name) = file["scenario"].as_str().filter(|name| !name.is_empty()) {
    return scenario(name, mutant);
  }
  let binding = if mutant == Mutant::UnboundKind { "val kind = computeKind()" } else { "val kind = \"K\"" };
  let mut lines = vec!["class S {".to_owned(), format!("  {binding}")];
  let heading = heading_line(file["heading"].as_str().unwrap());
  let indent = if heading.is_some() { "    " } else { "  " };
  if let Some(line) = heading {
    lines.push(format!("  {line}"));
  }
  lines.extend(case_lines(file["case"].as_str().unwrap()).into_iter().map(|c| format!("{indent}{c}")));
  if heading.is_some() {
    lines.push("  }".to_owned());
  }
  lines.push("}".to_owned());
  lines
}

/// The CLI's form of the trace's verdict for the file of `lines`.
fn expected(state: &Value, lines: &[String]) -> Value {
  let result = &state["result"];
  let reason = match result["unreadable"].as_str().unwrap() {
    | "" => {
      let heading = match result["heading"].as_str().unwrap() {
        | "none" => Value::Null,
        | "unresolved" => json!("\"A \" + other must"),
        | "unresolved-kind" => json!("\"A \" + kind must"),
        | text => json!(text),
      };
      if result["name"] == "many" {
        let heading = format!("{} must", long_heading());
        let mut cases: Vec<Value> = (0..MANY_CASES).map(|i| json!([heading, format!("x{i}")])).collect();
        cases.sort_by_key(Value::to_string);
        return json!({ "cases": cases, "unreadable": null });
      }
      return json!({ "cases": [[heading, result["name"].as_str().unwrap()]], "unreadable": null });
    },
    | "no-case" => "no case is declared in the file (inherited or generated cases are not counted)".to_owned(),
    | "declared-twice" => "a case declared twice".to_owned(),
    | "outside-heading" => "line 3: a case outside a heading block".to_owned(),
    | code if code.starts_with("nested-line-") => format!("line {}: a nested heading", &code[12..]),
    | code => {
      let line: usize = code.strip_prefix("unread-line-").unwrap().parse().unwrap();
      format!("line {line}: a declaration this parser does not read: {}", lines[line - 1].trim())
    },
  };
  json!({ "cases": null, "unreadable": reason })
}

/// The domain's reading of the unmutated file of one trace state, in the form `run_cli` gives the
/// CLI's: each case with its heading written out, sorted, or the reason the file is unreadable.
fn decide(state: &Value) -> Value {
  let text = render(state, Mutant::None).join("\n") + "\n";
  let require_heading = state["current"]["requireHeading"].as_bool().unwrap();
  match read_scala_cases(&text, require_heading, StepsPerCharacter::LEDGER) {
    | ScalaCases::Read(read) => {
      let mut cases: Vec<Value> =
        read.cases.iter().map(|(heading, name)| json!([heading.map(|i| read.headings[i].clone()), name])).collect();
      cases.sort_by_key(Value::to_string);
      json!({ "cases": cases, "unreadable": null })
    },
    | ScalaCases::Unreadable(reason) => json!({ "cases": null, "unreadable": reason }),
  }
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/ledger_scala_cases_read.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 18);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    // The domain decides first, on the file as the trace describes it; the CLI then reads the file
    // the mutant wrote.
    let (decided, intended) = (decide(state), expected(state, &render(state, Mutant::None)));
    for field in ["unreadable", "cases"] {
      if decided[field] != intended[field] {
        let (expected, actual) = (intended[field].to_string(), decided[field].to_string());
        return Err(Divergence { step, action, field: "domain", expected, actual });
      }
    }
    let lines = render(state, mutant);
    let file = env::temp_dir().join(format!("ledger-scala-cases-read-{}-{}-{step}.scala", id(), mutant as u8));
    fs::write(&file, lines.join("\n") + "\n").unwrap();
    let (actual, printed) = run_cli(&file, state["current"]["requireHeading"].as_bool().unwrap());
    let written = fs::metadata(&file).unwrap().len() as usize;
    fs::remove_file(&file).unwrap();
    let expected = expected(state, &lines);
    // The CLI prints each heading once, so what it prints is linear in the file it read.
    if printed > 2 * written + 256 {
      let (expected, actual) = (format!("at most {} bytes", 2 * written + 256), format!("{printed} bytes"));
      return Err(Divergence { step, action, field: "output", expected, actual });
    }
    for field in ["unreadable", "cases"] {
      if actual[field] != expected[field] {
        let (expected, actual) = (expected[field].to_string(), actual[field].to_string());
        return Err(Divergence { step, action, field, expected, actual });
      }
    }
  }
  Ok(())
}

#[test]
fn replays_read_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn unbound_kind_diverges() {
  let divergence = Divergence {
    step:     2,
    action:   "step",
    field:    "cases",
    expected: "[[\"A K must\",\"x\"]]".to_owned(),
    actual:   "[[\"\\\"A \\\" + kind must\",\"x\"]]".to_owned(),
  };
  assert_eq!(replay(Mutant::UnboundKind), Err(divergence));
}

#[test]
fn a_java_original_is_not_read_as_scala() {
  let file = env::temp_dir().join(format!("ledger-scala-cases-read-{}-T.java", id()));
  fs::write(&file, "public class T {\n  @Test\n  public void a() {}\n}\n").unwrap();
  let (actual, _) = run_cli(&file, false);
  fs::remove_file(&file).unwrap();
  assert_eq!(actual, json!({ "headings": null, "cases": null, "unreadable": "not a Scala file" }));
}

#[test]
fn outer_heading_closed_diverges() {
  let divergence = Divergence {
    step:     11,
    action:   "step",
    field:    "unreadable",
    expected: "\"line 3: a nested heading\"".to_owned(),
    actual:   "null".to_owned(),
  };
  assert_eq!(replay(Mutant::OuterHeadingClosed), Err(divergence));
}

#[test]
fn same_heading_differs_diverges() {
  let divergence = Divergence {
    step:     16,
    action:   "step",
    field:    "unreadable",
    expected: "\"a case declared twice\"".to_owned(),
    actual:   "null".to_owned(),
  };
  assert_eq!(replay(Mutant::SameHeadingDiffers), Err(divergence));
}
