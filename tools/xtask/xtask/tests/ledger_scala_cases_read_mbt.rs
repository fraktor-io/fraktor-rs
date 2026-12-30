// SPDX-License-Identifier: Apache-2.0
//! Replays every file of `specs/ledger_scala_cases_read.qnt` through `xtask ledger-scala-cases
//! read` and through the domain it calls (#1183).
use std::{
  cell::RefCell,
  env, fs,
  path::PathBuf,
  process::{id, Command},
  rc::Rc,
  sync::OnceLock,
};

use ledger_scala_cases_domain::{read_scala_cases, ScalaCases, StepsPerCharacter};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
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

/// A change to the file the CLI reads, never to the model. Each mirrors a reader that lacked one
/// rule: headings resolved against bindings (#153), the nested-heading refusal, one heading index
/// per block, so two blocks with the same text still meet in one case set, and the one wrapper of a
/// case body that is counted.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mutant {
  None,
  /// The binding of `kind` is not a string literal, so a heading built from it stays unresolved.
  UnboundKind,
  /// The outer heading of the nested-heading file closes before the inner one opens.
  OuterHeadingClosed,
  /// The second of the two blocks with the same heading text is headed `"B"` instead.
  SameHeadingDiffers,
  /// The body of the wrapped case is not wrapped in `assertAllStagesStopped` but in another word,
  /// so the reader refuses the line the model reads.
  StagesStoppedRenamed,
  /// The body of the case in another wrapper is wrapped in `assertAllStagesStopped`, so the reader
  /// counts the line the model refuses.
  OtherWrapperCounted,
}

/// `File` of the model.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct File {
  heading:         String,
  case:            String,
  require_heading: bool,
  scenario:        String,
}

/// `Verdict` of the model.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
struct Verdict {
  heading:    String,
  name:       String,
  unreadable: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
struct View {
  index:   usize,
  current: File,
  result:  Verdict,
}

/// The files of the model in its order: heading, case, `--require-heading`, scenario. The state
/// check compares each one with the model's `current`.
const FILES: [(&str, &str, bool, &str); 23] = [
  ("must", "plain", false, ""),
  ("should", "tagged", false, ""),
  ("concat-bound", "within", false, ""),
  ("must", "stages-stopped", false, ""),
  ("should", "tagged-stages-stopped", true, ""),
  ("concat-free", "plain", true, ""),
  ("none", "plain", false, ""),
  ("none", "plain", true, ""),
  ("when", "plain", false, ""),
  ("must", "pending", false, ""),
  ("must", "interpolated", false, ""),
  ("must", "new-setup", false, ""),
  ("must", "other-wrapper", false, ""),
  ("must", "interpolated-stages-stopped", false, ""),
  ("must", "twice", false, ""),
  ("must", "none", false, ""),
  ("none", "none", false, "nested-heading"),
  ("none", "none", false, "closed-heading"),
  ("none", "none", false, "binding-out-of-scope"),
  ("none", "none", false, "triple-binding"),
  ("none", "none", false, "long-heading-many-cases"),
  ("none", "none", false, "same-heading-twice"),
  ("none", "none", true, "outside-before-unread"),
];

fn file_at(index: usize) -> File {
  let (heading, case, require_heading, scenario) = FILES[index];
  File { heading: heading.into(), case: case.into(), require_heading, scenario: scenario.into() }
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

fn case_lines(kind: &str, mutant: Mutant) -> Vec<&'static str> {
  match kind {
    | "stages-stopped" if mutant == Mutant::StagesStoppedRenamed => vec!["\"x\" in assertAllStagesDone {}"],
    | "other-wrapper" if mutant == Mutant::OtherWrapperCounted => vec!["\"x\" in assertAllStagesStopped {}"],
    | "stages-stopped" => vec!["\"x\" in assertAllStagesStopped {}"],
    | "tagged-stages-stopped" => vec!["\"x\" taggedAs T in assertAllStagesStopped {}"],
    | "new-setup" => vec!["\"x\" in new Setup {}"],
    | "other-wrapper" => vec!["\"x\" in withStages {}"],
    | "interpolated-stages-stopped" => vec!["s\"x\" in assertAllStagesStopped {}"],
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

/// The lines of `file`.
fn render(file: &File, mutant: Mutant) -> Vec<String> {
  if !file.scenario.is_empty() {
    return scenario(&file.scenario, mutant);
  }
  let binding = if mutant == Mutant::UnboundKind { "val kind = computeKind()" } else { "val kind = \"K\"" };
  let mut lines = vec!["class S {".to_owned(), format!("  {binding}")];
  let heading = heading_line(&file.heading);
  let indent = if heading.is_some() { "    " } else { "  " };
  if let Some(line) = heading {
    lines.push(format!("  {line}"));
  }
  lines.extend(case_lines(&file.case, mutant).into_iter().map(|c| format!("{indent}{c}")));
  if heading.is_some() {
    lines.push("  }".to_owned());
  }
  lines.push("}".to_owned());
  lines
}

/// What the reader reported for the file of `lines`, in the model's codes. A report the model has
/// no code for is kept as it is, so it agrees with no verdict of the model.
fn verdict(read: &Value, lines: &[String]) -> Verdict {
  let refused = |code: String| Verdict { unreadable: code, ..Verdict::default() };
  if let Some(reason) = read["unreadable"].as_str() {
    return refused(match reason {
      | "no case is declared in the file (inherited or generated cases are not counted)" => "no-case".to_owned(),
      | "a case declared twice" => "declared-twice".to_owned(),
      | "line 3: a case outside a heading block" => "outside-heading".to_owned(),
      | _ => (1..=lines.len())
        .find_map(|n| {
          let unread = format!("line {n}: a declaration this parser does not read: {}", lines[n - 1].trim());
          let nested = format!("line {n}: a nested heading");
          if reason == unread {
            Some(format!("unread-line-{n}"))
          } else {
            (reason == nested).then(|| format!("nested-line-{n}"))
          }
        })
        .unwrap_or_else(|| reason.to_owned()),
    });
  }
  let mut many: Vec<Value> =
    (0..MANY_CASES).map(|i| json!([format!("{} must", long_heading()), format!("x{i}")])).collect();
  many.sort_by_key(Value::to_string);
  if read["cases"] == json!(many) {
    return Verdict { heading: "long".into(), name: "many".into(), ..Verdict::default() };
  }
  match read["cases"].as_array().unwrap().as_slice() {
    | [case] => {
      let heading = match case[0].as_str() {
        | None => "none",
        | Some("\"A \" + other must") => "unresolved",
        | Some("\"A \" + kind must") => "unresolved-kind",
        | Some(text) => text,
      };
      Verdict { heading: heading.into(), name: case[1].as_str().unwrap().into(), ..Verdict::default() }
    },
    | cases => refused(format!("{} cases", cases.len())),
  }
}

/// The domain's reading of the unmutated file, in the form `run_cli` gives the CLI's: each case
/// with its heading written out, sorted, or the reason the file is unreadable.
fn decide(file: &File) -> Value {
  let text = render(file, Mutant::None).join("\n") + "\n";
  match read_scala_cases(&text, file.require_heading, StepsPerCharacter::LEDGER) {
    | ScalaCases::Read(read) => {
      let mut cases: Vec<Value> =
        read.cases.iter().map(|(heading, name)| json!([heading.map(|i| read.headings[i].clone()), name])).collect();
      cases.sort_by_key(Value::to_string);
      json!({ "cases": cases, "unreadable": null })
    },
    | ScalaCases::Unreadable(reason) => json!({ "cases": null, "unreadable": reason }),
  }
}

/// The CLI's verdict on the file the mutant wrote.
fn read_by_cli(index: usize, file: &File, mutant: Mutant) -> Verdict {
  let lines = render(file, mutant);
  let path = env::temp_dir().join(format!("ledger-scala-cases-read-{}-{}-{index}.scala", id(), mutant as u8));
  fs::write(&path, lines.join("\n") + "\n").unwrap();
  let (actual, printed) = run_cli(&path, file.require_heading);
  let written = fs::metadata(&path).unwrap().len() as usize;
  fs::remove_file(&path).unwrap();
  // The CLI prints each heading once, so what it prints is linear in the file it read.
  assert!(printed <= 2 * written + 256, "file {index}: {printed} bytes printed for {written} bytes read");
  verdict(&actual, &lines)
}

struct Replay {
  views:  Rc<RefCell<Vec<View>>>,
  mutant: Mutant,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.views.borrow().last().unwrap().clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, _step: &Step) -> Result<()> {
    let index = self.views.borrow().len();
    let current = file_at(index);
    let result = read_by_cli(index, &current, self.mutant);
    if self.mutant == Mutant::None {
      let decided = verdict(&decide(&current), &render(&current, Mutant::None));
      assert_eq!(decided, result, "file {index}: the domain and the CLI differ");
    }
    self.views.borrow_mut().push(View { index, current, result });
    Ok(())
  }
}

/// Both the package `xtask` and the one at `tools/xtask` run this test, each in its own directory.
fn spec_path() -> String {
  ["specs", "../specs"]
    .map(|dir| format!("{dir}/ledger_scala_cases_read.qnt"))
    .into_iter()
    .find(|path| PathBuf::from(path).is_file())
    .unwrap()
}

/// Replays the one trace the model has: its `step` visits every file in order.
fn replay(mutant: Mutant) -> (Result<()>, Vec<View>) {
  let views = Rc::new(RefCell::new(Vec::new()));
  let result = run_test(Replay { views: Rc::clone(&views), mutant }, Config {
    test_name:  format!("ledger scala cases read {mutant:?}"),
    gen_config: RunConfig {
      spec:        spec_path(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(FILES.len() - 1),
      seed:        "0x1183".into(),
    },
  });
  let views = views.borrow().clone();
  (result, views)
}

/// The file the replay of `mutant` stopped at, and what the CLI reported for it.
fn first_divergence(mutant: Mutant) -> (usize, Verdict) {
  let (result, views) = replay(mutant);
  let error = result.expect_err("the replay must reach the file the mutant changes");
  assert!(error.to_string().contains("State invariant failed"), "{mutant:?} result divergence: {error:#}");
  let last = views.last().unwrap().clone();
  (last.index, last.result)
}

fn read_as(heading: &str) -> Verdict {
  Verdict { heading: heading.into(), name: "x".into(), unreadable: String::new() }
}

#[test]
fn replays_read_trace() {
  let (result, views) = replay(Mutant::None);
  result.unwrap();
  assert_eq!(views.len(), FILES.len());
}

#[test]
fn unbound_kind_diverges() {
  assert_eq!(first_divergence(Mutant::UnboundKind), (2, read_as("unresolved-kind")), "step 2 result, not `A K must`");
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
  assert_eq!(
    first_divergence(Mutant::OuterHeadingClosed),
    (16, read_as("B must")),
    "step 16 result, not `nested-line-3`"
  );
}

#[test]
fn same_heading_differs_diverges() {
  assert_eq!(
    first_divergence(Mutant::SameHeadingDiffers),
    (21, Verdict { unreadable: "2 cases".into(), ..Verdict::default() }),
    "step 21 result, not `declared-twice`"
  );
}

#[test]
fn stages_stopped_renamed_diverges() {
  assert_eq!(
    first_divergence(Mutant::StagesStoppedRenamed),
    (3, Verdict { unreadable: "unread-line-4".into(), ..Verdict::default() }),
    "step 3 result, not the case `x`"
  );
}

#[test]
fn other_wrapper_counted_diverges() {
  assert_eq!(
    first_divergence(Mutant::OtherWrapperCounted),
    (12, read_as("A must")),
    "step 12 result, not `unread-line-4`"
  );
}
