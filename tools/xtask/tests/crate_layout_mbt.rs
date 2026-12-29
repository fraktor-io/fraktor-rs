// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/crate_layout_boundary.qnt` on the command `xtask crate-layout`.
//!
//! At each step the driver sends a tree with one crate and the rows of both tables to the command,
//! and reads the verdict, the stale rows and the freeze notice from what it prints. In a negative
//! control the model breaks one rule, and the test names the call and the answer of the command.

use std::{cell::RefCell, collections::BTreeSet, io::Write, path::Path, process::Stdio, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::IgnoredAny, Deserialize, Deserializer};
use serde_json::{json, Map, Value};

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "this spec has no text, flags or counters, so those readers serve the other replays only")]
mod itf_cache_replay;
use itf_cache_replay::{replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/boundary/crate_layout_boundary.qnt";
const MAIN: &str = "crate_layout_boundary";
const SEED: &str = "0x3362";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 3] = [("depthTest", 4), ("nameTest", 5), ("roleTest", 12)];
/// Every path of the model, which the random walks must reach.
const PATHS: usize = 17;

/// Words that are joined by `-`.
type Words = Vec<String>;
type Directories = Vec<Words>;

/// A set, as quint-connect gives it or as it stands in a cached trace.
#[derive(Deserialize)]
#[serde(untagged)]
enum Set<T: Ord> {
  Live(BTreeSet<T>),
  Cached {
    #[serde(rename = "#set")]
    set: BTreeSet<T>,
  },
}

/// A pinned row, as quint-connect gives it or as it stands in a cached trace.
#[derive(Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(untagged)]
enum Row {
  Live(Directories, Words),
  Cached {
    #[serde(rename = "#tup")]
    row: (Directories, Words),
  },
}

fn set<'de, D: Deserializer<'de>, T: Ord + Deserialize<'de>>(from: D) -> std::result::Result<BTreeSet<T>, D::Error> {
  Set::deserialize(from).map(|(Set::Live(set) | Set::Cached { set })| set)
}

fn tree_path(directories: &[Words]) -> String {
  directories.iter().map(|words| words.join("-")).collect::<Vec<_>>().join("/")
}

fn paths<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<BTreeSet<String>, D::Error> {
  set::<D, Directories>(from).map(|paths| paths.iter().map(|path| tree_path(path)).collect())
}

/// A constructor, with the name that `WrongName` holds.
fn verdict<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<(String, Option<String>), D::Error> {
  #[derive(Deserialize)]
  #[serde(untagged)]
  enum Payload {
    Name(Words),
    Unit(IgnoredAny),
  }
  #[derive(Deserialize)]
  struct Constructor {
    tag:   String,
    value: Payload,
  }
  Constructor::deserialize(from).map(|Constructor { tag, value }| match value {
    | Payload::Name(words) if tag == "WrongName" => (tag, Some(words.join("-"))),
    | _ => (tag, None),
  })
}

fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  verdict(from).map(|(tag, _)| tag)
}

/// What the command answers. The model state also holds the tree.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Answer {
  #[serde(deserialize_with = "verdict")]
  verdict:      (String, Option<String>),
  #[serde(rename = "stalePinned", deserialize_with = "paths")]
  stale_pinned: BTreeSet<String>,
  #[serde(rename = "staleFrozen", deserialize_with = "paths")]
  stale_frozen: BTreeSet<String>,
  #[serde(deserialize_with = "tag")]
  notice:       String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  seen: Answer,
}

/// One crate and both tables, in the text that the command reads.
#[derive(Clone, Debug)]
struct Tree {
  path:   String,
  name:   Option<String>,
  pinned: Vec<(String, String)>,
  frozen: BTreeSet<String>,
}

#[derive(Deserialize)]
struct Judged {
  code:     Option<String>,
  expected: Option<String>,
}

#[derive(Deserialize)]
struct Report {
  verdicts:      Vec<Judged>,
  stale_pinned:  BTreeSet<String>,
  stale_frozen:  BTreeSet<String>,
  freeze_notice: String,
}

/// Run the real command on a tree with one crate.
fn judge(tree: &Tree) -> Answer {
  let pinned: Vec<Value> = tree.pinned.iter().map(|(path, name)| json!({ "path": path, "name": name })).collect();
  let input = json!({
    "crates": [{ "path": tree.path, "name": tree.name }],
    "present": [tree.path],
    "pinned": pinned,
    "frozen": tree.frozen,
  });
  let mut command = workflow_verify::xtask_cli();
  command.arg("crate-layout").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
  let mut child = command.spawn().unwrap();
  child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "{tree:?}: {}", String::from_utf8_lossy(&output.stderr));
  let report: Report = serde_json::from_slice(&output.stdout).expect("a report");
  let [Judged { code, expected }] = report.verdicts.as_slice() else { panic!("{tree:?}: one verdict for one crate") };
  let verdict = match code.as_deref() {
    | None => "Accepted",
    | Some("crate-layout") => "WrongDepth",
    | Some("crate-role") => "WrongRole",
    | Some("package-name-mismatch") => "WrongName",
    | Some(other) => panic!("{tree:?}: unknown code `{other}`"),
  };
  let notice = match report.freeze_notice.as_str() {
    | "each-crate" => "EachCrate",
    | "empty-table" => "EmptyTable",
    | other => panic!("{tree:?}: unknown notice `{other}`"),
  };
  Answer {
    verdict:      (verdict.to_owned(), expected.clone()),
    stale_pinned: report.stale_pinned,
    stale_frozen: report.stale_frozen,
    notice:       notice.to_owned(),
  }
}

/// One call of the command: the action, the tree, and what the command answered.
#[derive(Clone, Debug)]
struct Call {
  action: String,
  tree:   Tree,
  answer: Answer,
}

struct Replay {
  log: Rc<RefCell<Vec<Call>>>,
}

impl Replay {
  fn call(&mut self, action: &str, path: &[Words], name: &[String], pinned: BTreeSet<Row>, frozen: BTreeSet<String>) {
    let tree = Tree {
      path: tree_path(path),
      name: (!name.is_empty()).then(|| name.join("-")),
      pinned: pinned
        .into_iter()
        .map(|(Row::Live(path, name) | Row::Cached { row: (path, name) })| (tree_path(&path), name.join("-")))
        .collect(),
      frozen,
    };
    let answer = judge(&tree);
    self.log.borrow_mut().push(Call { action: action.to_owned(), tree, answer });
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    let log = driver.log.borrow();
    Ok(View { seen: log.last().expect("a call before the state").answer.clone() })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).unwrap_or_else(|| panic!("no argument `{name}`")).clone();
    let path = Directories::deserialize(pick("path"))?;
    let name = Words::deserialize(pick("name"))?;
    self.call(&step.action_taken, &path, &name, set(pick("pinned"))?, paths(pick("frozen"))?);
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  let field = |name: &str| fields.get(name).ok_or_else(|| format!("no argument `{name}`"));
  let read = |err: serde_json::Error| format!("{action}: {err}");
  let path = Directories::deserialize(field("path")?).map_err(read)?;
  let name = Words::deserialize(field("name")?).map_err(read)?;
  let pinned = set(field("pinned")?).map_err(read)?;
  let frozen = paths(field("frozen")?).map_err(read)?;
  replay.call(action, &path, &name, pinned, frozen);
  View::from_driver(replay).map_err(|err| format!("{err:#}"))
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str) -> (std::result::Result<(), String>, Vec<Call>) {
  let log = Rc::new(RefCell::new(Vec::new()));
  let mut driver = Replay { log: Rc::clone(&log) };
  let test_name = format!("{MAIN} {name}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = match (ReplayMode::from_env().unwrap(), name) {
    | (ReplayMode::Cache, _) => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| call_json(&mut driver, action, fields))
    },
    | (ReplayMode::Live, "init") => run_test(driver, Config {
      test_name,
      gen_config: RunConfig {
        spec,
        main,
        init: Some("init".into()),
        step: Some("step".into()),
        max_samples: Some(40),
        max_steps: Some(12),
        seed,
      },
    })
    .map_err(|err| format!("{err:#}")),
    | (ReplayMode::Live, _) => run_test(driver, Config {
      test_name,
      gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed },
    })
    .map_err(|err| format!("{err:#}")),
  };
  let calls = log.borrow().clone();
  (result, calls)
}

/// The model breaks one rule in the first call after `init`. The replay must stop there, on the
/// call `action`, and the unchanged command must give the answer that the rule asks for.
fn departs(run: &str, action: &str, path: &str, name: &str) -> Answer {
  let (result, calls) = replay(run);
  let error = result.expect_err("the command must not follow the broken model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{run}: {error}");
  assert_eq!(calls.len(), 2, "{run} must stop at the first call after `init`: {calls:?}");
  assert_eq!((calls[0].action.as_str(), calls[1].action.as_str()), ("Init", action), "{run}");
  assert_eq!((calls[1].tree.path.as_str(), calls[1].tree.name.as_deref()), (path, Some(name)), "{run}");
  calls[1].answer.clone()
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let (result, calls) = replay(run);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(calls.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, calls) = replay("init");
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  let judged: BTreeSet<&str> = calls.iter().map(|call| call.tree.path.as_str()).collect();
  assert_eq!(judged.len(), PATHS, "the walks must judge every path: {judged:?}");
  let verdicts: BTreeSet<&str> = calls.iter().map(|call| call.answer.verdict.0.as_str()).collect();
  assert_eq!(verdicts, BTreeSet::from(["Accepted", "WrongDepth", "WrongRole", "WrongName"]));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_one_level_diverges() {
  let answer =
    departs("mutantOneLevelPassesTest", "MutantOneLevelPasses", "crates/coordination", "fraktor-coordination");
  assert_eq!(answer.verdict, ("WrongDepth".to_owned(), None), "the command rejects the old layout");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_role_outside_the_list_diverges() {
  let answer = departs(
    "mutantOpenRolePassesTest",
    "MutantOpenRolePasses",
    "crates/actor/typed-kernel",
    "fraktor-actor-typed-kernel",
  );
  assert_eq!(answer.verdict, ("WrongRole".to_owned(), None), "the command knows no other role than those of the list");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_frozen_role_of_another_group_diverges() {
  let answer = departs(
    "mutantFreezeCoversTheGroupTest",
    "MutantFreezeCoversTheGroup",
    "crates/stream/kernel-domain",
    "fraktor-stream-kernel-domain",
  );
  assert_eq!(answer.verdict, ("WrongRole".to_owned(), None), "the freeze covers the listed path only");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_unpinned_name_diverges() {
  let answer = departs(
    "mutantPinnedPathKeepsBothNamesTest",
    "MutantPinnedPathKeepsBothNames",
    "crates/actor-testkit/bundle",
    "fraktor-actor-testkit",
  );
  let expected = ("WrongName".to_owned(), Some("fraktor-testkit".to_owned()));
  assert_eq!(answer.verdict, expected, "the command asks for the pinned name");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_other_name_of_frozen_crate_diverges() {
  let answer = departs(
    "mutantFrozenNameIsFreeTest",
    "MutantFrozenNameIsFree",
    "crates/cluster/kernel-domain",
    "fraktor-cluster-domain",
  );
  let expected = ("WrongName".to_owned(), Some("fraktor-cluster-kernel-domain".to_owned()));
  assert_eq!(answer.verdict, expected, "a frozen crate keeps the name of its path");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn keep_stale_row_diverges() {
  let answer =
    departs("mutantStaleRowIsKeptTest", "MutantStaleRowIsKept", "crates/coordination/bundle", "fraktor-coordination");
  let stale = BTreeSet::from(["crates/cluster/kernel-domain".to_owned()]);
  assert_eq!(answer.stale_frozen, stale, "the command reports the row whose crate is gone");
}
