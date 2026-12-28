// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/cluster_family_boundary.qnt` on the command
//! `xtask cluster-boundary` (#884).
//!
//! At each step the driver sends one package that declares every dependency of the model to the
//! command, and reads the family and the findings from what it prints. In a negative control the
//! model breaks one rule, and the test names the call and the fields where the command departs.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  io::Write,
  path::Path,
  process::Stdio,
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Map, Value};

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "this spec has no flags or counters, so those readers serve the other replays only")]
mod itf_cache_replay;
use itf_cache_replay::{json_str, replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/boundary/cluster_family_boundary.qnt";
const MAIN: &str = "cluster_family_boundary";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 3] = [("registrationTest", 6), ("directionTest", 7), ("externalTest", 6)];
/// Every package of the model in every table.
const CALLS: usize = 22 * 3;
/// The dependencies of the model. Only `workspace-helper` needs its path to count as a crate of the
/// repository.
const DEPENDENCIES: [&str; 33] = [
  "fraktor-actor-port",
  "fraktor-actor-kernel-domain",
  "fraktor-actor-kernel",
  "fraktor-actor",
  "fraktor-actor-typed",
  "fraktor-remote-kernel",
  "fraktor-remote",
  "fraktor-config-kernel",
  "fraktor-coordination",
  "fraktor-coordination-kernel-domain",
  "fraktor-cluster-kernel-domain",
  "fraktor-cluster-kernel",
  "fraktor-cluster",
  "fraktor-cluster-tools",
  "fraktor-cluster-typed",
  "fraktor-distributed-data-kernel-domain",
  "fraktor-distributed-data-port",
  "fraktor-distributed-data-kernel",
  "fraktor-distributed-data-adaptor-lmdb",
  "fraktor-distributed-data",
  "fraktor-cluster-sharding-kernel-domain",
  "fraktor-cluster-sharding-kernel",
  "fraktor-cluster-sharding",
  "fraktor-cluster-sharding-typed",
  "fraktor-coordination-lease",
  "fraktor-cluster-gossip",
  "fraktor-distributed-data-lmdb",
  "fraktor-persistence-kernel",
  "fraktor-stream-kernel",
  "workspace-helper",
  "parking_lot",
  "tracing",
  "serde",
];

/// The name of a constructor without arguments.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Constructor {
    tag: String,
  }
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

/// A set of names, as quint-connect gives it or as it stands in a cached trace.
fn names<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<BTreeSet<String>, D::Error> {
  #[derive(Deserialize)]
  #[serde(untagged)]
  enum Names {
    Live(BTreeSet<String>),
    Cached {
      #[serde(rename = "#set")]
      set: BTreeSet<String>,
    },
  }
  Names::deserialize(from).map(|(Names::Live(set) | Names::Cached { set })| set)
}

/// What the command answers. The model state also holds the package and the table.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Answer {
  #[serde(deserialize_with = "tag")]
  family:   String,
  #[serde(deserialize_with = "names")]
  wrong:    BTreeSet<String>,
  #[serde(deserialize_with = "names")]
  facades:  BTreeSet<String>,
  #[serde(deserialize_with = "names")]
  external: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  seen: Answer,
}

#[derive(Deserialize)]
struct Finding {
  dependency: usize,
  reason:     String,
}

#[derive(Deserialize)]
struct Judged {
  family:   Option<String>,
  findings: Vec<Finding>,
}

/// Run the real command on one package that declares every dependency in the table `kind`.
fn judge(package: &str, kind: &str) -> Answer {
  let kind = match kind {
    | "Normal" => Value::Null,
    | "Build" => json!("build"),
    | "Dev" => json!("dev"),
    | other => panic!("unknown kind `{other}`"),
  };
  let dependencies: Vec<Value> = DEPENDENCIES
    .iter()
    .map(|name| json!({ "name": name, "kind": kind, "path": (*name == "workspace-helper").then_some("/workspace") }))
    .collect();
  let input = json!([{ "name": package, "dependencies": dependencies }]).to_string();
  let mut command = workflow_verify::xtask_cli();
  command.arg("cluster-boundary").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
  let mut child = command.spawn().unwrap();
  child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "{package}: {}", String::from_utf8_lossy(&output.stderr));
  let [Judged { family, findings }] = serde_json::from_slice(&output.stdout).expect("one verdict for one package");
  let family = match family.as_deref() {
    | None => "NotInFamily",
    | Some("registered") => "Registered",
    | Some("unregistered") => "Unregistered",
    | Some(other) => panic!("{package}: unknown family `{other}`"),
  };
  let mut by_reason: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  for Finding { dependency, reason } in findings {
    let first = by_reason.entry(reason).or_default().insert(DEPENDENCIES[dependency].to_owned());
    assert!(first, "{package}: two findings for {}", DEPENDENCIES[dependency]);
  }
  let mut reported = |reason: &str| by_reason.remove(reason).unwrap_or_default();
  let answer = Answer {
    family:   family.to_owned(),
    wrong:    reported("wrong-direction"),
    facades:  reported("logging-facade"),
    external: reported("external-crate"),
  };
  assert!(by_reason.is_empty(), "{package}: unknown reasons {by_reason:?}");
  answer
}

/// One call of the command: the action, the package, the table, and what the command answered.
#[derive(Clone, Debug)]
struct Call {
  action:  String,
  package: String,
  kind:    String,
  answer:  Answer,
}

struct Replay {
  log: Rc<RefCell<Vec<Call>>>,
}

impl Replay {
  fn call(&mut self, action: &str, package: String, kind: String) -> View {
    let answer = judge(&package, &kind);
    self.log.borrow_mut().push(Call { action: action.to_owned(), package, kind, answer: answer.clone() });
    View { seen: answer }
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
    let package = String::deserialize(pick("package"))?;
    let kind = tag(pick("kind"))?;
    self.call(&step.action_taken, package, kind);
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  let kind = fields.get("kind").ok_or("no argument `kind`")?;
  let kind = tag(kind).map_err(|err| format!("kind: {err}"))?;
  Ok(replay.call(action, json_str(fields, "package")?, kind))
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
        max_samples: Some(60),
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
fn departs(run: &str, action: &str, package: &str) -> Answer {
  let (result, calls) = replay(run);
  let error = result.expect_err("the command must not follow the broken model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{run}: {error}");
  assert_eq!(calls.len(), 2, "{run} must stop at the first call after `init`: {calls:?}");
  assert_eq!((calls[0].action.as_str(), calls[1].action.as_str()), ("Init", action), "{run}");
  assert_eq!((calls[1].package.as_str(), calls[1].kind.as_str()), (package, "Normal"), "{run}");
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
  let judged: BTreeSet<(&str, &str)> = calls.iter().map(|call| (call.package.as_str(), call.kind.as_str())).collect();
  assert_eq!(judged.len(), CALLS, "the walks must judge every package in every table: {judged:?}");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_unregistered_crate_diverges() {
  let answer = departs("mutantUnregisteredPassesTest", "MutantUnregisteredPasses", "fraktor-cluster-gossip");
  assert_eq!(answer.family, "Unregistered", "the command reports the name that the model lets through");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_forbidden_direction_diverges() {
  let answer = departs("mutantToolsUseDistributedDataTest", "MutantToolsUseDistributedData", "fraktor-cluster-tools");
  let edge = "fraktor-distributed-data-kernel";
  assert!(answer.wrong.contains(edge), "the command reports the edge that the model lets through: {answer:?}");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_facade_in_kernel_diverges() {
  let answer = departs("mutantFacadeInKernelTest", "MutantFacadeInKernel", "fraktor-cluster-kernel");
  assert_eq!(answer.facades, BTreeSet::from(["tracing".to_owned()]), "the command reports the logging facade");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_lmdb_crate_diverges() {
  let answer =
    departs("mutantLmdbCrateApprovedTest", "MutantLmdbCrateApproved", "fraktor-distributed-data-adaptor-lmdb");
  let outside = ["serde", "tracing"].map(str::to_owned);
  assert_eq!(answer.external, BTreeSet::from(outside), "the command reports every crate nobody approved");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_persistence_on_cluster_diverges() {
  let answer =
    departs("mutantPersistenceUsesClusterTest", "MutantPersistenceUsesCluster", "fraktor-persistence-kernel");
  assert!(answer.wrong.contains("fraktor-cluster-kernel"), "the command reports the edge into the family: {answer:?}");
}
