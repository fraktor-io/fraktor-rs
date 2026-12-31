// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/itf-cache-domain/specs/boundary/itf_cache_mutant_guard_boundary.qnt` on the real
//! `xtask itf-cache generate` and `xtask itf-cache verify` commands (#2957).
//!
//! Each step runs the command in a temporary repository, with a stub for Quint alone. The answer is
//! read from the exit status and the message, and the cache from the trace files on disk. A negative
//! control makes the command run without one guard and names the step, the action and the fields at
//! which the replay stops.
#![cfg(unix)]

use std::{
  cell::RefCell, collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::Path, process::Output, rc::Rc,
};

use itf_cache_domain::is_mutant_entry_id;
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Map, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "this spec has neither strings nor counters, the other replays use their readers")]
mod itf_cache_replay;
use itf_cache_replay::{compute_closure_hash, json_bool, replay_cached_entry, sha256_hex, ReplayMode};

const SPEC: &str = "itf-cache-domain/specs/boundary/itf_cache_mutant_guard_boundary.qnt";
const MAIN: &str = "itf_cache_mutant_guard_boundary";
const SEED: &str = "0x2957";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 5] =
  [("refusalTest", 8), ("skipTest", 5), ("stagedTest", 7), ("divergenceTest", 6), ("verifyTest", 10)];

const MODEL: &str = "crates/demo/specs/model.qnt";
const FIRST: &str = "demo/first";
const SECOND: &str = "demo/second";
const MUTANT: &str = "demo/mutant/bug";
/// An ID that the guard does not take for a mutant entry.
const UNMARKED: &str = "demo/plain/bug";
const MODEL_TEXT: &str = "module model {\n  var x: int\n  action init = x' = 0\n  action step = x' = x\n  run \
                          firstTest = init.then(step)\n  run secondTest = init.then(step)\n}\n";
/// `x` is 1 for `firstTest`, 2 for `secondTest` and 100 for a mutated file. The timestamp keeps the
/// bytes of a comment-only copy apart from those of a baseline with the same states.
const STUB_QUINT: &str = r##"#!/bin/sh
set -eu
spec="$2"
case "$*" in *firstTest*) x=1 ;; *) x=2 ;; esac
stamp=1
if grep -q COMMENT_ONLY "$spec"; then stamp=2; fi
if grep -q BUG_ROOT "$spec"; then x=100; fi
while [ "$1" != "--out-itf" ]; do shift; done
printf '{"#meta":{"format":"ITF","timestamp":%s},"states":[{"#meta":{"index":0},"x":%s}]}\n' "$stamp" "$x" \
  > "$(printf '%s' "$2" | sed 's/{seq}/0/')"
"##;

/// A guard that the command under test does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// The mutant entry is not recognised, so the unmutated file overwrites its trace.
  UnmarkedMutant,
  /// `--skip-mutants` is not passed on.
  SkipDropped,
  /// A mutant source equal to the baseline file does not count as unchanged.
  UnchangedSource,
  /// Each baseline is checked and written on its own, not after all of them are staged.
  WrittenOneByOne,
  /// A baseline run does not look at the preserved mutant trace.
  PreservedMutant,
  /// The mutant trace is compared with other states than those of its baselines.
  UncomparedBaseline,
}

/// The name of a constructor without arguments.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Constructor {
    tag: String,
  }
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Cache {
  #[serde(deserialize_with = "tag")]
  first: String,
  #[serde(deserialize_with = "tag")]
  second: String,
  #[serde(deserialize_with = "tag")]
  mutant: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  #[serde(deserialize_with = "tag")]
  answer: String,
  after: Cache,
}

/// What a caller can see. The model state also holds the command and the cache before it.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  seen: Seen,
}

impl View {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    let Seen { answer, after: Cache { first, second, mutant } } = &self.seen;
    BTreeMap::from([
      ("answer", answer.clone()),
      ("first", first.clone()),
      ("second", second.clone()),
      ("mutant", mutant.clone()),
    ])
  }
}

#[derive(Clone, Debug)]
enum Call {
  Init,
  Arrange { first: String, second: String, mutant: String },
  Generate { target: String, source: String, skip: bool },
  Verify,
}

impl Call {
  /// `name` and `flag` read an argument of the action.
  fn of(
    action: &str,
    name: impl Fn(&str) -> std::result::Result<String, String>,
    flag: impl Fn(&str) -> std::result::Result<bool, String>,
  ) -> std::result::Result<Self, String> {
    Ok(match action {
      | "Init" => Self::Init,
      | "ArrangeCache" => Self::Arrange { first: name("first")?, second: name("second")?, mutant: name("mutant")? },
      | "RunGenerate" => Self::Generate { target: name("target")?, source: name("source")?, skip: flag("skip")? },
      | "RunVerify" => Self::Verify,
      | other => return Err(format!("unknown action `{other}`")),
    })
  }
}

/// The temporary repository of one walk.
struct Repo {
  dir: TempDir,
  mutant_id: &'static str,
}

impl Repo {
  fn new(mutant_id: &'static str) -> Self {
    let repo = Self { dir: TempDir::new().expect("create a repository"), mutant_id };
    repo.write(MODEL, MODEL_TEXT);
    repo.write("SameSpec.qnt", MODEL_TEXT);
    repo.write("CommentOnly.qnt", &format!("{MODEL_TEXT}// COMMENT_ONLY\n"));
    repo.write("MutatedSpec.qnt", &format!("{MODEL_TEXT}// BUG_ROOT\n"));
    repo.write("quint-stub", STUB_QUINT);
    fs::set_permissions(repo.path("quint-stub"), fs::Permissions::from_mode(0o755)).expect("mark the stub executable");
    let closure_hash = compute_closure_hash(repo.dir.path(), MODEL).expect("hash the model");
    let entry = |id: &str, test: &str| {
      json!({
        "spec": MODEL, "trace": trace_of(id), "kind": "test", "test": test,
        "qnt_closure_hash": closure_hash, "itf_json_hash": sha256_hex(id.as_bytes()),
      })
    };
    let manifest = json!({
      "schema_version": 1,
      "entries": {
        FIRST: entry(FIRST, "firstTest"),
        SECOND: entry(SECOND, "secondTest"),
        mutant_id: entry(mutant_id, "secondTest"),
      },
    });
    repo.write("itf-cache/manifests/demo.json", &manifest.to_string());
    repo.arrange("FirstStates", "SecondStates", "BugStates");
    repo
  }

  fn path(&self, rel: &str) -> std::path::PathBuf {
    self.dir.path().join(rel)
  }

  fn write(&self, rel: &str, text: &str) {
    let path = self.path(rel);
    fs::create_dir_all(path.parent().expect("a parent directory")).expect("create a directory");
    fs::write(path, text).expect("write a file");
  }

  fn ids(&self) -> [&'static str; 3] {
    [FIRST, SECOND, self.mutant_id]
  }

  fn arrange(&self, first: &str, second: &str, mutant: &str) {
    for (id, trace) in self.ids().into_iter().zip([first, second, mutant]) {
      self.place(id, trace);
    }
  }

  /// Puts a trace file in place and its hash into the manifest. Its bytes differ from entry to
  /// entry, so equal states never show as equal hashes. The broken trace of `FIRST` parses and has
  /// states of no entry, but the manifest holds another hash for it.
  fn place(&self, id: &str, trace: &str) {
    let states = |x: u32| {
      let meta = format!("{{\"format\":\"ITF\",\"description\":\"{id}\"}}");
      format!("{{\"#meta\":{meta},\"states\":[{{\"#meta\":{{\"index\":0}},\"x\":{x}}}]}}\n")
    };
    let text = match trace {
      | "Absent" => {
        if self.path(&trace_of(id)).exists() {
          fs::remove_file(self.path(&trace_of(id))).expect("remove a trace");
        }
        return;
      },
      | "Broken" if id == FIRST => states(999),
      | "Broken" => format!("no JSON for {id}"),
      | "FirstStates" => states(1),
      | "SecondStates" => states(2),
      | "BugStates" => states(100),
      | "OtherStates" => states(999),
      | other => panic!("unknown trace `{other}`"),
    };
    self.write(&trace_of(id), &text);
    let raw = fs::read_to_string(self.path("itf-cache/manifests/demo.json")).expect("read the manifest");
    let mut manifest: Value = serde_json::from_str(&raw).expect("parse the manifest");
    let stale = trace == "Broken" && id == FIRST;
    let hashed = if stale { "the file before an edit" } else { text.as_str() };
    manifest["entries"][id]["itf_json_hash"] = json!(sha256_hex(hashed.as_bytes()));
    self.write("itf-cache/manifests/demo.json", &manifest.to_string());
  }

  /// The model's name for the trace file of `id`.
  fn trace(&self, id: &str) -> String {
    let Ok(text) = fs::read_to_string(self.path(&trace_of(id))) else {
      return "Absent".to_owned();
    };
    let Ok(trace) = serde_json::from_str::<Value>(&text) else {
      return "Broken".to_owned();
    };
    let raw = fs::read_to_string(self.path("itf-cache/manifests/demo.json")).expect("read the manifest");
    let manifest: Value = serde_json::from_str(&raw).expect("parse the manifest");
    if manifest["entries"][id]["itf_json_hash"] != json!(sha256_hex(text.as_bytes())) {
      return "Broken".to_owned();
    }
    match trace["states"][0]["x"].as_u64() {
      | Some(1) => "FirstStates".to_owned(),
      | Some(2) => "SecondStates".to_owned(),
      | Some(100) => "BugStates".to_owned(),
      | other => format!("x = {other:?}"),
    }
  }

  fn cache(&self) -> Cache {
    let [first, second, mutant] = self.ids().map(|id| self.trace(id));
    Cache { first, second, mutant }
  }

  fn run(&self, command: &str, args: &[&str]) -> Output {
    let mut xtask = xtask_cli();
    xtask.args(["itf-cache", command, "--root"]).arg(self.dir.path()).args(args).output().expect("run xtask")
  }

  fn generate(&self, target: &str, source: Option<&str>, skip: bool) -> String {
    let stub = self.path("quint-stub");
    let mut args = vec!["--quint-bin", stub.to_str().expect("a UTF-8 path")];
    if skip {
      args.push("--skip-mutants");
    }
    if let Some(source) = source {
      args.extend(["--mutant-spec", source]);
    }
    args.push(target);
    answer(&self.run("generate", &args), "Generated")
  }
}

/// The model's name for the end of a command. An unknown message is its own answer and matches none.
fn answer(output: &Output, success: &str) -> String {
  if output.status.success() {
    return success.to_owned();
  }
  let stderr = String::from_utf8_lossy(&output.stderr);
  let messages = [
    ("`--skip-mutants` cannot be combined with", "ConflictingFlags"),
    ("requires exactly one target mutant entry", "NeedsOneTarget"),
    ("can only be used with a mutant entry", "UnexpectedSource"),
    ("was selected explicitly by entry ID and cannot be skipped", "ExplicitSkipRefused"),
    ("[MUTANT_REGENERATE_REFUSED] refusing to overwrite", "RegenerateRefused"),
    ("[MUTANT_SPEC_UNCHANGED]", "SourceUnchanged"),
    ("[MUTANT_MATCHES_BASELINE]", "MatchesBaseline"),
    ("[UNVERIFIABLE_BASELINE]", "UnverifiableBaseline"),
    ("[INVALID_TRACE_JSON]", "UnreadableMutant"),
    ("[MISSING_TRACE]", "MissingMutant"),
  ];
  let known = messages.into_iter().find(|(message, _)| stderr.contains(message));
  known.map_or_else(|| stderr.into_owned(), |(_, name)| name.to_owned())
}

fn trace_of(id: &str) -> String {
  format!("itf-cache/traces/{id}.itf.json")
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault: Option<Fault>,
  repo: Repo,
  view: View,
  log: Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let repo = Repo::new(if fault == Some(Fault::UnmarkedMutant) { UNMARKED } else { MUTANT });
    let view = View { seen: Seen { answer: "Idle".to_owned(), after: repo.cache() } };
    Self { fault, repo, view, log: Rc::clone(log) }
  }

  fn call(&mut self, action: &str, call: &Call) -> View {
    let answer = match call {
      | Call::Init => {
        self.repo = Repo::new(self.repo.mutant_id);
        "Idle".to_owned()
      },
      | Call::Arrange { first, second, mutant } => {
        self.repo.arrange(first, second, mutant);
        "Idle".to_owned()
      },
      | Call::Generate { target, source, skip } => self.generate(target, source, *skip),
      | Call::Verify => self.verify(),
    };
    self.view = View { seen: Seen { answer, after: self.repo.cache() } };
    self.log.borrow_mut().push((action.to_owned(), self.view.clone()));
    self.view.clone()
  }

  fn generate(&self, target: &str, source: &str, skip: bool) -> String {
    let repo = &self.repo;
    let id = match target {
      | "SpecPath" => MODEL,
      | "FirstEntry" => FIRST,
      | "MutantEntry" => repo.mutant_id,
      | other => panic!("unknown target `{other}`"),
    };
    let file = format!("{source}.qnt");
    let file = (source != "NoSource").then_some(file.as_str());
    match self.fault {
      | Some(Fault::SkipDropped) => repo.generate(id, file, false),
      | Some(Fault::UnchangedSource) if source == "SameSpec" => repo.generate(id, Some("CommentOnly.qnt"), skip),
      | Some(Fault::WrittenOneByOne) if id == MODEL && skip => {
        let ends = [FIRST, SECOND].map(|id| repo.generate(id, file, skip));
        ends.into_iter().find(|end| end != "Generated").unwrap_or_else(|| "Generated".to_owned())
      },
      | Some(Fault::PreservedMutant) if id != repo.mutant_id => {
        self.with_other_states(&[repo.mutant_id], || repo.generate(id, file, skip))
      },
      | Some(Fault::UncomparedBaseline) if id == repo.mutant_id => {
        self.with_other_states(&[FIRST, SECOND], || repo.generate(id, file, skip))
      },
      | _ => repo.generate(id, file, skip),
    }
  }

  fn verify(&self) -> String {
    let run = || answer(&self.repo.run("verify", &["--entry", self.repo.mutant_id]), "Verified");
    match self.fault {
      | Some(Fault::UncomparedBaseline) => self.with_other_states(&[FIRST, SECOND], run),
      | _ => run(),
    }
  }

  /// Runs a command that finds states of no entry in the trace files of `ids`.
  fn with_other_states(&self, ids: &[&str], run: impl FnOnce() -> String) -> String {
    let traces: Vec<_> = ids.iter().map(|id| self.repo.trace(id)).collect();
    ids.iter().for_each(|id| self.repo.place(id, "OtherStates"));
    let end = run();
    ids.iter().zip(traces).for_each(|(id, trace)| self.repo.place(id, &trace));
    end
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).cloned().ok_or_else(|| format!("no argument `{name}`"));
    let call = Call::of(
      &step.action_taken,
      |name| tag(pick(name)?).map_err(|err| format!("{name}: {err}")),
      |name| bool::deserialize(pick(name)?).map_err(|err| format!("{name}: {err}")),
    );
    self.call(&step.action_taken, &call.unwrap_or_else(|err| panic!("{}: {err}", step.action_taken)));
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  let name = |name: &str| {
    let value = fields.get(name).ok_or_else(|| format!("no argument `{name}`"))?;
    tag(value).map_err(|err| format!("{name}: {err}"))
  };
  let call = Call::of(action, name, |name| json_bool(fields, name))?;
  Ok(replay.call(action, &call))
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (std::result::Result<(), String>, Vec<(String, View)>) {
  let log = Log::default();
  let mut driver = Replay::new(fault, &log);
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = match (ReplayMode::from_env().unwrap(), name) {
    | (ReplayMode::Cache, _) => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| call_json(&mut driver, action, fields))
    },
    | (ReplayMode::Live, "init") => run_test(
      driver,
      Config {
        test_name,
        gen_config: RunConfig {
          spec,
          main,
          init: Some("init".into()),
          step: Some("step".into()),
          max_samples: Some(20),
          max_steps: Some(10),
          seed,
        },
      },
    )
    .map_err(|err| format!("{err:#}")),
    | (ReplayMode::Live, _) => run_test(
      driver,
      Config { test_name, gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed } },
    )
    .map_err(|err| format!("{err:#}")),
  };
  let log = log.borrow().clone();
  (result, log)
}

/// Where a replay stops: the step, the action, and each field as `(name, model, command)`.
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<(&'static str, String, String)>,
}

fn divergence(run: &str, fault: Fault) -> Divergence {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command without the guard must not match the model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{fault:?} on {run}: {error}");
  let step = log.len() - 1;
  let (action, got) = &log[step];
  let got = got.fields();
  let fields = wanted[step].1.fields().into_iter().filter(|(name, value)| got[name] != *value);
  Divergence {
    step,
    action: action.clone(),
    fields: fields.map(|(name, value)| (name, value, got[name].clone())).collect(),
  }
}

fn diverges(step: usize, action: &str, fields: &[(&'static str, &str, &str)]) -> Divergence {
  let fields = fields.iter().map(|(name, model, command)| (*name, (*model).into(), (*command).into())).collect();
  Divergence { step, action: action.into(), fields }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  let mut answers = Vec::new();
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    answers.extend(log.into_iter().map(|(_, view)| view.seen.answer));
  }
  answers.sort_unstable();
  answers.dedup();
  assert_eq!(answers.len(), 13, "an answer is never replayed: {answers:?}");
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert!(log.len() >= 100, "the walks have {} states", log.len());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn overwrite_unmarked_mutant_diverges() {
  assert!(is_mutant_entry_id(MUTANT) && !is_mutant_entry_id(UNMARKED), "the guard goes by the entry ID");
  let fields = [("answer", "RegenerateRefused", "Generated"), ("mutant", "BugStates", "SecondStates")];
  assert_eq!(divergence("refusalTest", Fault::UnmarkedMutant), diverges(1, "RunGenerate", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn drop_skip_mutants_diverges() {
  let fields = [
    ("answer", "Generated", "RegenerateRefused"),
    ("first", "FirstStates", "Absent"),
    ("second", "SecondStates", "Broken"),
  ];
  assert_eq!(divergence("skipTest", Fault::SkipDropped), diverges(2, "RunGenerate", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_unchanged_source_diverges() {
  let fields = [("answer", "SourceUnchanged", "MatchesBaseline")];
  assert_eq!(divergence("refusalTest", Fault::UnchangedSource), diverges(4, "RunGenerate", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn write_before_all_checks_diverges() {
  let fields = [("first", "Absent", "FirstStates")];
  assert_eq!(divergence("stagedTest", Fault::WrittenOneByOne), diverges(2, "RunGenerate", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignore_preserved_mutant_diverges() {
  let fields = [
    ("answer", "MatchesBaseline", "Generated"),
    ("first", "Absent", "FirstStates"),
    ("second", "Absent", "SecondStates"),
  ];
  assert_eq!(divergence("stagedTest", Fault::PreservedMutant), diverges(2, "RunGenerate", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn write_mutant_like_baseline_diverges() {
  let fields = [("answer", "MatchesBaseline", "Generated"), ("mutant", "Absent", "SecondStates")];
  assert_eq!(divergence("divergenceTest", Fault::UncomparedBaseline), diverges(2, "RunGenerate", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn verify_mutant_like_baseline_diverges() {
  let fields = [("answer", "MatchesBaseline", "Verified")];
  assert_eq!(divergence("verifyTest", Fault::UncomparedBaseline), diverges(3, "RunVerify", &fields));
}
