// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/itf-cache-domain/specs/boundary/itf_cache_layout_boundary.qnt` on the real
//! `xtask itf-cache generate` and `xtask itf-cache verify` commands (#3889).
//!
//! Each step runs the command in a temporary repository, with a stub for Quint alone. The faults
//! are the codes that the command prints, and a manifest file counts as written when the command
//! replaced it. A negative control makes the command run without one guard and names the step, the
//! action and the fields at which the replay stops.
#![cfg(unix)]

use std::{
  cell::RefCell,
  collections::BTreeMap,
  fs,
  os::unix::fs::{MetadataExt, PermissionsExt},
  path::{Path, PathBuf},
  process::Output,
  rc::Rc,
};

use itf_cache_domain::{DEFAULT_MANIFEST_DIR_REL, LEGACY_MANIFEST_REL, TRACE_DIR_REL};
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

const SPEC: &str = "itf-cache-domain/specs/boundary/itf_cache_layout_boundary.qnt";
const MAIN: &str = "itf_cache_layout_boundary";
const SEED: &str = "0x3889";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 4] = [("ownedTest", 5), ("legacyTest", 7), ("foreignTest", 8), ("emptyTest", 10)];

const MODEL: &str = "crates/demo/specs/model.qnt";
const STRAY: &str = "itf-cache/manifests/demo.json.orig";
const STEMS: [&str; 2] = ["demo", "other"];
const STUB_QUINT: &str = r##"#!/bin/sh
set -eu
while [ "$1" != "--out-itf" ]; do shift; done
printf '{"#meta":{"format":"ITF"},"states":[{"#meta":{"index":0},"x":0}]}\n' > "$(printf '%s' "$2" | sed 's/{seq}/0/')"
"##;

/// A guard that the command under test does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// The single manifest of all specs is not looked for.
  LegacyIgnored,
  /// A file with another name in the manifest directory is skipped.
  StrayIgnored,
  /// A manifest file without entries is skipped.
  EmptyIgnored,
  /// An entry counts in whichever file it lies.
  AnyOwner,
  /// A trace file without an entry is not looked for.
  OrphanIgnored,
  /// `generate` writes every manifest file and not only that of the entry.
  EveryFileWritten,
}

/// A constructor, with its argument when it has one.
#[derive(Deserialize)]
struct Constructor {
  tag: String,
  value: Value,
}

/// The name of a constructor without arguments.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

/// The entries of a manifest file: the stem in the ID with the stem in the trace.
type File = Option<BTreeMap<String, String>>;

/// Reads the model's `File` from the ITF value of an argument.
fn file<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<File, D::Error> {
  let read = |value: &Value| Constructor::deserialize(value).map_err(serde::de::Error::custom);
  let file = Constructor::deserialize(from)?;
  if file.tag == "Missing" {
    return Ok(None);
  }
  let mut entries = BTreeMap::new();
  for id in STEMS {
    let slot = read(&file.value[id])?;
    if slot.tag == "TraceIn" {
      entries.insert(id.to_owned(), read(&slot.value)?.tag.to_lowercase());
    }
  }
  Ok(Some(entries))
}

/// What a caller can see. The model state also holds the command and the layout.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  seen: Seen,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  #[serde(deserialize_with = "tag")]
  answer: String,
  faults: BTreeMap<String, bool>,
  wrote_demo: bool,
  wrote_other: bool,
}

/// The codes of the messages, with the names of the model.
const CODES: [(&str, &str); 8] = [
  ("LEGACY_MANIFEST", "legacy"),
  ("STRAY_FILE", "stray"),
  ("NO_MANIFESTS", "noManifests"),
  ("EMPTY_MANIFEST", "empty"),
  ("FOREIGN_ENTRY", "foreignEntry"),
  ("FOREIGN_TRACE", "foreignTrace"),
  ("DUPLICATE_ENTRY", "duplicate"),
  ("ORPHAN_TRACE", "orphan"),
];

impl View {
  fn new(answer: &str, codes: &[String], wrote: [bool; 2]) -> Self {
    let mut faults: BTreeMap<_, _> = CODES.iter().map(|(_, name)| ((*name).to_owned(), false)).collect();
    for code in codes {
      // A code that the model does not know is a field of its own and matches no state.
      let known = CODES.iter().find(|(known, _)| known == code);
      faults.insert(known.map_or_else(|| code.clone(), |(_, name)| (*name).to_owned()), true);
    }
    let [wrote_demo, wrote_other] = wrote;
    Self { seen: Seen { answer: answer.to_owned(), faults, wrote_demo, wrote_other } }
  }

  fn fields(&self) -> BTreeMap<String, String> {
    let Seen { answer, faults, wrote_demo, wrote_other } = &self.seen;
    let mut fields: BTreeMap<_, _> = faults.iter().map(|(name, value)| (name.clone(), value.to_string())).collect();
    fields.insert("answer".to_owned(), answer.clone());
    fields.insert("wroteDemo".to_owned(), wrote_demo.to_string());
    fields.insert("wroteOther".to_owned(), wrote_other.to_string());
    fields
  }
}

#[derive(Clone, Debug)]
enum Call {
  Init,
  Arrange { files: [File; 2], legacy: bool, stray: bool },
  Verify,
  Generate { stem: String },
}

impl Call {
  /// `file_of`, `flag` and `name` read an argument of the action.
  fn of(
    action: &str,
    file_of: impl Fn(&str) -> std::result::Result<File, String>,
    flag: impl Fn(&str) -> std::result::Result<bool, String>,
    name: impl Fn(&str) -> std::result::Result<String, String>,
  ) -> std::result::Result<Self, String> {
    Ok(match action {
      | "Init" => Self::Init,
      | "ArrangeLayout" => {
        Self::Arrange { files: [file_of("demo")?, file_of("other")?], legacy: flag("legacy")?, stray: flag("stray")? }
      },
      | "RunVerify" => Self::Verify,
      | "RunGenerate" => Self::Generate { stem: name("target")?.to_lowercase() },
      | other => return Err(format!("unknown action `{other}`")),
    })
  }
}

fn own_file(stem: &str) -> File {
  Some(BTreeMap::from([(stem.to_owned(), stem.to_owned())]))
}

fn manifest_of(stem: &str) -> String {
  format!("{DEFAULT_MANIFEST_DIR_REL}/{stem}.json")
}

fn trace_of(stem: &str) -> String {
  format!("{TRACE_DIR_REL}/{stem}/one.itf.json")
}

/// The temporary repository of one walk.
struct Repo {
  dir: TempDir,
}

impl Repo {
  fn new() -> Self {
    let repo = Self { dir: TempDir::new().expect("create a repository") };
    repo.write(MODEL, "module model {\n  var x: int\n  action init = x' = 0\n  run oneTest = init\n}\n");
    repo.write("quint-stub", STUB_QUINT);
    fs::set_permissions(repo.path("quint-stub"), fs::Permissions::from_mode(0o755)).expect("mark the stub executable");
    repo.arrange(&STEMS.map(own_file), false, false);
    repo
  }

  fn path(&self, rel: &str) -> PathBuf {
    self.dir.path().join(rel)
  }

  fn write(&self, rel: &str, text: &str) {
    let path = self.path(rel);
    fs::create_dir_all(path.parent().expect("a parent directory")).expect("create a directory");
    fs::write(path, text).expect("write a file");
  }

  /// Puts both traces and the files of a layout in place, with the right hashes in every entry.
  fn arrange(&self, files: &[File; 2], legacy: bool, stray: bool) {
    if self.path("itf-cache").exists() {
      fs::remove_dir_all(self.path("itf-cache")).expect("remove the cache");
    }
    fs::create_dir_all(self.path(DEFAULT_MANIFEST_DIR_REL)).expect("create the manifest directory");
    for stem in STEMS {
      let trace = json!({ "#meta": { "format": "ITF" }, "states": [{ "#meta": { "index": 0 }, "x": stem }] });
      self.write(&trace_of(stem), &trace.to_string());
    }
    for (stem, file) in STEMS.into_iter().zip(files) {
      if let Some(entries) = file {
        self.write(&manifest_of(stem), &self.manifest(entries));
      }
    }
    for (rel, present) in [(LEGACY_MANIFEST_REL, legacy), (STRAY, stray)] {
      if present {
        self.write(rel, &self.manifest(&BTreeMap::from(STEMS.map(|stem| (stem.to_owned(), stem.to_owned())))));
      }
    }
  }

  fn manifest(&self, entries: &BTreeMap<String, String>) -> String {
    let closure_hash = compute_closure_hash(self.dir.path(), MODEL).expect("hash the model");
    let entry = |trace: &str| {
      json!({
        "spec": MODEL, "trace": trace, "kind": "test", "test": "oneTest", "qnt_closure_hash": closure_hash,
        "itf_json_hash": sha256_hex(&fs::read(self.path(trace)).expect("read a trace")),
      })
    };
    let entries: Map<_, _> = entries.iter().map(|(id, trace)| (format!("{id}/one"), entry(&trace_of(trace)))).collect();
    json!({ "schema_version": 1, "entries": entries }).to_string()
  }

  fn run(&self, command: &str, args: &[&str]) -> Output {
    let mut xtask = xtask_cli();
    xtask.args(["itf-cache", command, "--root"]).arg(self.dir.path()).args(args).output().expect("run xtask")
  }

  fn verify(&self) -> View {
    self.observe(|| self.run("verify", &[]))
  }

  fn generate(&self, stems: &[&str]) -> View {
    let stub = self.path("quint-stub");
    let entries: Vec<_> = stems.iter().map(|stem| format!("{stem}/one")).collect();
    let mut args = vec!["--quint-bin", stub.to_str().expect("a UTF-8 path")];
    args.extend(entries.iter().map(String::as_str));
    self.observe(|| self.run("generate", &args))
  }

  /// Runs a command and reads its answer, its codes and the manifest files that it replaced.
  fn observe(&self, run: impl FnOnce() -> Output) -> View {
    let inodes = || STEMS.map(|stem| fs::metadata(self.path(&manifest_of(stem))).ok().map(|file| file.ino()));
    let before = inodes();
    let output = run();
    let after = inodes();
    let stderr = String::from_utf8_lossy(&output.stderr);
    let mut codes: Vec<String> = Vec::new();
    for line in stderr.lines() {
      let line = line.strip_prefix("error: ").unwrap_or(line);
      if let Some((code, _)) = line.strip_prefix('[').and_then(|rest| rest.split_once(']')) {
        codes.push(code.to_owned());
      }
    }
    let answer = if output.status.success() {
      "Accepted"
    } else if stderr.contains("matched neither an entry ID nor") {
      "UnknownTarget"
    } else if codes.is_empty() {
      stderr.as_ref()
    } else {
      "Refused"
    };
    View::new(answer, &codes, [before[0] != after[0], before[1] != after[1]])
  }

  /// Runs `run` while the files `hidden` are away.
  fn without(&self, hidden: &[String], run: impl FnOnce() -> View) -> View {
    let aside = |index: usize| self.path(&format!("aside-{index}"));
    let there: Vec<_> = hidden.iter().filter(|rel| self.path(rel).exists()).enumerate().collect();
    for (index, rel) in &there {
      fs::rename(self.path(rel), aside(*index)).expect("hide a file");
    }
    let view = run();
    for (index, rel) in &there {
      fs::rename(aside(*index), self.path(rel)).expect("restore a file");
    }
    view
  }
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault: Option<Fault>,
  repo: Repo,
  files: [File; 2],
  view: View,
  log: Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let view = View::new("Idle", &[], [false; 2]);
    Self { fault, repo: Repo::new(), files: STEMS.map(own_file), view, log: Rc::clone(log) }
  }

  fn call(&mut self, action: &str, call: &Call) -> View {
    let idle = || View::new("Idle", &[], [false; 2]);
    self.view = match call {
      | Call::Init => {
        self.repo = Repo::new();
        self.files = STEMS.map(own_file);
        idle()
      },
      | Call::Arrange { files, legacy, stray } => {
        self.repo.arrange(files, *legacy, *stray);
        self.files.clone_from(files);
        idle()
      },
      | Call::Verify => self.guarded(|| self.repo.verify()),
      | Call::Generate { stem } => self.guarded(|| match self.fault {
        | Some(Fault::EveryFileWritten) => self.repo.generate(&STEMS),
        | _ => self.repo.generate(&[stem]),
      }),
    };
    self.log.borrow_mut().push((action.to_owned(), self.view.clone()));
    self.view.clone()
  }

  /// Runs a command that does not see what the missing guard would report.
  fn guarded(&self, run: impl FnOnce() -> View) -> View {
    let hidden: Vec<String> = match self.fault {
      | Some(Fault::LegacyIgnored) => vec![LEGACY_MANIFEST_REL.to_owned()],
      | Some(Fault::StrayIgnored) => vec![STRAY.to_owned()],
      | Some(Fault::EmptyIgnored) => {
        let empty = |file: &File| file.as_ref().is_some_and(BTreeMap::is_empty);
        STEMS.into_iter().zip(&self.files).filter(|(_, file)| empty(file)).map(|(stem, _)| manifest_of(stem)).collect()
      },
      | Some(Fault::OrphanIgnored) => {
        let named = |stem: &str| self.files.iter().flatten().flat_map(BTreeMap::values).any(|trace| trace == stem);
        STEMS.into_iter().filter(|stem| !named(stem)).map(trace_of).collect()
      },
      | Some(Fault::AnyOwner) => return self.with_any_owner(run),
      | Some(Fault::EveryFileWritten) | None => Vec::new(),
    };
    self.repo.without(&hidden, run)
  }

  /// Runs a command that finds each entry in the file of its stem, wherever it lay before.
  fn with_any_owner(&self, run: impl FnOnce() -> View) -> View {
    let entries: BTreeMap<_, _> = self.files.iter().flatten().flatten().collect();
    let sorted = STEMS.map(|stem| {
      entries.iter().find(|(id, _)| **id == stem).map(|(id, trace)| BTreeMap::from([((*id).clone(), (*trace).clone())]))
    });
    let place = |files: &[File; 2]| {
      let exists = |rel: &str| self.repo.path(rel).exists();
      self.repo.arrange(files, exists(LEGACY_MANIFEST_REL), exists(STRAY));
    };
    place(&sorted);
    let view = run();
    place(&self.files);
    view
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
      |name| file(pick(name)?).map_err(|err| format!("{name}: {err}")),
      |name| bool::deserialize(pick(name)?).map_err(|err| format!("{name}: {err}")),
      |name| tag(pick(name)?).map_err(|err| format!("{name}: {err}")),
    );
    self.call(&step.action_taken, &call.unwrap_or_else(|err| panic!("{}: {err}", step.action_taken)));
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  let value = |name: &str| fields.get(name).ok_or_else(|| format!("no argument `{name}`"));
  let call = Call::of(
    action,
    |name| file(value(name)?).map_err(|err| format!("{name}: {err}")),
    |name| json_bool(fields, name),
    |name| tag(value(name)?).map_err(|err| format!("{name}: {err}")),
  )?;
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
  fields: Vec<(String, String, String)>,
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
    fields: fields.map(|(name, value)| (name.clone(), value, got[&name].clone())).collect(),
  }
}

fn diverges(step: usize, action: &str, fields: &[(&str, &str, &str)]) -> Divergence {
  let fields = fields.iter().map(|(name, model, command)| ((*name).into(), (*model).into(), (*command).into()));
  Divergence { step, action: action.into(), fields: fields.collect() }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  let mut answers = Vec::new();
  let mut faults = Vec::new();
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    for (_, View { seen }) in log {
      answers.push(seen.answer);
      faults.extend(seen.faults.into_iter().filter(|(_, found)| *found).map(|(name, _)| name));
    }
  }
  for (seen, count) in [(&mut answers, 4), (&mut faults, CODES.len())] {
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), count, "an answer or a fault is never replayed: {seen:?}");
  }
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert!(log.len() >= 100, "the walks have {} states", log.len());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignore_legacy_manifest_diverges() {
  let fields = [("answer", "Refused", "Accepted"), ("legacy", "true", "false")];
  assert_eq!(divergence("legacyTest", Fault::LegacyIgnored), diverges(2, "RunVerify", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignore_stray_file_diverges() {
  let fields = [("answer", "Refused", "Accepted"), ("stray", "true", "false")];
  assert_eq!(divergence("legacyTest", Fault::StrayIgnored), diverges(5, "RunVerify", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_any_owner_diverges() {
  let fields = [("answer", "Refused", "Accepted"), ("foreignEntry", "true", "false")];
  assert_eq!(divergence("foreignTest", Fault::AnyOwner), diverges(2, "RunVerify", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignore_empty_manifest_diverges() {
  let fields = [("empty", "true", "false")];
  assert_eq!(divergence("emptyTest", Fault::EmptyIgnored), diverges(2, "RunVerify", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignore_orphan_trace_diverges() {
  let fields = [("orphan", "true", "false")];
  assert_eq!(divergence("emptyTest", Fault::OrphanIgnored), diverges(2, "RunVerify", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn write_every_manifest_diverges() {
  let fields = [("wroteOther", "false", "true")];
  assert_eq!(divergence("ownedTest", Fault::EveryFileWritten), diverges(2, "RunGenerate", &fields));
}
