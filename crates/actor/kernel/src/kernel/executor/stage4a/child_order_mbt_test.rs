// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Model-based tests that replay `crates/actor/kernel/specs/impl/child_order_impl.qnt`
//! traces against an ordinary all-for-one parent via `quint-connect` (#333).
//!
//! The parent creates b, then a, and supervises them with `all_for_one(1)`
//! and no window. Each model step is one decision of the parent after the same
//! child failed. The driver reads each child's retry history from the parent's
//! table right after the parent's turn, before the children run the system
//! messages it sent; rank 0 is a, 1 is b. `granted` is read from those sends:
//! a Recreate to both is a permitted restart, a Terminate to both a refusal.
//! `round` and the initial `granted` are the driver's own bookkeeping.

use alloc::{collections::BTreeMap, format, rc::Rc, string::String, vec::Vec};
use core::{
  cell::RefCell,
  sync::atomic::{AtomicUsize, Ordering},
};
#[cfg(test)]
use std::env;
#[cfg(test)]
use std::fs;
#[cfg(test)]
use std::io;
#[cfg(test)]
use std::path;
#[cfg(test)]
use std::process;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::{one_restart_for_all, Siblings};
use crate::kernel::tests::{assert_all_rejected, rejected_as_named};
const MAIN: &str = "child_order";
const SEED: &str = "0x333";
// Swaps the name order for the registration order [b, a].
const REVERSED: (&str, &str) = ("if (created[0] < created[1]) created else [created[1], created[0]]", "created");
// Keeps asking the next child after the first refusal.
const EAGER: (&str, &str) = ("if (not(d.granted)) d else {", "{");

#[derive(Clone, Copy, Debug)]
enum Failing {
  A,
  B,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Decision {
  counts: BTreeMap<i64, i64>,
  granted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ChildOrderState {
  round: i64,
  decision: Decision,
}

impl ChildOrderState {
  fn new(round: i64, [a, b]: [u32; 2], granted: bool) -> Self {
    let counts = BTreeMap::from([(0, i64::from(a)), (1, i64::from(b))]);
    Self { round, decision: Decision { counts, granted } }
  }
}

struct ChildOrderDriver {
  failing: Failing,
  siblings: Option<Siblings>,
  observed: ChildOrderState,
  replayed: Rc<RefCell<Vec<ChildOrderState>>>,
}

impl ChildOrderDriver {
  fn new(failing: Failing, replayed: Rc<RefCell<Vec<ChildOrderState>>>) -> Self {
    Self { failing, siblings: None, observed: ChildOrderState::new(0, [0, 0], true), replayed }
  }

  fn init(&mut self) {
    let siblings = Siblings::new(["b", "a"], one_restart_for_all());
    self.observed = ChildOrderState::new(0, siblings.counts(), true);
    self.siblings = Some(siblings);
  }

  fn decide(&mut self) -> Result {
    let siblings = self.siblings.as_mut().ok_or_else(|| io::Error::other("step before init"))?;
    let failed = match self.failing {
      | Failing::A => siblings.a.clone(),
      | Failing::B => siblings.b.clone(),
    };
    let sends = siblings.decide_after_failure(&failed);
    let counts = siblings.counts();
    let recreated = sends.iter().filter(|(_, kind)| *kind == "Recreate").count();
    let terminated = sends.iter().filter(|(_, kind)| *kind == "Terminate").count();
    let granted = match (recreated, terminated) {
      | (2, 0) => true,
      | (0, 2) => false,
      | _ => return Err(io::Error::other(format!("neither a restart nor a stop of both: {sends:?}")).into()),
    };
    siblings.system.run_until_idle();
    let stopped = [&siblings.a, &siblings.b].map(|child| siblings.system.is_actor_terminated(child));
    if stopped != [!granted; 2] {
      return Err(io::Error::other(format!("granted={granted} but terminated (a, b)={stopped:?}")).into());
    }
    self.observed = ChildOrderState::new(self.observed.round + 1, counts, granted);
    Ok(())
  }
}

impl State<ChildOrderDriver> for ChildOrderState {
  fn from_driver(driver: &ChildOrderDriver) -> Result<Self> {
    Ok(driver.observed.clone())
  }
}

impl ReplayDriver for ChildOrderDriver {
  type State = ChildOrderState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.init(),
      | "step" => self.decide()?,
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
    self.replayed.borrow_mut().push(self.observed.clone());
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ChildOrderDriver {
  type State = ChildOrderState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn workspace_root_from(manifest_dir: &path::Path) -> path::PathBuf {
  manifest_dir
    .ancestors()
    .find(|dir| {
      dir.join("Cargo.lock").is_file()
        && dir.join("crates").is_dir()
        && fs::read_to_string(dir.join("Cargo.toml")).is_ok_and(|s| s.contains("[workspace]"))
    })
    .expect("repository root containing Cargo.toml with [workspace], Cargo.lock, and crates/")
    .to_path_buf()
}

fn design_spec() -> path::PathBuf {
  workspace_root_from(path::Path::new(env!("CARGO_MANIFEST_DIR")))
    .join("crates/actor/kernel/specs/impl/child_order_impl.qnt")
}

// The model's whole trace: both permitted at round 1, then a refused first
// and b left untouched at round 2.
fn expected() -> Vec<ChildOrderState> {
  Vec::from([
    ChildOrderState::new(0, [0, 0], true),
    ChildOrderState::new(1, [1, 1], true),
    ChildOrderState::new(2, [2, 1], false),
  ])
}

static NEXT_MUTANT: AtomicUsize = AtomicUsize::new(0);

// A copy of the design model with one substitution. Each call gets a new
// directory, so tests running at the same time never share or remove each
// other's copy. The copy keeps the file name of the design model, by which
// `mbt-trace-evidence` finds the trace of the registered spec.
// Dropping it removes only that directory.
struct Mutant {
  dir: path::PathBuf,
}

impl Mutant {
  fn new(variant: &str, (from, to): (&str, &str)) -> Self {
    let source = fs::read_to_string(design_spec()).expect("the design model is readable");
    assert_eq!(source.matches(from).count(), 1, "the {variant} mutation applies exactly once");
    let call = NEXT_MUTANT.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("fraktor-child-order-{}-{call}-{variant}", process::id()));
    fs::create_dir(&dir).expect("a new directory for this mutant");
    let mutant = Self { dir };
    fs::write(mutant.spec(), source.replacen(from, to, 1)).expect("the mutant is written");
    mutant
  }

  fn spec(&self) -> path::PathBuf {
    self.dir.join("child_order_impl.qnt")
  }
}

impl Drop for Mutant {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

// Replays one trace of `spec` on the real executor and returns quint-connect's
// verdict with every state the driver observed, in order.
fn replay(spec: &path::Path, failing: Failing) -> (Result, Vec<ChildOrderState>) {
  let replayed = Rc::new(RefCell::new(Vec::new()));
  let result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(config(spec, failing)),
      ChildOrderDriver::new(failing, Rc::clone(&replayed)),
    )
  } else {
    run_test(ChildOrderDriver::new(failing, Rc::clone(&replayed)), config(spec, failing))
  };
  let replayed = replayed.take();
  (result, replayed)
}

fn config(spec: &path::Path, failing: Failing) -> Config<RunConfig> {
  Config {
    test_name: format!("child_order {} failing {failing:?}", spec.display()),
    gen_config: RunConfig {
      spec: spec.to_str().expect("a UTF-8 spec path").into(),
      main: Some(String::from(MAIN)),
      init: None,
      step: None,
      max_samples: Some(1),
      max_steps: Some(2),
      seed: String::from(SEED),
    },
  }
}

fn assert_rust_rejects(variant: &str, mutation: (&str, &str), differs: fn(&ChildOrderState, &ChildOrderState) -> bool) {
  let cache_mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache;
  let mutant = (!cache_mode).then(|| Mutant::new(variant, mutation));
  let entry_id = format!("child_order_impl/mutant/{variant}");
  for failing in [Failing::A, Failing::B] {
    // The real executor rejects the mutant's trace on which children it asks
    // (#979).
    let replayed = Rc::new(RefCell::new(Vec::new()));
    assert_all_rejected([rejected_as_named(
      &format!("{variant}, failing {failing:?}"),
      ChildOrderDriver::new(failing, Rc::clone(&replayed)),
      Some("step"),
      differs,
      |observed| {
        if cache_mode {
          ItfRunner::replay_entry(path::Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, observed)
        } else {
          let trace = config(&mutant.as_ref().expect("live mutant").spec(), failing);
          run_test(observed, trace)
        }
      },
    )]);
    let replayed = replayed.take();
    // The run stops at the first diverging state, so three observed states
    // mean that states 0 and 1 matched and the mutant's state 2 did not.
    assert_eq!(replayed, expected(), "{variant}, failing {failing:?}");
  }
}

// quint's exit code, and whether it reported `history` as violated. Exit code
// 1 alone also covers a missing or broken spec.
fn quint_history(spec: &path::Path) -> (Option<i32>, bool) {
  let output = process::Command::new("quint")
    .arg("run")
    .arg(spec)
    .args(["--main", MAIN, "--invariant=history", "--max-steps=2", "--max-samples=1", "--seed=333", "--verbosity=0"])
    .output()
    .expect("quint is on PATH");
  let said = |text: &[u8]| String::from_utf8_lossy(text).contains("Invariant violated");
  (output.status.code(), said(&output.stdout) || said(&output.stderr))
}

// Answers each round with the only state that `history` permits in it, so a
// replay fails at the first cached state that violates `history`.
struct HistoryDriver {
  round: usize,
}

impl ReplayDriver for HistoryDriver {
  type State = ChildOrderState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.round = match step.action_taken() {
      | "init" => 0,
      | "step" => self.round + 1,
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let state = expected().get(self.round).cloned();
    state.ok_or_else(|| io::Error::other(format!("`history` has no round {}", self.round)).into())
  }
}

fn cached_history(entry_id: &str) -> Result {
  ItfRunner::replay_entry(path::Path::new(env!("CARGO_MANIFEST_DIR")), entry_id, HistoryDriver { round: 0 })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn model_history_holds_and_its_order_and_short_circuit_mutants_violate_it() {
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    cached_history("child_order_impl/init").expect("the design model keeps history");
    for variant in ["reversed", "eager"] {
      let error =
        cached_history(&format!("child_order_impl/mutant/{variant}")).expect_err("the mutant violates history");
      let detail = format!("{error:#}");
      assert!(
        detail.contains("state invariant failed at step 2 of trace 1"),
        "the {variant} mutant violates history in round 2: {detail}"
      );
    }
    return;
  }
  assert_eq!(quint_history(&design_spec()), (Some(0), false), "the design model keeps history");
  for (variant, mutation) in [("reversed", REVERSED), ("eager", EAGER)] {
    let mutant = Mutant::new(variant, mutation);
    assert_eq!(quint_history(&mutant.spec()), (Some(1), true), "the {variant} mutant violates history");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_matches_the_model_trace_for_either_failing_child() {
  for failing in [Failing::A, Failing::B] {
    let (result, replayed) = replay(&design_spec(), failing);
    if let Err(error) = result {
      panic!("failing {failing:?}: {error:#}; Rust observed {replayed:?}");
    }
    assert_eq!(replayed, expected(), "failing {failing:?}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_the_trace_that_asks_in_registration_order() {
  assert_rust_rejects("reversed", REVERSED, |model, _| *model == ChildOrderState::new(2, [1, 2], false));
}

#[test]
fn design_spec_resolves_workspace_root_at_any_crate_depth() {
  let root = workspace_root_from(path::Path::new(env!("CARGO_MANIFEST_DIR")));
  assert!(design_spec().is_file(), "design spec missing at {}", design_spec().display());
  assert_eq!(workspace_root_from(&root.join("crates/actor/kernel")), root);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_the_trace_that_asks_past_the_first_refusal() {
  assert_rust_rejects("eager", EAGER, |model, _| *model == ChildOrderState::new(2, [2, 2], false));
}
