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

//! Replays the overrides of `persistence_plugin_drop_boundary.qnt` on the real ones (#3974).
//!
//! The kernel replays the plugins of the same model, and the suite of the durable state aggregates the
//! results and the policies of the test kit.

use std::{
  cell::Cell,
  panic::{self, AssertUnwindSafe},
  thread,
};

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_config_kernel::Config as Hocon;
use fraktor_persistence::config::{PersistenceSetupConfigExt, PersistenceSetupOverrides};
use fraktor_persistence_kernel::{
  classic::InternalStashOverflowStrategy,
  extension::{DurableStateStoreSettings, PersistenceSetup, PluginSettings},
  journal::inmem::{InmemJournal, InmemJournalSettings},
};
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::Result as ReplayResult;
use serde::Deserialize;

use super::mbt_support_test::{replay_cached, run_mbt, Mutant, Trace};

const SPEC: &str = "../kernel/specs/boundary/persistence_plugin_drop_boundary.qnt";

/// The runs of the overrides.
const RUNS: [&str; 3] = ["overridesAreUnusedTest", "overridesEndFirstTest", "overridesEndLastTest"];

thread_local! {
  /// Whether the drop of a value panics on this thread.
  static ARMED: Cell<bool> = const { Cell::new(false) };
  /// How many armed values have been dropped.
  static DROPPED: Cell<usize> = const { Cell::new(0) };
  /// How many of them met the panic of another one, which would have ended the process.
  static MET: Cell<usize> = const { Cell::new(0) };
}

/// A value of the user. Its drop panics while this thread is armed. If it meets another panic, it counts that
/// instead of ending the process, so that the replay can tell where the two sides differ.
struct Held;

impl Drop for Held {
  fn drop(&mut self) {
    if !ARMED.get() {
      return;
    }
    DROPPED.set(DROPPED.get() + 1);
    let meets = thread::panicking();
    MET.set(MET.get() + usize::from(meets));
    assert!(meets, "the drop of a value panics (expected)");
  }
}

/// What one drop has shown.
struct Drops {
  values: usize,
  /// The panic of a value has left its drop.
  escaped: bool,
}

/// Runs `end`, in which the drop of every value panics.
fn watch(end: impl FnOnce()) -> Drops {
  DROPPED.set(0);
  MET.set(0);
  ARMED.set(true);
  let ended = panic::catch_unwind(AssertUnwindSafe(end));
  ARMED.set(false);
  Drops { values: DROPPED.get(), escaped: ended.is_err() || MET.get() > 0 }
}

fn journal() -> PluginSettings {
  let held = Held;
  PluginSettings::new(move |_, _| {
    let _: &Held = &held;
    Ok(InmemJournal::props(InmemJournalSettings::new()))
  })
}

fn store() -> DurableStateStoreSettings {
  let held = Held;
  DurableStateStoreSettings::new(move |_, _| {
    let _: &Held = &held;
    Ok(InMemoryDurableStateStore::new())
  })
}

fn overrides() -> PersistenceSetupOverrides {
  PersistenceSetupOverrides::new()
    .with_default_internal_stash_overflow_strategy(InternalStashOverflowStrategy::ReplyTo(Message::new(Held)))
    .with_plugin("first.journal", journal())
    .with_plugin("second.journal", journal())
    .with_durable_state_store("first.state", store())
    .with_durable_state_store("second.state", store())
}

/// The setup that `overrides` and an empty configuration give.
fn setup(overrides: &PersistenceSetupOverrides) -> PersistenceSetup {
  let config = Hocon::parse_str("").expect("an empty configuration");
  PersistenceSetup::from_config_with_overrides(&config, overrides).expect("the setup")
}

/// The owner of the model that this suite has.
#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Overrides,
}

/// What the drops have shown so far. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq)]
struct Seen {
  released: usize,
  escaped: bool,
}

/// The overrides that the test holds, and the setup that shares their values.
#[derive(Default)]
struct User {
  overrides: Option<PersistenceSetupOverrides>,
  setup: Option<PersistenceSetup>,
  seen: Seen,
}

impl User {
  /// Drops `held`, which the test had until now.
  fn let_go<T>(&mut self, held: Option<T>) {
    let held = held.expect("the test holds it");
    let drops = watch(|| drop(held));
    self.seen.released += drops.values;
    self.seen.escaped |= drops.escaped;
  }
}

impl ReplayDriver for User {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Hold" => {
        let owner = step.nondet_pick("owner").expect("the model records the owner");
        let Kind::Overrides = Kind::deserialize(owner.clone())?;
        self.overrides = Some(overrides());
      },
      | "MakeSetup" => self.setup = Some(setup(self.overrides.as_ref().expect("the test holds overrides"))),
      | "LetGo" => {
        let overrides = self.overrides.take();
        self.let_go(overrides);
      },
      | "LetSetupGo" => {
        let setup = self.setup.take();
        self.let_go(setup);
      },
      | "Rest" => {},
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(self.seen)
  }
}

/// A broken model, and where the production code leaves its run.
const MUTANTS: [(Mutant, Divergence); 3] = [
  // The drop lets a panic out, which is what it did before the fix.
  (
    Mutant {
      name: "BugOverridesLetsAPanicOut",
      run: "overridesAreUnusedTest",
      edit: ("released: valuesOf(owner), escaped: false }", "released: valuesOf(owner), escaped: owner == Overrides }"),
      violates: ("panicStaysInsideNow", "letGo"),
    },
    Divergence { step: 2, model: Seen { released: 5, escaped: true }, code: Seen { released: 5, escaped: false } },
  ),
  (
    Mutant {
      name: "BugOverridesTakeTheSetup",
      run: "overridesEndFirstTest",
      edit: ("{ ...state, tenure: SetupAlone }", "{ ...state, tenure: SetupAlone, released: valuesOf(Overrides) }"),
      violates: ("ownerKeepsItsValuesNow", "letGo"),
    },
    Divergence { step: 3, model: Seen { released: 5, escaped: false }, code: Seen { released: 0, escaped: false } },
  ),
  (
    Mutant {
      name: "BugSetupTakesTheOverrides",
      run: "overridesEndLastTest",
      edit: (
        "{ ...state, tenure: Alone(Overrides) }",
        "{ ...state, tenure: Alone(Overrides), released: valuesOf(Overrides) }",
      ),
      violates: ("ownerKeepsItsValuesNow", "letSetupGo"),
    },
    Divergence { step: 3, model: Seen { released: 5, escaped: false }, code: Seen { released: 0, escaped: false } },
  ),
];

/// The first step after which the model and the production code differ, and what each of them has seen.
struct Divergence {
  step: usize,
  model: Seen,
  code: Seen,
}

impl Divergence {
  /// How `ItfRunner` reports it.
  fn report(&self) -> String {
    let Self { step, model, code } = self;
    format!("state invariant failed at step {step} of trace 1:\nspecification: {model:#?}\nimplementation: {code:#?}")
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn overrides_follow_the_model() {
  for run in RUNS {
    assert_eq!(run_mbt(SPEC, &Trace::Run(run), User::default()), Ok(()), "{run}");
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn overrides_reject_each_broken_model() {
  for (mutant, divergence) in &MUTANTS {
    let rejected = run_mbt(SPEC, &Trace::Broken(mutant), User::default());
    assert_eq!(rejected, Err(divergence.report()), "{}", mutant.name);
  }
}

/// The registered traces, which need no Quint.
#[test]
fn overrides_follow_the_cached_runs() {
  for run in RUNS {
    assert_eq!(replay_cached(SPEC, &Trace::Run(run), User::default()), Ok(()), "{run}");
  }
}

#[test]
fn overrides_reject_each_cached_mutant() {
  for (mutant, divergence) in &MUTANTS {
    let rejected = replay_cached(SPEC, &Trace::Broken(mutant), User::default());
    assert_eq!(rejected, Err(divergence.report()), "{}", mutant.name);
  }
}
