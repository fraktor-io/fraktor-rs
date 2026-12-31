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

//! Replays how threads that ask for one plugin at the same time share it (#2587).

use std::{
  collections::BTreeMap,
  result,
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    extension::ExtensionError,
    setup::ActorSystemSetup,
    Props,
  },
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings},
  extension::{Persistence, PersistenceSetup, PluginSettings},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/impl/persistence_plugins_impl.qnt";

const PLUGIN: &str = "my.plugin";
const CALLERS: [&str; 3] = ["a", "b", "c"];

const IDLE: &str = "idle";
const MAKING_ADAPTERS: &str = "making the adapters";
const AWAITING_ADAPTERS: &str = "awaiting the adapters";
const MAKING_ACTOR: &str = "making the actor";
const AWAITING_ACTOR: &str = "awaiting the actor";
const HAS_ADAPTERS: &str = "has the adapters";
const HAS_ACTOR: &str = "has the actor";
const FAILED: &str = "failed";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Sharing {
  a: String,
  b: String,
  c: String,
  started: usize,
}

/// What a caller reports: that it is in the code of the plugin, or that it is done.
struct Report {
  caller: String,
  phase: &'static str,
  actor: Option<ActorRef>,
}

/// The code of the plugin. It returns when the test says so.
struct Code {
  reports: Sender<Report>,
  verdicts: BTreeMap<&'static str, Mutex<Receiver<bool>>>,
}

impl Code {
  fn run<T>(&self, phase: &'static str, made: T) -> result::Result<T, ExtensionError> {
    let caller = thread::current().name().expect("a caller").to_owned();
    let verdict = self.verdicts[caller.as_str()].lock().expect("one caller at a time");
    drop(self.reports.send(Report { caller, phase, actor: None }));
    // A replay that ends early leaves no verdict.
    if verdict.recv().unwrap_or(false) {
      Ok(made)
    } else {
      Err(ExtensionError::new("TestException", phase))
    }
  }
}

struct Plugins {
  system: ActorSystem,
  reports: Sender<Report>,
  reported: Receiver<Report>,
  verdicts: BTreeMap<&'static str, Sender<bool>>,
  threads: Vec<JoinHandle<()>>,
  phases: BTreeMap<String, &'static str>,
  wants_actor: BTreeMap<String, bool>,
  started: usize,
  actor: Option<ActorRef>,
}

impl Plugins {
  fn new() -> Self {
    let (reports, reported) = channel();
    let (mut verdicts, mut awaited) = (BTreeMap::new(), BTreeMap::new());
    for caller in CALLERS {
      let (verdict, wait) = channel();
      verdicts.insert(caller, verdict);
      awaited.insert(caller, Mutex::new(wait));
    }
    let code = Arc::new(Code { reports: reports.clone(), verdicts: awaited });
    let making_actor = Arc::clone(&code);
    let adapters =
      EventAdapterSettings::new().with_adapter("gated", move |_| code.run(MAKING_ADAPTERS, EventAdapter::identity()));
    let plugin =
      PluginSettings::new(move |_, _| making_actor.run(MAKING_ACTOR, Props::empty())).with_event_adapters(adapters);
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(PersistenceSetup::new().with_plugin(PLUGIN, plugin));
    let system = ActorSystem::with_setup("SharedPlugin", KernelArc::new(ChannelBoundary::new()), setup);
    Self {
      system,
      reports,
      reported,
      verdicts,
      threads: Vec::new(),
      phases: CALLERS.map(|caller| (caller.to_owned(), IDLE)).into(),
      wants_actor: BTreeMap::new(),
      started: 0,
      actor: None,
    }
  }

  fn is_any(&self, phase: &str) -> bool {
    self.phases.values().any(|current| *current == phase)
  }

  /// Takes the next report, which has to come within `limit`.
  fn report_within(&mut self, limit: Duration) -> result::Result<String, RecvTimeoutError> {
    let Report { caller, phase, actor } = self.reported.recv_timeout(TestTimeFactor::from_env().dilated(limit))?;
    if let Some(actor) = actor {
      assert_eq!(*self.actor.get_or_insert_with(|| actor.clone()), actor, "{caller} has the one actor");
    }
    self.phases.insert(caller.clone(), phase);
    Ok(caller)
  }

  fn await_reports_of(&mut self, mut callers: Vec<String>) {
    while !callers.is_empty() {
      let caller = self
        .report_within(Duration::from_secs(5))
        .unwrap_or_else(|_| panic!("{callers:?} go on, but the callers are {:?}", self.phases));
      callers.retain(|awaited| *awaited != caller);
    }
  }

  fn ask(&mut self, caller: String, wants_actor: bool) {
    let waits_for = if self.is_any(MAKING_ADAPTERS) {
      Some(AWAITING_ADAPTERS)
    } else {
      (wants_actor && self.is_any(MAKING_ACTOR)).then_some(AWAITING_ACTOR)
    };
    self.wants_actor.insert(caller.clone(), wants_actor);
    let (system, reports) = (self.system.downgrade(), self.reports.clone());
    let asking = thread::Builder::new().name(caller.clone());
    let asking = asking.spawn(move || {
      let (phase, actor) = ask_for_plugin(&system, wants_actor);
      let caller = thread::current().name().expect("a caller").to_owned();
      drop(reports.send(Report { caller, phase, actor }));
    });
    self.threads.push(asking.expect("the thread starts"));
    match waits_for {
      // Nothing tells that a thread waits, except that it does not go on.
      | Some(phase) => {
        if self.report_within(Duration::from_millis(100)).is_err() {
          self.phases.insert(caller, phase);
        }
      },
      | None => self.await_reports_of(vec![caller]),
    }
  }

  fn finish(&mut self, caller: &str, succeeds: bool) {
    let making = self.phases[caller];
    self.verdicts[caller].send(succeeds).expect("the caller waits for its verdict");
    self.started += usize::from(making == MAKING_ACTOR && succeeds);
    let awaiting = if making == MAKING_ADAPTERS { AWAITING_ADAPTERS } else { AWAITING_ACTOR };
    let waited = self.phases.iter().filter(|(_, phase)| **phase == awaiting).map(|(waiting, _)| waiting.clone());
    let going_on: Vec<_> = waited.chain([caller.to_owned()]).collect();
    let racing = going_on.iter().filter(|caller| self.wants_actor[*caller]).count();
    assert!(self.started > 0 || !succeeds || racing <= 1, "{going_on:?} race for the actor");
    self.await_reports_of(going_on);
  }
}

fn ask_for_plugin(system: &WeakActorSystem, wants_actor: bool) -> (&'static str, Option<ActorRef>) {
  let persistence = Persistence::get(system).expect("the extension");
  if wants_actor {
    persistence.journal_for(PLUGIN).map_or((FAILED, None), |actor| (HAS_ACTOR, Some(actor)))
  } else {
    persistence.adapters_for(PLUGIN).map_or((FAILED, None), |_| (HAS_ADAPTERS, None))
  }
}

impl Drop for Plugins {
  fn drop(&mut self) {
    self.verdicts.clear();
    for thread in self.threads.drain(..) {
      drop(thread.join());
    }
  }
}

impl ReplayDriver for Plugins {
  type State = Sharing;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "Ask" => self.ask(pick(step, "caller"), pick::<String>(step, "wants") == "actor"),
      | "Finish" => self.finish(&pick::<String>(step, "caller"), pick(step, "succeeds")),
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let [a, b, c] = CALLERS.map(|caller| self.phases[caller].to_owned());
    Ok(Sharing { a, b, c, started: self.started })
  }
}

impl Driver for Plugins {
  type State = Sharing;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Plugins> for Sharing {
  fn from_driver(plugins: &Plugins) -> Result<Self> {
    plugins.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn callers_share_a_plugin_as_the_model_says() {
  let runs = [
    ("callersShareOneActorTest", 6),
    ("lookupStartsNoActorTest", 3),
    ("adaptersStartNoActorTest", 6),
    ("failedActorIsTriedAgainTest", 7),
    ("failedAdaptersAreKeptTest", 5),
  ];
  replay_mbt(SPEC, &runs, Plugins::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn shared_plugins_leave_each_broken_model_where_it_differs() {
  let mutants = [
    Mutant {
      name: "BugTwoActors",
      run: "callersShareOneActorTest",
      edits: &[("    else if (callersIn(plugin, MAKING_ACTOR) != Set()) AWAITING_ACTOR\n", "")],
      violates: ("oneMakesIt", "finishAdapters"),
      diverges: "callersShareOneActorTest step 4 Ask.c: expected \"making the actor\", got \"awaiting the actor\"",
    },
    Mutant {
      name: "BugStartedByLookup",
      run: "lookupStartsNoActorTest",
      edits: &[("if (plugin.wants.get(caller) == \"adapters\") HAS_ADAPTERS\n    else if", "if")],
      violates: ("adaptersStartNoActor", "finishAdapters"),
      diverges: "lookupStartsNoActorTest step 2 Finish.a: expected \"making the actor\", got \"has the adapters\"",
    },
    Mutant {
      name: "BugAdaptersTriedAgain",
      run: "failedAdaptersAreKeptTest",
      edits: &[("| Broken => FAILED", "| Broken => MAKING_ADAPTERS")],
      violates: ("brokenAdaptersStayBroken", "finishAdapters"),
      diverges: "failedAdaptersAreKeptTest step 3 Finish.a: expected \"making the adapters\", got \"failed\"",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Plugins::new);
}
