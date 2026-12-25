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

//! Replays which adapter a journal finds for an event, and what it does (#2587).

use std::{result::Result as StdResult, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  serialization::setup::SerializationSetup,
};
use fraktor_persistence_kernel::adapter::{
  EventAdapter, EventAdapterSettings, EventAdapters, ReadEventAdapter, WriteEventAdapter,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/impl/event_adapters_impl.qnt";

struct Sample;
struct Precise;
struct Undeclared;

/// Marks what it adapts with the type that it is bound to.
struct Marking(String);

impl WriteEventAdapter for Marking {
  fn manifest(&self, _: &Message) -> StdResult<String, ActorError> {
    Ok(self.0.clone())
  }

  fn to_journal(&self, event: &Message) -> StdResult<Message, ActorError> {
    Ok(event.clone())
  }
}

impl ReadEventAdapter for Marking {
  fn from_journal(&self, _: &Message, _: &str) -> StdResult<Vec<Message>, ActorError> {
    Ok(vec![Message::new(Marked(self.0.clone()))])
  }
}

struct Marked(String);

#[derive(Debug, Default, Deserialize, PartialEq, Serialize)]
struct Adapted {
  written: String,
  read: Vec<String>,
}

struct Journal {
  system: ActorSystem,
  settings: EventAdapterSettings,
  adapters: EventAdapters,
  adapted: Adapted,
}

impl Journal {
  fn new() -> Self {
    let setup = SerializationSetup::new(|cx| {
      let types = cx.types();
      types.register_abstract("Marker");
      types.register::<Sample>("Sample");
      types.register::<Precise>("Precise");
      types.declare_subclass("Sample", "Marker");
      types.declare_subclass("Precise", "Marker");
      Vec::new()
    });
    let boundary = Arc::new(ChannelBoundary::new());
    let system = ActorSystem::with_setup("EventAdapters", boundary, ActorSystemSetup::empty().with_setup(setup));
    let settings = EventAdapterSettings::new();
    let adapters = EventAdapters::new(&system.downgrade(), &settings).expect("an empty table");
    Self { system, settings, adapters, adapted: Adapted::default() }
  }

  fn bind(&mut self, ty: &str, kinds: &[String]) {
    let names: Vec<_> = kinds.iter().map(|kind| format!("{ty} {kind}")).collect();
    let mut settings = self.settings.clone();
    for (name, kind) in names.iter().zip(kinds) {
      let (kind, mark) = (kind.clone(), ty.to_owned());
      settings = settings.with_adapter(name, move |_| {
        let adapter = Marking(mark.clone());
        Ok(match kind.as_str() {
          | "Full" => EventAdapter::new(adapter),
          | "ReadOnly" => EventAdapter::read_only(adapter),
          | "WriteOnly" => EventAdapter::write_only(adapter),
          | other => panic!("unknown kind {other}"),
        })
      });
    }
    let type_name = match ty {
      | "Object" => "java.lang.Object",
      | "Text" => "java.lang.String",
      | declared => declared,
    };
    self.settings = settings.with_binding(type_name, names.iter().map(String::as_str));
    self.adapters = EventAdapters::new(&self.system.downgrade(), &self.settings).expect("complete settings");
    self.adapted = Adapted::default();
  }

  fn look(&mut self, event: &str) {
    let event = match event {
      | "Sample" => Message::new(Sample),
      | "Precise" => Message::new(Precise),
      | "Text" => Message::new(String::from("text")),
      | "Undeclared" => Message::new(Undeclared),
      | other => panic!("unknown event {other}"),
    };
    let adapter = self.adapters.for_event(&event);
    let read = adapter.from_journal(&event, "").expect("the adapter reads");
    let mark = |event: &Message| event.downcast_ref::<Marked>().map_or("as it was".into(), |marked| marked.0.clone());
    self.adapted =
      Adapted { written: adapter.manifest(&event).expect("the adapter writes"), read: read.iter().map(mark).collect() };
  }
}

impl ReplayDriver for Journal {
  type State = Adapted;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "Bind" => self.bind(&pick::<String>(step, "ty"), &pick::<Vec<String>>(step, "kinds")),
      | "Look" => self.look(&pick::<String>(step, "event")),
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let Adapted { written, read } = &self.adapted;
    Ok(Adapted { written: written.clone(), read: read.clone() })
  }
}

impl Driver for Journal {
  type State = Adapted;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Journal> for Adapted {
  fn from_driver(journal: &Journal) -> Result<Self> {
    journal.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_adapters_replay_all_runs() {
  let runs = [("specificWinsTest", 8), ("unboundIsUnchangedTest", 4), ("missingHalfTest", 5), ("severalReadTest", 5)];
  replay_mbt(SPEC, &runs, Journal::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_adapters_reject_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugSupertypeFirst",
      run: "specificWinsTest",
      edits: &[("table.slice(0, at).append(binding).concat(table.slice(at, table.length()))", "table.append(binding)")],
      violates: ("mostSpecificIsFound", "bind"),
      diverges: "specificWinsTest step 4 Look.read: expected [\"Object\"], got [\"Precise\"]",
    },
    Mutant {
      name: "BugSeveralWrite",
      run: "severalReadTest",
      edits: &[("if (binding.kinds.length() == 1 and binding", "if (binding")],
      violates: ("severalOnlyRead", "bind"),
      diverges: "severalReadTest step 3 Look.written: expected \"Text\", got \"\"",
    },
    Mutant {
      name: "BugWriteOnlyLosesTheEvent",
      run: "missingHalfTest",
      edits: &[(
        "events.append(if (kind == \"WriteOnly\") \"as it was\" else binding.ty)",
        "if (kind == \"WriteOnly\") events else events.append(binding.ty)",
      )],
      violates: ("everyAdapterReads", "look"),
      diverges: "missingHalfTest step 4 Look.read: expected [], got [\"as it was\"]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Journal::new);
}
