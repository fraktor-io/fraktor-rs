// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay of `specs/impl/actor_ref_resolve_caches_impl.qnt` on the caches of a real actor system: callers
//! whose resolutions overlap, end in any order, or resolve again from within a log event (#2803).
//!
//! A path that leads to no actor publishes a debug event while it is resolved. A subscriber holds the
//! calling thread there, so its cache stays in use until the replay lets the caller go on.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  mem::take,
  sync::{
    mpsc::{channel, Sender},
    Arc,
  },
  thread::{self, JoinHandle},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Debug, LogLevel},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
  serialization::{Serialization, SerializationExtension},
};
use fraktor_remote_kernel::kernel::{control::ProtoWriter, serialization::MiscMessageSerializer};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, start_system, Picks, Replayed};

const USER: &str = "pekko://serializers@127.0.0.1:25520/user/";
/// The path whose actor is replaced before every lookup. A cache goes on leading to the actor that it
/// found first, which shows which cache it is.
const REPLACED: &str = "replaced";

thread_local! {
  /// What the subscriber does with the next debug event of this thread.
  static IN_LOG_EVENT: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Reads `ContainerFormats.ActorRef`, whose only field is the path.
fn read(serialization: &Serialization, name: &str) -> ActorRef {
  let mut bytes = ProtoWriter::new();
  bytes.bytes::<1>(format!("{USER}{name}").as_bytes());
  let message = serialization.deserialize(&bytes.finish(), MiscMessageSerializer::DEFAULT_ID, "G");
  message.expect("a reference").downcast_ref::<ActorRef>().expect("a reference").clone()
}

/// A thread in the middle of a resolution.
struct Caller {
  /// Makes the thread look up the replaced path where it is held. Without the sender it goes on.
  looks: Sender<Sender<ActorRef>>,
  thread: JoinHandle<()>,
}

impl Caller {
  /// Returns once the thread is held in the log event of its resolution.
  fn begin(serialization: &Arc<Serialization>) -> Self {
    let (looks, asked) = channel::<Sender<ActorRef>>();
    let (held, is_held) = channel();
    let serialization = Arc::clone(serialization);
    let thread = thread::spawn(move || {
      let inside = Arc::clone(&serialization);
      let in_log_event = move || {
        held.send(()).expect("the replay waits for the caller");
        for answer in asked {
          answer.send(read(&inside, REPLACED)).expect("the replay waits for the answer");
        }
      };
      IN_LOG_EVENT.set(Some(Box::new(in_log_event)));
      assert!(read(&serialization, "nobody").is_empty_local(), "the path leads to no actor");
      assert!(IN_LOG_EVENT.take().is_none(), "the resolution published an event");
    });
    is_held.recv().expect("the resolution publishes an event");
    Self { looks, thread }
  }

  fn look(&self) -> ActorRef {
    let (answer, answered) = channel();
    self.looks.send(answer).expect("the caller is held");
    answered.recv().expect("the caller resolves the path")
  }

  fn finish(self) {
    drop(self.looks);
    self.thread.join().expect("the resolution ends");
  }
}

struct Harness {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  /// The actor that lives at the replaced path.
  living: Option<ActorRef>,
  /// The callers whose resolution has not ended.
  callers: BTreeMap<String, Caller>,
  /// The actors that lookups found, in the order in which they were found first.
  found: Vec<ActorRef>,
  resolved: usize,
}

impl Harness {
  fn new() -> Self {
    let mut system = start_system();
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    let subscriber = system.function_ref("holdsTheCaller", |_, _| {
      if let Some(in_log_event) = IN_LOG_EVENT.take() {
        in_log_event();
      }
    });
    let events = system.event_stream();
    events.set_log_level(LogLevel::Debug);
    events.subscribe(Some(subscriber), EventClass::of::<Debug>());
    system.run_until_idle();
    Self { system, serialization, living: None, callers: BTreeMap::new(), found: Vec::new(), resolved: 0 }
  }

  fn replace(&mut self) {
    if let Some(actor) = self.living.take() {
      self.system.stop(&actor);
      self.system.run_until_idle();
    }
    self.living = Some(self.system.actor_of_named(Props::new(|| Idle), REPLACED).expect("a free name"));
    self.system.run_until_idle();
  }

  fn note(&mut self, actor: ActorRef) {
    if !self.found.contains(&actor) {
      self.found.push(actor.clone());
    }
    self.resolved = self.found.iter().take_while(|found| **found != actor).count() + 1;
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    for (_, caller) in take(&mut self.callers) {
      caller.finish();
    }
    self.system.terminate();
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let caller = || picks.get::<String>("caller");
    match action {
      | init if init.starts_with("init") => *self = Self::new(),
      | "begin" => {
        let begun = self.callers.insert(caller(), Caller::begin(&self.serialization));
        assert!(begun.is_none(), "the caller has ended its last resolution");
      },
      | "finish" => self.callers.remove(&caller()).expect("the caller is held").finish(),
      | "resolve" => {
        self.replace();
        self.note(read(&self.serialization, REPLACED));
      },
      | "resolveInside" => {
        self.replace();
        self.note(self.callers[&caller()].look());
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "resolved": self.resolved })
  }
}

fn config(init: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("actor_ref_resolve_caches {init}"),
    gen_config: RunConfig {
      spec: "specs/impl/actor_ref_resolve_caches_impl.qnt".into(),
      main: Some("actor_ref_resolve_caches_impl".to_owned()),
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(30),
      max_steps: Some(40),
      seed: "0x2803".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_ref_resolve_caches_matches_quint_spec() {
  let (driver, log) = drive("init", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "actor_ref_resolve_caches_impl/init")
  } else {
    run_test(driver, config("init"))
  };
  let actions = ["begin", "finish", "init", "resolve", "resolveInside"].map(str::to_owned).into();
  assert_eq!(log.assert_followed(outcome), actions);
}

/// Every walk below breaks one rule of the pool. Only a lookup of the replaced path shows which cache a
/// caller got, so the walk must part from the code at one, on the actor that it led to.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_ref_resolve_caches_rejects_each_mutant() {
  for init in ["initTakesTheOldest", "initSharesTheCache", "initForgetsTheCache", "initMakesOneForEachOverlap"] {
    let (driver, log) = drive(init, Harness::new());
    let outcome = if is_cache_mode() {
      replay_cached(driver, &format!("actor_ref_resolve_caches_impl/{init}"))
    } else {
      run_test(driver, config(init))
    };
    log.assert_rejected(outcome, &["resolve", "resolveInside"], &["resolved"]);
  }
}
