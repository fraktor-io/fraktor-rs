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

//! Model-based tests that replay `specs/debug_subscriber_failure.qnt` traces
//! against a system with autoreceive and lifecycle debug on and a failure
//! catcher, via `quint-connect`.
//!
//! Each trace gets a system with one child actor under a supervisor that
//! resumes a failure whose message names `resume_me` and restarts any other,
//! a function reference that counts the `ActorIdentity` answers, and one
//! that watches the child. When the trace's `failing0` pick is true, the
//! stream also has a subscriber, called on the spot, that panics on each
//! `Debug`, `Warning` and `Error` of the child.
//!
//! - `identify` and `bugIdentify`: the child is sent an `Identify`.
//! - `stop` and `bugStop`: the system stops the child.
//! - `failRestart` and `bugFailRestart`: the child panics with `restart_me`.
//! - `failResume` and `bugFailResume`: the child panics with `resume_me`.
//! - `logDirect` and `bugLogDirectDropped`: the child logs an `Error` through
//!   its context, as an actor's `log.error` does.
//! - `idle`: nothing.
//!
//! After each step the system runs until idle, and a panic that reaches that
//! call sets `escaped`. `identified` is the number of answers counted,
//! `restarts` the number of the child's `post_restart` calls, `running`
//! whether the watcher has not received the child's `Terminated`.
//!
//! The negative controls replay the spec's broken steps. Where the failure
//! escapes, the executor drops it, so the replay stops on `escaped`; where
//! the child's own log failure is dropped, the child is restarted, so the
//! replay stops on `restarts`.

use alloc::{
  format,
  string::{String, ToString},
};
use core::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Mutex,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::logging::Error;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::logging::Warning;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::Directive;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::Identify;
use crate::kernel::actor::Props;
use crate::kernel::actor::Terminated;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_all_rejected;
use crate::kernel::tests::pick_bool;
use crate::kernel::tests::rejected_as_named_with_start;
use crate::kernel::tests::run_mbt;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::UnwindCatcher;

use crate::kernel::actor::supervision::ActorError;
use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/debug_subscriber_failure_contract.qnt";
const SEED: &str = "0x1515";
const SAMPLES: usize = 40;
const STEPS: usize = 6;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct DebugSubscriberFailureState {
  failing: bool,
  running: bool,
  escaped: bool,
  identified: i64,
  restarts: i64,
}

struct Child {
  restarts: Arc<AtomicI64>,
}

impl Actor for Child {
  fn post_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause) -> result::Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    match message.downcast_ref::<&str>() {
      | Some(&"restart_me") => panic!("restart_me"),
      | Some(&"resume_me") => panic!("resume_me"),
      | Some(&"log") => context.log(LogLevel::Error, || String::from("the child logs an error")),
      | _ => {},
    };
    Ok(())
  }
}

struct Supervisor {
  child: Arc<Mutex<Option<ActorRef>>>,
  restarts: Arc<AtomicI64>,
}

impl Actor for Supervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let restarts = Arc::clone(&self.restarts);
    let props = Props::new(move || Child { restarts: Arc::clone(&restarts) });
    let child = context.actor_of(props, "child").expect("the child starts");
    *self.child.lock().expect("the slot is not poisoned") = Some(child);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(1000).with_decider(|_, cause| {
      if cause.message().is_some_and(|message| message.contains("resume_me")) {
        Directive::Resume
      } else {
        Directive::Restart
      }
    })
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

/// Returns whether `message` is a log event of the three levels with `source`.
fn is_log_of(message: &Message, source: &str) -> bool {
  message.downcast_ref::<Debug>().is_some_and(|event| event.log_source() == source)
    || message.downcast_ref::<Warning>().is_some_and(|event| event.log_source() == source)
    || message.downcast_ref::<Error>().is_some_and(|event| event.log_source() == source)
}

struct World {
  system: ActorSystem,
  actor: ActorRef,
  answers: ActorRef,
  identified: Arc<AtomicI64>,
  restarts: Arc<AtomicI64>,
  terminated: Arc<AtomicBool>,
  escaped: bool,
  failing: bool,
}

impl World {
  fn new(failing: bool) -> Self {
    let settings = DebugSettings::defaults().with_autoreceive(true).with_lifecycle(true);
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "DebugSubscriberFailureMbt",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(settings),
      Arc::new(UnwindCatcher),
    );
    system.event_stream().set_log_level(LogLevel::Debug);
    let slot = Arc::new(Mutex::new(None));
    let restarts = Arc::new(AtomicI64::new(0));
    let (child, counted_restarts) = (Arc::clone(&slot), Arc::clone(&restarts));
    system
      .actor_of(Props::new(move || Supervisor { child: Arc::clone(&child), restarts: Arc::clone(&counted_restarts) }));
    system.run_until_idle();
    let actor = slot.lock().expect("the slot is not poisoned").clone().expect("the supervisor started its child");
    let identified = Arc::new(AtomicI64::new(0));
    let counted = Arc::clone(&identified);
    let answers = system.function_ref("answers", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<ActorIdentity>() {
        counted.fetch_add(1, Ordering::SeqCst);
      }
    });
    let terminated = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&terminated);
    let watcher = system.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<Terminated>() {
        seen.store(true, Ordering::SeqCst);
      }
    });
    system.watch(&watcher, &actor);
    system.run_until_idle();
    if failing {
      let source = actor.path().to_string();
      let subscriber = system.function_ref("failingLogSubscriber", move |_: Option<&ActorRef>, message: Message| {
        assert!(!is_log_of(&message, &source), "the log subscriber fails");
      });
      for channel in [EventClass::of::<Debug>(), EventClass::of::<Warning>(), EventClass::of::<Error>()] {
        assert!(system.event_stream().subscribe(Some(subscriber.clone()), channel));
      }
    }
    Self { system, actor, answers, identified, restarts, terminated, escaped: false, failing }
  }

  fn drive(&mut self) {
    let system = &mut self.system;
    if catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err() {
      self.escaped = true;
    }
  }
}

#[derive(Default)]
struct DebugSubscriberFailureDriver {
  world: Option<World>,
}

impl DebugSubscriberFailureDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }

  fn identify(&mut self) -> Result {
    let world = self.world()?;
    world.actor.tell(Identify::new(1_i32), world.answers.clone());
    world.drive();
    Ok(())
  }

  fn tell(&mut self, message: &'static str) -> Result {
    let world = self.world()?;
    world.actor.tell(message, world.answers.clone());
    world.drive();
    Ok(())
  }

  fn stop(&mut self) -> Result {
    let world = self.world()?;
    let actor = world.actor.clone();
    let system = &mut world.system;
    if catch_unwind(AssertUnwindSafe(|| system.stop(&actor))).is_err() {
      world.escaped = true;
    }
    world.drive();
    Ok(())
  }
}

impl State<DebugSubscriberFailureDriver> for DebugSubscriberFailureState {
  fn from_driver(driver: &DebugSubscriberFailureDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self {
      failing: world.failing,
      running: !world.terminated.load(Ordering::SeqCst),
      escaped: world.escaped,
      identified: world.identified.load(Ordering::SeqCst),
      restarts: world.restarts.load(Ordering::SeqCst),
    })
  }
}

impl ReplayDriver for DebugSubscriberFailureDriver {
  type State = DebugSubscriberFailureState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.nondet_pick("failing0").is_some() {
      self.world = Some(World::new(pick_bool(step, "failing0")?));
      return Ok(());
    }
    match step.action_taken() {
      | "identify" | "bugIdentify" => self.identify(),
      | "stop" | "bugStop" => self.stop(),
      | "failRestart" | "bugFailRestart" => self.tell("restart_me"),
      | "failResume" | "bugFailResume" => self.tell("resume_me"),
      | "logDirect" | "bugLogDirectDropped" => self.tell("log"),
      | "idle" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected debug subscriber failure action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DebugSubscriberFailureDriver {
  type State = DebugSubscriberFailureState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn debug_subscriber_failure_matches_quint_spec() {
  run_mbt(
    "debug_subscriber_failure_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    DebugSubscriberFailureDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_where_the_debug_subscriber_failure_escapes() {
  let config = Config {
    test_name: String::from("debug_subscriber_failure_stepBugUncaught"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugUncaught")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named_with_start(
    "stepBugUncaught",
    DebugSubscriberFailureDriver::default(),
    None,
    |model, rust| model.escaped != rust.escaped,
    |step| step.nondet_pick("failing0").is_some(),
    Some(SAMPLES),
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_where_the_actors_own_log_failure_is_dropped() {
  let config = Config {
    test_name: String::from("debug_subscriber_failure_stepBugOverCaught"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugOverCaught")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named_with_start(
    "stepBugOverCaught",
    DebugSubscriberFailureDriver::default(),
    None,
    |model, rust| model.restarts != rust.restarts,
    |step| step.nondet_pick("failing0").is_some(),
    Some(SAMPLES),
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}
