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

//! Model-based tests that replay `specs/unsubscriber_turn_order.qnt` traces
//! against the event stream of a system with `pekko.actor.debug.event-stream`
//! on, via `quint-connect`.
//!
//! Each trace gets a system, a recorder of the stream's `Debug` events, and a
//! function reference subscribed on one channel, which the unsubscriber
//! already watches when the trace begins. With the `watchedAtStart` pick the
//! stream is one made for the trace, whose unsubscriber starts the way a
//! system starts its own: it watches the subscribers present at once, with
//! no notice. Without it the stream is the system's, and the subscriber is
//! watched through a Register. The driver drives the executor
//! itself, through the private `executor` field, so that a debug publication
//! can stay open while the subscriber stops:
//!
//! - `registerAgain`: the subscriber subscribes on a second channel, which
//!   posts a Register to the shard boundary.
//! - `take`: the executor runs until the unsubscriber holds the `watching`
//!   publication of that Register.
//! - `targetDies` and `bugTargetDies`: the system stops the subscriber.
//! - `publish`: the system runs until idle, which sends the held publication
//!   and completes it.
//!
//! The compared state is `log`, the unsubscriber's records about the
//! subscriber in the order the recorder received them: `watching`,
//! `unsubscribe` (`..., because it was terminated`), `unsubscribing`
//! (`... from all channels`) and `unwatching`.
//!
//! The negative control replays the spec's broken step, which handles the
//! Terminated at once; the executor holds it behind the Register sent before
//! the death, so the replay stops on `log`.

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStream;
use crate::kernel::executor::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_all_rejected;
use crate::kernel::tests::pick_bool;
use crate::kernel::tests::rejected_as_named_with_start;
use crate::kernel::tests::run_mbt;
use crate::kernel::tests::ChannelBoundary;

use std::io;
const SPEC: &str = "../../crates/actor/bundle/specs/unsubscriber_turn_order.qnt";
const SEED: &str = "0x1429";
const SAMPLES: usize = 40;
const STEPS: usize = 6;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct UnsubscriberTurnOrderState {
  log: Vec<String>,
}

type Records = Arc<spin::Mutex<Vec<String>>>;

struct World {
  system: ActorSystem,
  stream: EventStream,
  subscriber: ActorRef,
  records: Records,
}

impl World {
  fn new(watched_at_start: bool) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
    let mut system = ActorSystem::with_setup("UnsubscriberTurnOrderMbt", Arc::new(ChannelBoundary::new()), setup);
    let stream = if watched_at_start { EventStream::new(system.downgrade(), true) } else { system.event_stream() };
    let subscriber = system.function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});
    let records: Records = Arc::new(spin::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&records);
    let rendered = subscriber.to_string();
    let recorder = system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
      let Some(debug) = message.downcast_ref::<Debug>() else {
        return;
      };
      if let Some(tag) = debug.message().and_then(|text| tag_of(text, &rendered)) {
        recorded.lock().push(String::from(tag));
      }
    });
    assert!(stream.subscribe(Some(recorder), EventClass::of::<Debug>()));
    assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<u8>()));
    if watched_at_start {
      let (unsubscriber, present) = stream.start_unsubscriber_at_system_start();
      Executor::lend(&system.executor, |executor| {
        for watched in &present {
          executor.watch(&unsubscriber, watched);
        }
      });
    }
    system.run_until_idle();
    records.lock().clear();
    Self { system, stream, subscriber, records }
  }
}

/// Names one record the unsubscriber publishes about the subscriber at `path`.
fn tag_of(text: &str, path: &str) -> Option<&'static str> {
  let tags = [
    (format!("watching {path} "), "watching"),
    (format!("unsubscribe {path} "), "unsubscribe"),
    (format!("unsubscribing {path} from all channels"), "unsubscribing"),
    (format!("unwatching {path},"), "unwatching"),
  ];
  tags.into_iter().find(|(prefix, _)| text.starts_with(prefix.as_str())).map(|(_, tag)| tag)
}

#[derive(Default)]
struct UnsubscriberTurnOrderDriver {
  world: Option<World>,
}

impl UnsubscriberTurnOrderDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }

  fn register_again(&mut self) -> Result {
    let world = self.world()?;
    assert!(world.stream.subscribe(Some(world.subscriber.clone()), EventClass::of::<u16>()));
    Ok(())
  }

  fn take(&mut self) -> Result {
    let world = self.world()?;
    // The executor's own drain stops as soon as an unsubscriber debug
    // publication waits, and leaves it unsent.
    Executor::lend(&world.system.executor, |executor| executor.run_until_idle());
    Ok(())
  }

  fn target_dies(&mut self) -> Result {
    let world = self.world()?;
    let subscriber = world.subscriber.clone();
    world.system.stop(&subscriber);
    Ok(())
  }

  fn publish(&mut self) -> Result {
    self.world()?.system.run_until_idle();
    Ok(())
  }
}

impl State<UnsubscriberTurnOrderDriver> for UnsubscriberTurnOrderState {
  fn from_driver(driver: &UnsubscriberTurnOrderDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self { log: world.records.lock().clone() })
  }
}

impl Driver for UnsubscriberTurnOrderDriver {
  type State = UnsubscriberTurnOrderState;

  fn step(&mut self, step: &Step) -> Result {
    if step.nondet_picks.get("watchedAtStart").is_some() {
      self.world = Some(World::new(pick_bool(step, "watchedAtStart")?));
      return Ok(());
    }
    match step.action_taken.as_str() {
      | "registerAgain" => self.register_again(),
      | "take" => self.take(),
      | "targetDies" | "bugTargetDies" => self.target_dies(),
      | "publish" => self.publish(),
      | other => Err(io::Error::other(format!("unexpected unsubscriber turn action `{other}`")).into()),
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unsubscriber_turn_order_matches_quint_spec() {
  run_mbt(
    "unsubscriber_turn_order_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    UnsubscriberTurnOrderDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_handle_the_terminated_at_once() {
  let config = Config {
    test_name: String::from("unsubscriber_turn_order_stepBugImmediateTerminated"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugImmediateTerminated")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named_with_start(
    "stepBugImmediateTerminated",
    UnsubscriberTurnOrderDriver::default(),
    Some("bugTargetDies"),
    |model, rust| model.log != rust.log,
    |step| step.nondet_picks.get("watchedAtStart").is_some(),
    Some(SAMPLES),
    |observed| run_test(observed, config),
  )]);
}
