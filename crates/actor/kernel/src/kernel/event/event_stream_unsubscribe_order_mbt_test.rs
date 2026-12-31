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

//! Model-based tests that replay `specs/event_stream_unsubscribe_order.qnt`
//! traces against the event stream of a system with
//! `pekko.actor.debug.event-stream` on, via `quint-connect`.
//!
//! Each trace gets a system whose stream has one subscriber on two channels
//! (`u8` for channel 1, `u16` for channel 2) and a recorder of `Debug` events.
//! When the trace's `failing0` pick is true, the stream also has a `Debug`
//! recipient that panics on the `Debug` of a removal of that subscriber; the
//! driver catches the panic the call ends with, as the caller would.
//!
//! - `subscribe(ch)`: `subscribe` on the channel.
//! - `unsubscribeOne(ch)` and `bugUnsubscribeOne(ch)`: `unsubscribe` on the channel.
//! - `unsubscribeAll` and `bugUnsubscribeAll`: `unsubscribe_all`.
//!
//! After each step the system runs until idle. The compared state is read
//! from what the stream does: `subs` is the channels whose event reaches the
//! subscriber when one event of each is published, and `watched` is whether
//! the last of the unsubscriber's `watching` and `unwatching` records for the
//! subscriber is a `watching`.
//!
//! The negative controls replay the spec's broken steps, which skip the
//! unregister when the recipient fails; the stream sends it before the
//! `Debug`, so the replay stops on `watched`.

use alloc::{
  collections::BTreeSet,
  format,
  string::{String, ToString},
  vec::Vec,
};
use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{mpsc, Mutex},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::super::EventStream;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_all_rejected;
use crate::kernel::tests::pick_bool;
use crate::kernel::tests::pick_i64;
use crate::kernel::tests::rejected_as_named_with_start;
use crate::kernel::tests::run_mbt;
use crate::kernel::tests::ChannelBoundary;

use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/event_stream_unsubscribe_order_contract.qnt";
const SEED: &str = "0x1399";
const SAMPLES: usize = 60;
const STEPS: usize = 8;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct EventStreamUnsubscribeOrderState {
  subs: BTreeSet<i64>,
  watched: bool,
  failing: bool,
}

fn channel_of(ch: i64) -> Result<EventClass> {
  match ch {
    | 1 => Ok(EventClass::of::<u8>()),
    | 2 => Ok(EventClass::of::<u16>()),
    | other => Err(io::Error::other(format!("channel `{other}` out of range")).into()),
  }
}

struct World {
  system: ActorSystem,
  stream: EventStream,
  subscriber: ActorRef,
  received: mpsc::Receiver<i64>,
  records: Arc<Mutex<Vec<String>>>,
  failing: bool,
}

impl World {
  fn new(failing: bool) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
    let mut system = ActorSystem::with_setup("EventStreamUnsubscribeOrderMbt", Arc::new(ChannelBoundary::new()), setup);
    let stream = system.event_stream();
    let (received_to, received) = mpsc::channel();
    let subscriber = system.function_ref("subscriber", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<u8>() {
        match received_to.send(1) {
          | Ok(()) | Err(_) => {},
        }
      } else if message.is::<u16>() {
        match received_to.send(2) {
          | Ok(()) | Err(_) => {},
        }
      }
    });
    let records = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&records);
    let recorder = system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
      if let Some(debug) = message.downcast_ref::<Debug>() {
        recorded
          .lock()
          .expect("the records are not poisoned")
          .push(debug.message().expect("a debug event carries a message").to_string());
      }
    });
    let debug_channel = EventClass::of::<Debug>();
    stream.subscribe(Some(recorder), debug_channel);
    if failing {
      let removal = format!("unsubscribing {subscriber} from");
      let failing_recipient = system.function_ref("failingRecipient", move |_: Option<&ActorRef>, message: Message| {
        assert!(
          !message
            .downcast_ref::<Debug>()
            .is_some_and(|debug| debug.message().is_some_and(|text| text.starts_with(&removal))),
          "the Debug recipient fails"
        );
      });
      stream.subscribe(Some(failing_recipient), debug_channel);
    }
    for ch in [1, 2] {
      let channel = channel_of(ch).expect("the channel is in range");
      stream.subscribe(Some(subscriber.clone()), channel);
    }
    system.run_until_idle();
    Self { system, stream, subscriber, received, records, failing }
  }

  fn subs(&self) -> BTreeSet<i64> {
    while self.received.try_recv().is_ok() {}
    self.stream.publish(1_u8);
    self.stream.publish(2_u16);
    self.received.try_iter().collect()
  }

  fn watched(&self) -> bool {
    let watching = format!("watching {} ", self.subscriber);
    let unwatching = format!("unwatching {},", self.subscriber);
    let records = self.records.lock().expect("the records are not poisoned");
    records
      .iter()
      .rev()
      .find_map(|record| {
        if record.starts_with(&watching) {
          Some(true)
        } else if record.starts_with(&unwatching) {
          Some(false)
        } else {
          None
        }
      })
      .unwrap_or(false)
  }

  fn call(&mut self, call: impl FnOnce(&EventStream, ActorRef)) {
    let subscriber = self.subscriber.clone();
    let stream = &self.stream;
    let _ = catch_unwind(AssertUnwindSafe(|| call(stream, subscriber)));
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct EventStreamUnsubscribeOrderDriver {
  world: Option<World>,
}

impl EventStreamUnsubscribeOrderDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no stream before init").into())
  }

  fn subscribe(&mut self, ch: i64) -> Result {
    let channel = channel_of(ch)?;
    self.world()?.call(|stream, subscriber| {
      stream.subscribe(Some(subscriber), channel);
    });
    Ok(())
  }

  fn unsubscribe_one(&mut self, ch: i64) -> Result {
    let channel = channel_of(ch)?;
    self.world()?.call(|stream, subscriber| {
      stream.unsubscribe(Some(subscriber), channel);
    });
    Ok(())
  }

  fn unsubscribe_all(&mut self) -> Result {
    self.world()?.call(|stream, subscriber| {
      stream.unsubscribe_all(Some(subscriber));
    });
    Ok(())
  }
}

impl State<EventStreamUnsubscribeOrderDriver> for EventStreamUnsubscribeOrderState {
  fn from_driver(driver: &EventStreamUnsubscribeOrderDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no stream before init"))?;
    Ok(Self { subs: world.subs(), watched: world.watched(), failing: world.failing })
  }
}

impl ReplayDriver for EventStreamUnsubscribeOrderDriver {
  type State = EventStreamUnsubscribeOrderState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.nondet_pick("failing0").is_some() {
      self.world = Some(World::new(pick_bool(step, "failing0")?));
      return Ok(());
    }
    match step.action_taken() {
      | "subscribe" => self.subscribe(pick_i64(step, "ch")?),
      | "unsubscribeOne" | "bugUnsubscribeOne" => self.unsubscribe_one(pick_i64(step, "ch")?),
      | "unsubscribeAll" | "bugUnsubscribeAll" => self.unsubscribe_all(),
      | other => Err(io::Error::other(format!("unexpected event stream unsubscribe action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EventStreamUnsubscribeOrderDriver {
  type State = EventStreamUnsubscribeOrderState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscribe_order_matches_quint_spec() {
  run_mbt(
    "event_stream_unsubscribe_order_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    EventStreamUnsubscribeOrderDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_publish_the_removal_before_the_unregister() {
  let config = Config {
    test_name: String::from("event_stream_unsubscribe_order_stepBugPublishFirst"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugPublishFirst")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named_with_start(
    "stepBugPublishFirst",
    EventStreamUnsubscribeOrderDriver::default(),
    None,
    |model, rust| model.watched != rust.watched,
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
