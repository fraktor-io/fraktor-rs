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

//! Model-based tests that replay `specs/impl/event_stream_unsubscriber_impl.qnt` traces
//! against a real [`EventStream`] and its `/system` [`EventStreamUnsubscriber`]
//! actor via `quint-connect`.
//!
//! Each trace gets a manually driven [`ActorSystem`], three function references
//! as subscribers 0, 1, and 2, an actor of a second system as subscriber 3
//! (`FOREIGN`), and an additional `EventStream` whose unsubscriber has not
//! started yet. Because `EventStreamUnsubscriber` runs as a real actor below
//! `/system`, `post(t)` enqueues `Register` or
//! `UnregisterIfNoMoreSubscribedChannels` directly into the actor's mailbox
//! without running it, and `stop(s)` terminates the subscriber and enqueues
//! `DeathWatchNotification` on the unsubscriber's system queue without running
//! it. `drainMailbox` runs both systems until idle, draining the system queue
//! ahead of normal mailbox messages in exact Pekko order.
//!
//! The compared state at every step is `started` (whether the stream has an
//! unsubscriber), `alive` (queried from each subscriber's owning system),
//! `subscribed` (`bus.has_subscriptions`), and `watched` (`executor.is_watching`
//! on the unsubscriber actor's cell).
//!
//! Negative controls replay broken step actions from a temporary copy of the
//! spec whose `invariant contractKept =` is rewritten to `val contractKept =`
//! so Quint produces the violating trace for Rust to reject on the exact
//! diverging state field.

use alloc::{collections::BTreeSet, format, string::String};
use core::num::NonZeroU32;
use std::{
  env, fs,
  io::{self, ErrorKind},
  path::PathBuf,
  process,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::super::EventStream;
use crate::kernel::{
  actor::actor_path::ActorPath,
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::setup::ActorSystemSetup,
  actor::{
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    Props,
  },
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, pick_bool, pick_i64, rejected_as_named, run_mbt, run_mbt_with_step, ChannelBoundary},
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/event_stream_unsubscriber_impl.qnt";
const CONTRACT_SPEC: &str = "../../crates/actor/bundle/specs/interface/event_stream_unsubscriber_contract.qnt";
const SEED: &str = "0x431";
const SAMPLES: usize = 60;
const STEPS: usize = 16;
const SYSTEM_NAME: &str = "EventStreamUnsubscriberMbt";
const LISTENER: i64 = 0;
const SYSTEM_SUBSCRIBER: i64 = 1;
const FOREIGN: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
  Register,
  Unregister,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct EventStreamUnsubscriberState {
  started: bool,
  alive: BTreeSet<i64>,
  subscribed: BTreeSet<i64>,
  watched: BTreeSet<i64>,
}

struct World {
  system: ActorSystem,
  /// The second system, which owns subscriber 3 (`FOREIGN`).
  other: ActorSystem,
  stream: EventStream,
  /// Subscribers 0, 1, 2, and 3, indexed by id.
  subscribers: [ActorRef; 4],
}

enum StreamTarget {
  Additional,
  System(DeadLetterLogLimit),
}

impl World {
  fn new(target: StreamTarget) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let (mut system, stream, s0, s1) = match target {
      | StreamTarget::Additional => {
        let mut system = ActorSystem::new(SYSTEM_NAME, boundary);
        let stream = EventStream::new(system.downgrade(), false);
        let [s0, s1] =
          [0, 1].map(|s| system.function_ref(&format!("subscriber-{s}"), |_: Option<&ActorRef>, _: Message| {}));
        (system, stream, s0, s1)
      },
      | StreamTarget::System(limit) => {
        let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(limit, None));
        let mut system = ActorSystem::with_setup(SYSTEM_NAME, boundary, setup);
        let stream = system.event_stream();
        let listener_path =
          ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}/system/deadLetterListener")).expect("listener path");
        let listener = system.resolve_actor_ref(&listener_path);
        let subscriber = system.actor_of(Props::empty());
        (system, stream, listener, subscriber)
      },
    };
    let mut other = ActorSystem::new("EventStreamUnsubscriberMbtOther", Arc::new(ChannelBoundary::new()));
    let s2 = system.function_ref("subscriber-2", |_: Option<&ActorRef>, _: Message| {});
    let foreign = other.actor_of(Props::empty());
    let mut world = Self { system, other, stream, subscribers: [s0, s1, s2, foreign] };
    world.settle();
    world
  }

  /// Runs both systems until neither has anything left to do: a watch of
  /// subscriber 3 goes to the second system, and its notice comes back.
  fn settle(&mut self) {
    for _ in 0..3 {
      self.system.run_until_idle();
      self.other.run_until_idle();
    }
    self.system.run_until_idle();
  }

  fn owner(&self, index: usize) -> &ActorSystem {
    if index == FOREIGN {
      &self.other
    } else {
      &self.system
    }
  }

  fn subscriber(&self, s: i64) -> Result<ActorRef> {
    usize::try_from(s)
      .ok()
      .and_then(|index| self.subscribers.get(index).cloned())
      .ok_or_else(|| io::Error::other(format!("unexpected subscriber `{s}`")).into())
  }

  fn unsubscriber(&self) -> Option<ActorRef> {
    self.stream.setup.with(|setup| setup.unsubscriber.clone())
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
    drop(self.other.terminate());
    self.other.run_until_idle();
  }
}

#[derive(Default)]
struct EventStreamUnsubscriberDriver {
  world: Option<World>,
  /// The message each caller thread has not enqueued yet.
  outbox: [Option<(Kind, i64)>; 2],
}

impl EventStreamUnsubscriberDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no stream before init").into())
  }

  fn outbox(&mut self, t: i64) -> Result<&mut Option<(Kind, i64)>> {
    usize::try_from(t - 1)
      .ok()
      .and_then(|index| self.outbox.get_mut(index))
      .ok_or_else(|| io::Error::other(format!("unexpected caller `{t}`")).into())
  }

  fn start_unsubscriber(&mut self) -> Result {
    let world = self.world()?;
    world.stream.start_unsubscriber();
    world.settle();
    Ok(())
  }

  fn start_system(&mut self, step: &dyn StepView) -> Result {
    let limit = if pick_bool(step, "logDeadLetters")? {
      DeadLetterLogLimit::Count(NonZeroU32::MIN)
    } else {
      DeadLetterLogLimit::Off
    };
    self.world = None;
    self.world = Some(World::new(StreamTarget::System(limit)));
    Ok(())
  }

  fn subscribe_on_system_stream(&mut self, step: &dyn StepView) -> Result {
    let world = self.world()?;
    let subscriber = world.subscriber(pick_i64(step, "s")?)?;
    world.stream.subscribe(Some(subscriber), EventClass::of::<i32>());
    world.settle();
    Ok(())
  }

  fn stop_on_system_stream(&mut self, step: &dyn StepView) -> Result {
    let world = self.world()?;
    let subscriber = world.subscriber(pick_i64(step, "s")?)?;
    world.system.stop(&subscriber);
    world.settle();
    Ok(())
  }

  fn change_table(&mut self, step: &dyn StepView, kind: Kind) -> Result {
    let s = pick_i64(step, "s")?;
    let world = self.world()?;
    let subscriber = world.subscriber(s)?;
    match kind {
      | Kind::Register => {
        world.stream.bus.subscribe(Some(subscriber), EventClass::of::<i32>());
      },
      | Kind::Unregister => world.stream.bus.unsubscribe_all(&subscriber),
    }
    *self.outbox(pick_i64(step, "t")?)? = Some((kind, s));
    Ok(())
  }

  fn post(&mut self, t: i64) -> Result {
    let (kind, s) = self.outbox(t)?.take().ok_or_else(|| io::Error::other(format!("caller `{t}` holds nothing")))?;
    let world = self.world()?;
    let subscriber = world.subscriber(s)?;
    match kind {
      | Kind::Register => world.stream.register_with_unsubscriber(&subscriber),
      | Kind::Unregister => world.stream.unregister_if_no_more_subscribed_channels(&subscriber),
    }
    Ok(())
  }

  fn stop_subscriber(&mut self, s: i64) -> Result {
    let world = self.world()?;
    let subscriber = world.subscriber(s)?;
    let index = usize::try_from(s).map_err(|_| io::Error::other(format!("unexpected subscriber `{s}`")))?;
    if index == FOREIGN {
      world.other.stop(&subscriber);
      world.other.run_until_idle();
    } else {
      world.system.stop(&subscriber);
    }
    Ok(())
  }
}

impl State<EventStreamUnsubscriberDriver> for EventStreamUnsubscriberState {
  fn from_driver(driver: &EventStreamUnsubscriberDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no stream before init"))?;
    let unsubscriber = world.unsubscriber();
    let executor = world.system.executor_for_test();
    let mut alive = BTreeSet::new();
    let mut subscribed = BTreeSet::new();
    let mut watched = BTreeSet::new();
    for (index, subscriber) in world.subscribers.iter().enumerate() {
      let id = index as i64;
      if !world.owner(index).is_actor_terminated(subscriber) {
        alive.insert(id);
      }
      if world.stream.bus.has_subscriptions(subscriber) {
        subscribed.insert(id);
      }
      if unsubscriber.as_ref().is_some_and(|unsubscriber| executor.is_watching(unsubscriber, subscriber)) {
        watched.insert(id);
      }
    }
    Ok(Self { started: unsubscriber.is_some(), alive, subscribed, watched })
  }
}

impl ReplayDriver for EventStreamUnsubscriberDriver {
  type State = EventStreamUnsubscriberState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.world = None;
        self.world = Some(World::new(StreamTarget::Additional));
        self.outbox = [None, None];
        Ok(())
      },
      | "listenerSubscribesBeforeStart" => {
        let world = self.world()?;
        let listener = world.subscriber(0)?;
        world.stream.subscribe(Some(listener), EventClass::of::<i32>());
        Ok(())
      },
      | "startUnsubscriber" => self.start_unsubscriber(),
      | "startSystem" => self.start_system(step),
      | "subscribeOnSystemStream" => self.subscribe_on_system_stream(step),
      | "stopOnSystemStream" => self.stop_on_system_stream(step),
      | "subscribe" => self.change_table(step, Kind::Register),
      | "unsubscribe" => self.change_table(step, Kind::Unregister),
      | "post" | "postWatchesImmediatelyBug" => self.post(pick_i64(step, "t")?),
      | "stop" => self.stop_subscriber(pick_i64(step, "s")?),
      | "drainMailbox" | "drainMailboxWith" | "drainOwnedOnlyBug" => {
        self.world()?.settle();
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected unsubscriber action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EventStreamUnsubscriberDriver {
  type State = EventStreamUnsubscriberState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Temporary copy of [`SPEC`] with `invariant contractKept =` rewritten to
/// `val contractKept =` so negative controls can generate traces that break
/// the contract and verify Rust rejects them at the expected diverging state.
struct NegativeControlSpec {
  dir: PathBuf,
  spec_path: PathBuf,
}

impl NegativeControlSpec {
  fn prepare(label: &str) -> Self {
    let base = env::temp_dir();
    let pid = process::id();
    let mut attempt = 0_u32;
    let dir = loop {
      let candidate = base.join(format!("fraktor-unsubscriber-neg-{label}-{pid}-{attempt}"));
      match fs::create_dir(&candidate) {
        | Ok(()) => break candidate,
        | Err(err) if err.kind() == ErrorKind::AlreadyExists => attempt += 1,
        | Err(err) => panic!("create temp dir {}: {err}", candidate.display()),
      }
    };
    let source = fs::read_to_string(SPEC).expect("read unsubscriber spec");
    fs::copy(CONTRACT_SPEC, dir.join("event_stream_unsubscriber_contract.qnt")).expect("copy contract spec");
    let spec_path = dir.join("event_stream_unsubscriber_impl.qnt");
    let relaxed = source
      .replace(
        "../../../bundle/specs/interface/event_stream_unsubscriber_contract",
        "./event_stream_unsubscriber_contract",
      )
      .replace("invariant contractKept =", "val contractKept =");
    fs::write(&spec_path, relaxed).expect("write negative control spec copy");
    Self { dir, spec_path }
  }

  fn path_str(&self) -> String {
    self.spec_path.to_str().expect("UTF-8 temp spec path").into()
  }
}

impl Drop for NegativeControlSpec {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.dir));
  }
}

fn assert_rust_rejects(
  step: &str,
  (samples, steps): (usize, usize),
  at: Option<&str>,
  differs: fn(&EventStreamUnsubscriberState, &EventStreamUnsubscriberState) -> bool,
) {
  let temp = NegativeControlSpec::prepare(step);
  let config = Config {
    test_name: format!("event_stream_unsubscriber_{step}"),
    gen_config: RunConfig {
      spec: temp.path_str(),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(step, EventStreamUnsubscriberDriver::default(), at, differs, |observed| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
    } else {
      run_test(observed, config)
    }
  })]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_matches_quint_spec() {
  run_mbt(
    "event_stream_unsubscriber_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    EventStreamUnsubscriberDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_event_stream_matches_quint_through_subscriber_stop() {
  for step in ["stepSystemStart", "stepSystemStartOff"] {
    run_mbt_with_step(step, SPEC, step, SEED, 1, 3, EventStreamUnsubscriberDriver::default());
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_system_start_without_unsubscriber() {
  assert_rust_rejects("stepBugSystemWithoutUnsubscriber", (1, 1), Some("startSystem"), |model, rust| {
    !model.started
      && rust.started
      && model.subscribed == BTreeSet::from([LISTENER])
      && rust.subscribed == model.subscribed
      && model.watched.is_empty()
      && rust.watched == BTreeSet::from([LISTENER])
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_system_start_without_dead_letter_listener() {
  assert_rust_rejects("stepBugSystemWithoutListener", (1, 1), Some("startSystem"), |model, rust| {
    model.started
      && rust.started
      && !model.alive.contains(&LISTENER)
      && rust.alive.contains(&LISTENER)
      && model.subscribed.is_empty()
      && rust.subscribed == BTreeSet::from([LISTENER])
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_system_stream_keeping_a_stopped_subscriber() {
  assert_rust_rejects("stepBugSystemKeepsStoppedSubscriber", (1, 3), Some("stopOnSystemStream"), |model, rust| {
    model.alive == rust.alive
      && !rust.alive.contains(&SYSTEM_SUBSCRIBER)
      && model.watched == rust.watched
      && model.subscribed == BTreeSet::from([LISTENER, SYSTEM_SUBSCRIBER])
      && rust.subscribed == BTreeSet::from([LISTENER])
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_unwatch_without_the_unregister_recheck() {
  // The real EventStreamUnsubscriber actor rechecks `bus.has_subscriptions` before unwatching.
  // Without the watch the model does not hear that a subscriber has stopped. If it stopped
  // before the drain, only the subscription that it keeps tells the two apart.
  assert_rust_rejects("stepBugNoUnregisterRecheck", (SAMPLES, STEPS), None, |model, rust| {
    let kept: BTreeSet<_> = model.subscribed.difference(&rust.subscribed).collect();
    model.watched != rust.watched
      || (!kept.is_empty()
        && kept.iter().all(|subscriber| !model.alive.contains(subscriber))
        && rust.subscribed.is_subset(&model.subscribed))
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_watch_immediately_on_post() {
  // The real stream enqueues `Register` into the unsubscriber actor's mailbox rather than watching synchronously.
  assert_rust_rejects("stepBugPostWatchesImmediately", (1, 3), Some("postWatchesImmediatelyBug"), |model, rust| {
    model.watched == BTreeSet::from([1]) && rust.watched.is_empty()
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_watch_only_the_subscribers_of_its_own_system() {
  // The real EventStreamUnsubscriber actor watches subscribers of other systems as well.
  assert_rust_rejects("stepBugOwnedOnlyForeignRegister", (1, 4), Some("drainOwnedOnlyBug"), |model, rust| {
    model.watched.is_empty() && rust.watched == BTreeSet::from([FOREIGN as i64])
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_skip_register_watch_when_unsubscribed() {
  // Pekko's EventStreamUnsubscriber watches unconditionally on `Register` (`EventStreamUnsubscriber.scala:28-47`).
  assert_rust_rejects("stepBugRegisterRechecksOnCrossedNotice", (1, 6), Some("drainMailboxWith"), |model, rust| {
    model.watched.is_empty() && rust.watched == BTreeSet::from([1]) && rust.subscribed.is_empty()
  });
}
