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

//! Replays `specs/impl/event_bus_cleanup_impl.qnt` against the actor bus and stream.
//! Checked against Pekko v2.0.0 for subscriber watches and unhandled-message forwarding.
//!
//! The bus has one subscriber in its own system and one in another system
//! (#2830). `FailStopForeign` stops the latter while a listener of the bus's
//! system panics at the debug event of the end. The replay holds the watcher of
//! the bus weakly, so it sees whether anybody else still holds it. Whether the
//! subscriber is watched comes from the tables of the two references, not from
//! the mark in the bus.

use alloc::{format, string::ToString};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::super::{ActorEventBus, Mappings, SharedMappings};
use super::mpsc;
use crate::kernel::{
  actor::actor_ref::{ActorRef, WeakActorRef},
  actor::actor_system::ActorSystem,
  actor::{
    logging::{Debug, Error, LogEvent},
    UnhandledMessage,
  },
  event::{EventClass, EventStream},
  sync::{Arc, Weak},
  tests::{assert_rejects_run_mutants, run_mbt, ChannelBoundary, RunMutant},
};

use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/event_bus_cleanup_impl.qnt";
const SEED: &str = "0x889";
const DROPPED_ACTOR_BUS: &str = "droppedActorBusTest";
const FORWARDER_RELEASES_STREAM: &str = "forwarderReleasesStreamTest";
const DROPPED_BUS_STOPS_WATCHER: &str = "droppedBusStopsWatcherTest";
const UNSUBSCRIBED_FOREIGN_IS_RELEASED: &str = "unsubscribedForeignIsReleasedTest";
const STOPPED_FOREIGN_LEAVES: &str = "stoppedForeignLeavesTest";
const ENDED_HOME_WATCHES_NOBODY: &str = "endedHomeWatchesNobodyTest";
const FAILING_LISTENER_STAYS_AT_HOME: &str = "failingListenerStaysAtHomeTest";

struct ActorBusFixture {
  bus: Option<ActorEventBus<()>>,
  home: ActorSystem,
  other: ActorSystem,
  classifier: ActorRef,
  subscriber: ActorRef,
  foreign: ActorRef,
  mappings: Weak<SharedMappings>,
  watcher: Option<WeakActorRef>,
  /// Makes the listener panic at the end of a subscriber.
  fails: Arc<AtomicBool>,
  failures: mpsc::Receiver<()>,
}

impl ActorBusFixture {
  fn new() -> Self {
    let mut home = ActorSystem::new("ActorBusCleanup", Arc::new(ChannelBoundary::new()));
    let mut other = ActorSystem::new("ActorBusForeign", Arc::new(ChannelBoundary::new()));
    let subscriber = home.function_ref("subscriber", |_, _| {});
    let foreign = other.function_ref("foreign", |_, _| {});
    let classifier = home.dead_letters();
    let bus = ActorEventBus::new(home.downgrade(), home.event_stream(), "bus", true, {
      let classifier = classifier.clone();
      move |_: &()| classifier.clone()
    });
    let fails = Arc::new(AtomicBool::new(false));
    let listener = home.function_ref("listener", {
      let fails = Arc::clone(&fails);
      move |_, message| {
        let line = message.downcast_ref::<Debug>().and_then(LogEvent::message).unwrap_or_default();
        let is_end = line.contains("has terminated");
        assert!(!(is_end && fails.load(Ordering::SeqCst)), "the listener fails");
      }
    });
    assert!(home.event_stream().subscribe(Some(listener), EventClass::of::<Debug>()));
    let (failures_to, failures) = mpsc::channel();
    let reports = home.function_ref("reports", move |_, message| {
      if message.is::<Error>() {
        failures_to.send(()).expect("the replay is recording failures");
      }
    });
    assert!(home.event_stream().subscribe(Some(reports), EventClass::of::<Error>()));
    let mappings = Arc::downgrade(&bus.mappings);
    Self { bus: Some(bus), home, other, classifier, subscriber, foreign, mappings, watcher: None, fails, failures }
  }

  fn bus(&mut self) -> &mut ActorEventBus<()> {
    self.bus.as_mut().expect("the trace owns the actor bus")
  }

  fn register(&mut self, subscriber: ActorRef) {
    let classifier = self.classifier.clone();
    assert!(self.bus().subscribe(subscriber, classifier));
    self.watcher = self.bus().foreign_watcher.as_ref().map(ActorRef::downgrade);
  }

  fn unsubscribe_foreign(&mut self) {
    let (foreign, classifier) = (self.foreign.clone(), self.classifier.clone());
    assert!(self.bus().unsubscribe(&foreign, &classifier));
  }

  fn unsubscribe_all_foreign(&mut self) {
    let foreign = self.foreign.clone();
    self.bus().unsubscribe_all(&foreign);
  }

  /// Returns whether the watcher watches the subscriber of the other system. A
  /// watcher that is gone watches nobody.
  ///
  /// # Errors
  ///
  /// Fails when only one of the two still has the watch in its table.
  fn is_foreign_watched(&self) -> Result<bool> {
    let Some(watcher) = self.watcher.as_ref().and_then(WeakActorRef::upgrade) else {
      return Ok(false);
    };
    let is_watching = watcher.function_ref_state().is_some_and(|state| state.is_watching_outside(&self.foreign));
    let is_listed = self.foreign.function_ref_state().is_some_and(|state| state.is_watched_by(&watcher));
    if is_watching != is_listed {
      let detail = format!("the watcher has the watch: {is_watching}, the subscriber has it: {is_listed}");
      return Err(io::Error::other(detail).into());
    }
    Ok(is_watching)
  }

  /// Stops the subscriber of the other system, and answers whether a panic
  /// reached this caller.
  fn stop_foreign(&mut self, listener_fails: bool) -> bool {
    self.fails.store(listener_fails, Ordering::SeqCst);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| self.other.stop(&self.foreign)));
    self.fails.store(false, Ordering::SeqCst);
    assert!(self.other.is_actor_terminated(&self.foreign), "the subscriber has stopped");
    outcome.is_err()
  }

  fn holds(&self, held: impl Fn(&Mappings) -> bool) -> bool {
    self.mappings.upgrade().is_some_and(|mappings| held(&mappings.get()))
  }
}

struct StreamFixture {
  events: EventStream,
  system: ActorSystem,
}

struct World {
  actor: ActorBusFixture,
  stream: Option<StreamFixture>,
  stream_subscriber: Weak<mpsc::Sender<()>>,
  debug_events: mpsc::Receiver<()>,
  debug_deliveries: usize,
  failures_reported: usize,
  failure_escaped: bool,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("StreamCleanup", Arc::new(ChannelBoundary::new()));
    let events = EventStream::new(system.downgrade(), false);
    let (sender, debug_events) = mpsc::channel();
    let sender = Arc::new(sender);
    let stream_subscriber = Arc::downgrade(&sender);
    let subscriber = system.function_ref("debugObserver", move |_, message| {
      if message.is::<Debug>() {
        sender.send(()).expect("the replay is recording debug events");
      }
    });
    assert!(events.subscribe(Some(subscriber), EventClass::of::<Debug>()));
    Self {
      actor: ActorBusFixture::new(),
      stream: Some(StreamFixture { events, system }),
      stream_subscriber,
      debug_events,
      debug_deliveries: 0,
      failures_reported: 0,
      failure_escaped: false,
    }
  }

  fn stream(&self) -> &StreamFixture {
    self.stream.as_ref().expect("the trace owns the stream and its system")
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.failure_escaped = false;
    match step.action_taken() {
      | "RegisterSubscriber" => self.actor.register(self.actor.subscriber.clone()),
      | "RegisterForeign" => self.actor.register(self.actor.foreign.clone()),
      | "UnsubscribeForeign" => self.actor.unsubscribe_foreign(),
      | "UnsubscribeAllForeign" => self.actor.unsubscribe_all_foreign(),
      | "StopForeign" => self.failure_escaped = self.actor.stop_foreign(false),
      | "FailStopForeign" => self.failure_escaped = self.actor.stop_foreign(true),
      | "EndHome" => {
        self.actor.home.terminate_and_run();
      },
      | "DropActorBus" => self.actor.bus = None,
      | "StartForwarder" => self.stream().events.start_unhandled_message_forwarder(),
      | "PublishUnhandled" => {
        let stream = self.stream();
        let endpoint = stream.system.dead_letters();
        stream.events.publish(UnhandledMessage::new("unhandled", endpoint.clone(), endpoint));
      },
      | "DropStreamSystem" => self.stream = None,
      | other => return Err(io::Error::other(format!("unexpected event bus action `{other}`")).into()),
    }
    self.debug_deliveries = self.debug_events.try_iter().count();
    self.failures_reported = self.actor.failures.try_iter().count();
    Ok(())
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  actor_registration_alive: bool,
  foreign_subscribed: bool,
  foreign_marked: bool,
  foreign_watched: bool,
  watcher_runs: bool,
  watcher_held: bool,
  failures_reported: usize,
  failure_escaped: bool,
  stream_subscriber_alive: bool,
  debug_deliveries: usize,
}

#[derive(Default)]
struct CleanupDriver(Option<World>);

impl ReplayDriver for CleanupDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig::from(quint_connect::Config { state: &["state", "observed"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.0 = Some(World::new());
      return Ok(());
    }
    self.0.as_mut().expect("the trace initializes the world").step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CleanupDriver {
  type State = Observation;

  fn config() -> quint_connect::Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<CleanupDriver> for Observation {
  fn from_driver(driver: &CleanupDriver) -> Result<Self> {
    let world = driver.0.as_ref().expect("the trace initializes the world");
    let actor = &world.actor;
    let watcher = actor.watcher.as_ref();
    Ok(Self {
      actor_registration_alive: actor.holds(|mappings| mappings.watches(&actor.subscriber)),
      foreign_subscribed: actor.holds(|mappings| mappings.subscribers_of(&actor.classifier).contains(&actor.foreign)),
      foreign_marked: actor.holds(|mappings| mappings.watches(&actor.foreign)),
      foreign_watched: actor.is_foreign_watched()?,
      watcher_runs: watcher.and_then(WeakActorRef::upgrade).is_some_and(|watcher| !watcher.is_terminated()),
      watcher_held: watcher.is_some_and(|watcher| !watcher.is_gone()),
      failures_reported: world.failures_reported,
      failure_escaped: world.failure_escaped,
      stream_subscriber_alive: world.stream_subscriber.upgrade().is_some(),
      debug_deliveries: world.debug_deliveries,
    })
  }
}

fn replay(test: &str, mode: ReplayMode) {
  let config = Config {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: test.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  {
    if mode == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, CleanupDriver::default())
    } else {
      run_test(CleanupDriver::default(), config)
    }
  }
  .unwrap();
}

fn replay_live(test: &str) {
  replay(test, ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

/// The scenarios of the subscriber in another system (#2830), from the ITF
/// cache, so that every run of the unit tests plays them.
#[test]
fn the_ends_of_a_foreign_subscription_match_the_cached_traces() {
  for scenario in [
    DROPPED_BUS_STOPS_WATCHER,
    UNSUBSCRIBED_FOREIGN_IS_RELEASED,
    STOPPED_FOREIGN_LEAVES,
    ENDED_HOME_WATCHES_NOBODY,
    FAILING_LISTENER_STAYS_AT_HOME,
  ] {
    replay(scenario, ReplayMode::Cache);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_bus_cleanup_matches_quint() {
  run_mbt("event_bus_cleanup", SPEC, None, SEED, 80, 20, CleanupDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dropping_actor_bus_releases_registration() {
  replay_live(DROPPED_ACTOR_BUS);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dropping_stream_system_releases_forwarder_subscription_table() {
  replay_live(FORWARDER_RELEASES_STREAM);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dropping_actor_bus_stops_the_watcher_of_a_foreign_subscriber() {
  replay_live(DROPPED_BUS_STOPS_WATCHER);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_unsubscribed_foreign_subscriber_is_not_watched() {
  replay_live(UNSUBSCRIBED_FOREIGN_IS_RELEASED);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_stopped_foreign_subscriber_leaves_the_bus() {
  replay_live(STOPPED_FOREIGN_LEAVES);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_bus_whose_system_has_ended_marks_no_foreign_subscriber() {
  replay_live(ENDED_HOME_WATCHES_NOBODY);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_failing_listener_does_not_reach_the_system_of_a_foreign_subscriber() {
  replay_live(FAILING_LISTENER_STAYS_AT_HOME);
}

/// The drop of the bus in the spec, which two mutants break.
const DROP_BUS: &str = "withoutBus(state, false, stoppedWatcher(state.watcher))";

/// Returns whether `model` differs from `rust`, and `repair` undoes all of it.
fn only_differs(model: &Observation, rust: &Observation, repair: fn(&mut Observation)) -> bool {
  let mut repaired = model.clone();
  repair(&mut repaired);
  model != rust && repaired == *rust
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_bus_cleanup_rejects_each_mutant() {
  assert_rejects_run_mutants(
    SPEC,
    SEED,
    &[
      RunMutant {
        name: "dropped-bus-keeps-registration",
        from: DROP_BUS,
        to: "withoutBus(state, state.isRegistered, stoppedWatcher(state.watcher))",
        run: DROPPED_ACTOR_BUS,
        at: "DropActorBus",
        differs: |model, rust| only_differs(model, rust, |model| model.actor_registration_alive = false),
      },
      RunMutant {
        name: "dropped-bus-keeps-watcher",
        from: DROP_BUS,
        to: "withoutBus(state, false, state.watcher)",
        run: DROPPED_BUS_STOPS_WATCHER,
        at: "DropActorBus",
        differs: |model, rust| {
          only_differs(model, rust, |model| {
            (model.watcher_runs, model.watcher_held, model.foreign_watched) = (false, false, false)
          })
        },
      },
      RunMutant {
        name: "unsubscribed-foreign-stays-watched",
        from: "withoutForeign(state, false), QUIET, UnsubscribeForeign)",
        to: "withoutForeign(state, state.foreign.isWatched), QUIET, UnsubscribeForeign)",
        run: UNSUBSCRIBED_FOREIGN_IS_RELEASED,
        at: "UnsubscribeForeign",
        differs: |model, rust| only_differs(model, rust, |model| model.foreign_watched = false),
      },
      RunMutant {
        name: "foreign-that-left-all-stays-watched",
        from: "withoutForeign(state, false), QUIET, UnsubscribeAllForeign)",
        to: "withoutForeign(state, state.foreign.isWatched), QUIET, UnsubscribeAllForeign)",
        run: UNSUBSCRIBED_FOREIGN_IS_RELEASED,
        at: "UnsubscribeAllForeign",
        differs: |model, rust| only_differs(model, rust, |model| model.foreign_watched = false),
      },
      RunMutant {
        name: "stopped-watcher-is-taken-for-a-running-one",
        from: "withForeign(state, watcher, watcher == WatcherRuns)",
        to: "withForeign(state, watcher, true)",
        run: ENDED_HOME_WATCHES_NOBODY,
        at: "RegisterForeign",
        differs: |model, rust| only_differs(model, rust, |model| model.foreign_marked = false),
      },
      RunMutant {
        name: "failing-listener-reaches-the-other-system",
        from: "withForeignStopped(state, true, false), { ...QUIET, failuresReported: 1 }",
        to: "withForeignStopped(state, true, true), { ...QUIET, failureEscaped: true }",
        run: FAILING_LISTENER_STAYS_AT_HOME,
        at: "FailStopForeign",
        differs: |model, rust| {
          only_differs(model, rust, |model| (model.failures_reported, model.failure_escaped) = (1, false))
        },
      },
      RunMutant {
        name: "forwarder-owns-stream-table",
        from: "pure val FORWARDER_STRONG_REFS = 0",
        to: "pure val FORWARDER_STRONG_REFS = 1",
        run: FORWARDER_RELEASES_STREAM,
        at: "DropStreamSystem",
        differs: |model, rust| only_differs(model, rust, |model| model.stream_subscriber_alive = false),
      },
    ],
    CleanupDriver::default,
  );
}
