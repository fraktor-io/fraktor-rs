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

//! Model-based tests that replay `specs/dead_letter_listener.qnt` traces against
//! [`DeadLetterListener`](super::super::DeadLetterListener) via `quint-connect`.
//!
//! The counting traces drive the listener directly. The lifecycle traces drive
//! an actor system and observe Info delivery and listener shutdown.

use alloc::{format, string::ToString};
use core::{
  num::NonZeroU32,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::{
  super::DeadLetterListener, dead_letters_handle, never_suppressed, target, AnyDeadLetter, DeadLetter,
  DeadLetterLogLimit, DeadLetterSettings, Dropped, Message, UnhandledMessage,
};
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::setup::ActorSystemSetup,
  actor::{
    dead_letter::SuppressedDeadLetter,
    logging::{Info, LogEvent},
    Actor, ActorContext, Props,
  },
  dispatch::SystemMessage,
  event::EventClass,
  sync::Arc,
  tests::{
    assert_rejects_mutants_at, assert_rejects_run_mutants, pick_bool, pick_i64, run_mbt, ChannelBoundary, RunMutant,
    TraceMutant,
  },
};

use crate::kernel::actor::supervision::ActorError;
use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt";

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Mode {
  Logging,
  Suspended,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct DeadLetterListenerState {
  mode: Mode,
  count: i64,
  now: i64,
  logged: i64,
  #[serde(rename = "lastLogCount")]
  last_log_count: i64,
  #[serde(rename = "lastNotLogged")]
  last_not_logged: i64,
  #[serde(rename = "justResumed")]
  just_resumed: bool,
  lifecycle: ListenerLifecycleState,
}

struct DeadLetterListenerDriver {
  dead_letters: ActorRef,
  recipient: ActorRef,
  listener: DeadLetterListener,
  now: i64,
  logged: i64,
  last_log_count: i64,
  last_not_logged: i64,
  just_resumed: bool,
  lifecycle: Option<ListenerLifecycle>,
  log_on_shutdown: bool,
  terminating_shutdown: bool,
}

impl Default for DeadLetterListenerDriver {
  fn default() -> Self {
    let dead_letters = dead_letters_handle();
    let recipient = target();
    let listener = DeadLetterListener::new(
      DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, Some(Duration::ZERO)),
      dead_letters.clone(),
    );
    Self {
      dead_letters,
      recipient,
      listener,
      now: 0,
      logged: 0,
      last_log_count: -1,
      last_not_logged: -1,
      just_resumed: false,
      lifecycle: None,
      log_on_shutdown: false,
      terminating_shutdown: false,
    }
  }
}

impl DeadLetterListenerDriver {
  fn feed(&mut self, event: &AnyDeadLetter<'_>) -> Result {
    // DeadLetterListenerShutdownSpec (#1801) is still unported in Rust; gate
    // counted deliveries here when log-dead-letters-during-shutdown = off and a
    // terminating shutdown is in progress.
    if !self.log_on_shutdown && self.terminating_shutdown && !matches!(event, AnyDeadLetter::Suppressed(_)) {
      self.just_resumed = false;
      return Ok(());
    }
    let now = Duration::from_secs(self.now as u64);
    if let Some(line) = self.listener.on_event(event, now, &never_suppressed) {
      self.logged += 1;
      self.last_log_count = parse_logged_count(&line)?;
      self.just_resumed = line.contains("The counter will be reset now");
      if self.just_resumed {
        self.last_not_logged = parse_not_logged_count(&line)?;
      }
    } else {
      self.just_resumed = false;
    }
    Ok(())
  }
}

fn parse_logged_count(line: &str) -> Result<i64> {
  let suffix = " dead letters encountered";
  let end = line.find(suffix).ok_or_else(|| io::Error::other(format!("missing `{suffix}` in log line: {line}")))?;
  let before = &line[..end];
  let open =
    before.rfind('[').ok_or_else(|| io::Error::other(format!("missing `[` before count in log line: {line}")))?;
  let close =
    before.rfind(']').ok_or_else(|| io::Error::other(format!("missing `]` after count in log line: {line}")))?;
  Ok(before[open + 1..close].parse::<i64>()?)
}

fn parse_not_logged_count(line: &str) -> Result<i64> {
  let prefix = ", of which ";
  let suffix = " were not logged.";
  let start =
    line.find(prefix).ok_or_else(|| io::Error::other(format!("missing `{prefix}` in resume log line: {line}")))?
      + prefix.len();
  let rest = &line[start..];
  let end =
    rest.find(suffix).ok_or_else(|| io::Error::other(format!("missing `{suffix}` in resume log line: {line}")))?;
  Ok(rest[..end].parse::<i64>()?)
}

impl State<DeadLetterListenerDriver> for DeadLetterListenerState {
  fn from_driver(driver: &DeadLetterListenerDriver) -> Result<Self> {
    let mode = if driver.listener.suspended_until.is_some() { Mode::Suspended } else { Mode::Logging };
    let lifecycle = match driver.lifecycle.as_ref() {
      | Some(lifecycle) => lifecycle.observe(),
      | None => ListenerLifecycleState::dormant(),
    };
    Ok(Self {
      mode,
      count: i64::from(driver.listener.count),
      now: driver.now,
      logged: driver.logged,
      last_log_count: driver.last_log_count,
      last_not_logged: driver.last_not_logged,
      just_resumed: driver.just_resumed,
      lifecycle,
    })
  }
}

impl ReplayDriver for DeadLetterListenerDriver {
  type State = DeadLetterListenerState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "Start" => {
        let l = pick_i64(step, "l")?;
        let d = pick_i64(step, "d")?;
        let limit = if l < 0 {
          DeadLetterLogLimit::Unlimited
        } else {
          let non_zero =
            NonZeroU32::new(l as u32).ok_or_else(|| io::Error::other(format!("unexpected zero limit `{l}`")))?;
          DeadLetterLogLimit::Count(non_zero)
        };
        let duration = Duration::from_secs(d as u64);
        self.listener =
          DeadLetterListener::new(DeadLetterSettings::new(limit, Some(duration)), self.dead_letters.clone());
        self.now = 0;
        self.logged = 0;
        self.last_log_count = -1;
        self.last_not_logged = -1;
        self.just_resumed = false;
        self.lifecycle = None;
        self.log_on_shutdown = if step.action_taken() == "init" { pick_bool(step, "logOnShutdown")? } else { false };
        self.terminating_shutdown = false;
      },
      | "receiveDeadLetter" | "Counted" => {
        let dead = DeadLetter::from_message(Message::new(1_i32), self.recipient.clone(), self.recipient.clone());
        self.feed(&AnyDeadLetter::DeadLetter(&dead))?;
      },
      | "receiveDropped" => {
        let dropped = Dropped::new(2_i32, "queue full", Some(self.recipient.clone()), self.recipient.clone());
        self.feed(&AnyDeadLetter::Dropped(&dropped))?;
      },
      | "receiveUnhandled" => {
        let unhandled = UnhandledMessage::new(3_i32, self.recipient.clone(), self.recipient.clone());
        self.feed(&AnyDeadLetter::Unhandled(&unhandled))?;
      },
      | "receiveSuppressed" | "SuppressedEvent" => {
        let suppressed = SuppressedDeadLetter::from_message(
          Message::new(SystemMessage::Terminate),
          self.recipient.clone(),
          self.dead_letters.clone(),
        );
        self.feed(&AnyDeadLetter::Suppressed(&suppressed))?;
      },
      | "tick" | "AdvanceClock" => {
        self.now += 1;
        self.just_resumed = false;
      },
      | "lifecycleStartUnlimited" => {
        self.lifecycle = Some(ListenerLifecycle::start(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None)));
      },
      | "lifecycleStartCounted" => {
        self.lifecycle = Some(ListenerLifecycle::start(count_one()));
      },
      | "lifecycleStopSubscriber" => {
        self.lifecycle.as_mut().expect("lifecycle trace starts a listener").step("StopSubscriber")?;
      },
      | "lifecycleSubscribeInfo" => {
        self.lifecycle.as_mut().expect("lifecycle trace starts a listener").step("SubscribeInfo")?;
      },
      | "lifecycleSendToStoppedSubscriber" => {
        self.lifecycle.as_mut().expect("lifecycle trace starts a listener").step("SendToStoppedSubscriber")?;
      },
      | "lifecycleReachLimit" => {
        self.lifecycle.as_mut().expect("lifecycle trace starts a listener").step("ReachLimit")?;
      },
      | "lifecycleReplaceListener" => {
        self.lifecycle.as_mut().expect("lifecycle trace starts a listener").step("ReplaceListener")?;
      },
      | "lifecycleDrainStop" => {
        self.lifecycle.as_mut().expect("lifecycle trace starts a listener").step("DrainStop")?;
      },
      | "shutdownBeginTerminating" => {
        self.terminating_shutdown = true;
      },
      | "shutdownBeginNonTerminating" | "shutdownBeginReasonOverrideNonTerminating" => {},
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DeadLetterListenerDriver {
  type State = DeadLetterListenerState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dead_letter_listener_matches_quint_spec() {
  run_mbt(
    "dead_letter_listener_matches_quint_spec",
    SPEC,
    None,
    "0x12345",
    50,
    20,
    DeadLetterListenerDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dead_letter_listener_rejects_counting_mutants() {
  assert_rejects_mutants_at(
    "dead_letter_listener_matches_quint_spec",
    SPEC,
    None,
    ("0x12345", 50, 20),
    &[
      (
        TraceMutant {
          name: "count-suppressed",
          from: "lastKind' = SuppressedKind,\n    mode' = mode, count' = count,",
          to: "lastKind' = SuppressedKind,\n    mode' = mode, count' = count + 1,",
          differs: |model: &DeadLetterListenerState, rust| model.count == rust.count + 1 && model.logged == rust.logged,
        },
        "receiveSuppressed",
      ),
      (
        TraceMutant {
          name: "omit-dead-letter-log",
          from: "logged' = logged + 1,\n      lastLogCount' = count + 1,\n      justResumed' = false,",
          to: concat!(
            "logged' = if (kind == DeadLetterKind) logged else logged + 1,\n",
            "      lastLogCount' = count + 1,\n      justResumed' = false,",
          ),
          differs: |model: &DeadLetterListenerState, rust| model.logged + 1 == rust.logged && model.count == rust.count,
        },
        "receiveDeadLetter",
      ),
    ],
    DeadLetterListenerDriver::default,
  );
}

#[derive(Default)]
struct DeadLetterListenerReplay(DeadLetterListenerDriver);

impl ReplayDriver for DeadLetterListenerReplay {
  type State = DeadLetterListenerState;

  fn config() -> ReplayConfig {
    ReplayConfig::from({
      // `quint test` exports the input tag recorded by each scenario step.
      quint_connect::Config { state: &[], nondet: &["replayInput"] }
    })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    ReplayDriver::step(&mut self.0, step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DeadLetterListenerReplay {
  type State = DeadLetterListenerState;

  fn config() -> quint_connect::Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<DeadLetterListenerReplay> for DeadLetterListenerState {
  fn from_driver(driver: &DeadLetterListenerReplay) -> Result<Self> {
    Self::from_driver(&driver.0)
  }
}

fn replay_listener_scenario(test: &str) {
  let config = Config {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some("dead_letter_listener_test".to_string()),
      test: test.to_string(),
      max_samples: Some(1),
      seed: "0x12345".to_string(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, DeadLetterListenerReplay::default())
    } else {
      run_test(DeadLetterListenerReplay::default(), config)
    }
  }
  .unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn resets_count_after_deadline() {
  replay_listener_scenario("resetAfterDeadlineTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn does_not_count_suppressed_events() {
  replay_listener_scenario("suppressedEventTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn does_not_log_while_suspended() {
  replay_listener_scenario("noLogWhileSuspendedTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stays_suspended_at_deadline() {
  replay_listener_scenario("staysSuspendedAtDeadlineTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reports_exact_not_logged_count_on_resume() {
  replay_listener_scenario("resumeNotLoggedCountTest");
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListenerLifecycleState {
  starts: usize,
  replacement_running: bool,
  limit_logs: usize,
  subscriber_stopped: bool,
  info_subscribed: bool,
  saw_info: bool,
  cycle_detected: bool,
}

impl ListenerLifecycleState {
  const fn dormant() -> Self {
    Self {
      starts: 0,
      replacement_running: false,
      limit_logs: 0,
      subscriber_stopped: false,
      info_subscribed: false,
      saw_info: false,
      cycle_detected: false,
    }
  }
}

const INFO_BUDGET: usize = 16;

struct InfoSubscriber;

impl Actor for InfoSubscriber {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Default)]
struct ObservedInfo {
  logs: AtomicUsize,
  limit_logs: AtomicUsize,
}

struct ListenerLifecycle {
  system: ActorSystem,
  subscriber: ActorRef,
  listener: ActorRef,
  starts: usize,
  info: Arc<ObservedInfo>,
}

impl ListenerLifecycle {
  fn start(settings: DeadLetterSettings) -> Self {
    let off = DeadLetterSettings::new(DeadLetterLogLimit::Off, None);
    let setup = ActorSystemSetup::empty().and(off);
    let mut system = ActorSystem::with_setup("ListenerLifecycleMbt", Arc::new(ChannelBoundary::new()), setup);
    let subscriber = system.actor_of(Props::new(|| InfoSubscriber));
    let stream = system.event_stream();
    let bus = stream.downgrade();
    let stopped_recipient = subscriber.clone();
    let info = Arc::new(ObservedInfo::default());
    let observed = info.clone();
    let probe = system.function_ref("infoProbe", move |_: Option<&ActorRef>, message: Message| {
      let text =
        message.downcast_ref::<Info>().expect("Info subscription").message().expect("an info event carries a message");
      if !text.contains(" dead letters encountered") {
        return;
      }
      if text.contains("no more dead letters will be logged") {
        observed.limit_logs.fetch_add(1, Ordering::Relaxed);
      }
      // Cut the feedback loop at the budget so the old synchronous send can return.
      if observed.logs.fetch_add(1, Ordering::Relaxed) + 1 == INFO_BUDGET {
        bus.upgrade().expect("live event stream").unsubscribe(&stopped_recipient, EventClass::of::<Info>());
      }
    });
    stream.subscribe(Some(probe), EventClass::of::<Info>());
    let listener = system.start_dead_letter_listener(settings);
    system.run_until_idle();
    Self { system, subscriber, listener, starts: 1, info }
  }

  fn reach_limit(&mut self) {
    let before = self.info.limit_logs.load(Ordering::Relaxed);
    self.system.dead_letters().tell("reach limit", self.subscriber.clone());
    // The mailbox listener logs in its turn. The synchronous listener logs on
    // tell and queues its stop envelope on the boundary.
    if self.info.limit_logs.load(Ordering::Relaxed) == before {
      self.system.run_one();
    }
  }

  fn replace_listener(&mut self) {
    let replacement = self.system.start_dead_letter_listener(count_one());
    assert_ne!(replacement, self.listener, "each start must return a distinct listener");
    self.listener = replacement;
    self.starts += 1;
  }
}

fn count_one() -> DeadLetterSettings {
  DeadLetterSettings::new(DeadLetterLogLimit::Count(NonZeroU32::MIN), None)
}

#[derive(Default)]
struct ListenerLifecycleDriver(Option<ListenerLifecycle>);

impl ReplayDriver for ListenerLifecycleDriver {
  type State = ListenerLifecycleState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(quint_connect::Config { state: &["lifecycle"], nondet: &["lifecycleAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    match action {
      | "StartUnlimited" => {
        self.0 = Some(ListenerLifecycle::start(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None)));
      },
      | "StartCounted" => self.0 = Some(ListenerLifecycle::start(count_one())),
      | _ => self.0.as_mut().expect("lifecycle trace starts a listener").step(action)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ListenerLifecycleDriver {
  type State = ListenerLifecycleState;

  fn config() -> quint_connect::Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl ListenerLifecycle {
  fn step(&mut self, action: &str) -> Result {
    match action {
      | "StopSubscriber" => {
        self.system.stop(&self.subscriber);
        self.system.run_until_idle();
      },
      | "SubscribeInfo" => {
        self.system.event_stream().subscribe(Some(self.subscriber.clone()), EventClass::of::<Info>());
      },
      | "SendToStoppedSubscriber" => {
        self.subscriber.tell("trigger", self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "ReachLimit" => self.reach_limit(),
      | "ReplaceListener" => self.replace_listener(),
      | "DrainStop" => self.system.run_until_idle(),
      | _ => return Err(io::Error::other(format!("unexpected lifecycle action `{action}`")).into()),
    }
    Ok(())
  }
}

impl ListenerLifecycle {
  fn observe(&self) -> ListenerLifecycleState {
    let system = &self.system;
    let bus = system.event_stream().downgrade().upgrade().expect("live event stream");
    let logs = self.info.logs.load(Ordering::Relaxed);
    ListenerLifecycleState {
      starts: self.starts,
      replacement_running: self.starts == 2 && !system.is_actor_terminated(&self.listener),
      limit_logs: self.info.limit_logs.load(Ordering::Relaxed),
      subscriber_stopped: system.is_actor_terminated(&self.subscriber),
      info_subscribed: bus.has_subscriptions(&self.subscriber),
      saw_info: logs > 0,
      cycle_detected: logs >= INFO_BUDGET,
    }
  }
}

impl State<ListenerLifecycleDriver> for ListenerLifecycleState {
  fn from_driver(driver: &ListenerLifecycleDriver) -> Result<Self> {
    let lifecycle = driver.0.as_ref().expect("lifecycle trace starts a listener");
    Ok(lifecycle.observe())
  }
}

const UNLIMITED_STOPPED_SUBSCRIBER: &str = "unlimitedStoppedSubscriberTest";
const STALE_LISTENER_STOP: &str = "staleListenerStopTest";
const LIFECYCLE_SEED: &str = "0x887";

fn replay_lifecycle(test: &str) {
  let config = Config {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: test.to_string(),
      max_samples: Some(1),
      seed: LIFECYCLE_SEED.to_string(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, ListenerLifecycleDriver::default())
    } else {
      run_test(ListenerLifecycleDriver::default(), config)
    }
  }
  .unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unlimited_stopped_info_subscriber_converges() {
  replay_lifecycle(UNLIMITED_STOPPED_SUBSCRIBER);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stale_stop_spares_replacement_listener() {
  replay_lifecycle(STALE_LISTENER_STOP);
}

type LifecycleMutant = RunMutant<'static, ListenerLifecycleState>;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn listener_lifecycle_rejects_each_mutant() {
  assert_rejects_run_mutants(
    SPEC,
    LIFECYCLE_SEED,
    &[
      LifecycleMutant {
        name: "unlimited-info-cycle",
        from: "afterSend(lifecycle, true)",
        to: "afterSend(lifecycle, false)",
        run: UNLIMITED_STOPPED_SUBSCRIBER,
        at: "SendToStoppedSubscriber",
        differs: |model, rust| model.cycle_detected && !rust.cycle_detected,
      },
      LifecycleMutant {
        name: "stale-stop-kills-replacement",
        from: "val stopsCurrent = lifecycle.pendingStop == lifecycle.starts",
        to: "val stopsCurrent = true",
        run: STALE_LISTENER_STOP,
        at: "DrainStop",
        differs: |model, rust| !model.replacement_running && rust.replacement_running,
      },
    ],
    ListenerLifecycleDriver::default,
  );
}
