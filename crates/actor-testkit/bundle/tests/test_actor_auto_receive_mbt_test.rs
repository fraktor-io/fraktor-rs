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

//! Replays `test_actor_auto_receive_contract.qnt` on a real test actor.

// Replays the named runs of `crates/actor-testkit/bundle/specs/interface/test_actor_auto_receive_contract.qnt`
// from `test_actor_auto_receive_traces.json` (written by
// `python3 scripts/quint_run_fixtures.py test_actor_auto_receive`) on three real
// probes: the target, its observer, and another sender for reply scenarios.
//
// The observer drives the stop scenarios, may watch the target, and listens to the
// dead letters. After each step the replay drains the observer's queue and
// keeps the counts: `deadLetters` counts the dead letters addressed to the
// target, `terminated` the observer's `Terminated` for the target, and
// `identified` and `unidentified` the `ActorIdentity` replies that name the
// target and that name no actor. `lettersBeforeTerminated` is the count of
// those dead letters when the `Terminated` arrives, and `killErrors` counts the
// `Error` events ("Kill") the observer receives from the target's path. `running` is whether the
// system still has the target. The replay keeps the target's queue intact in
// the stop scenarios. The reply scenarios consume requests and alternate senders.
//
// `sendIdentifyFromAnotherThread` and `sendKillFromAnotherThread` send from a
// new thread that a relay actor starts and joins inside its own `receive`, so
// the thread that drives the system holds it while the target's handler runs
// on the new one; `senderFailed` is whether that thread panicked.
// `stopWithAMessageInHand` installs a pilot on the target that sends the
// target one more message and stops it, then sends the target the message
// the pilot handles.
//
// The negative controls replay the runs of the copies that keep each behavior
// from before #1192: `Identify` enters the queue, `Kill` enters the queue and
// leaves the target running, and the stopped target keeps its queue from dead
// letters. Two more replay the first form of #1192 (#1257): the sender on
// another thread enters the system and fails, and the messages in hand and
// pending when the target stops stay out of dead letters. Two replay
// the function reference that stood for the test actor before #1213: it told
// its watchers before it sent its queue to dead letters, and it stopped on
// `Kill` without logging an `Error`. The watch and reply controls drop the
// late Terminated or direct a reply to the previous sender.

use core::time::Duration;
use std::{
  sync::{
    atomic::{AtomicBool, AtomicU32, Ordering},
    Arc,
  },
  thread,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    logging::{Error, LogEvent},
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, ActorIdentity, Identify, Kill, PoisonPill, Props, Terminated,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit::test_kit::{AutoPilot, AutoPilotControl, ReceiveWhile, TestProbe};
use fraktor_testkit::test_kit_extension::TestKitSettings;
use serde::Deserialize;

const DRAIN: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  running: bool,
  watched: bool,
  dead_letters: u32,
  terminated: u32,
  identified: u32,
  unidentified: u32,
  sender_failed: bool,
  letters_before_terminated: u32,
  kill_errors: u32,
  auto_pilot_handled: u32,
  spawned_children: u32,
  supervised_children: u32,
  non_empty_watch_ordered: u32,
  replied_to_sender: u32,
  replied_to_future: u32,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  probe: Observed,
}

enum Seen {
  DeadLetter,
  Terminated,
  Identified,
  Unidentified,
  KillError,
  Other,
}

struct Replay {
  system: ActorSystem,
  observer: TestProbe,
  peer: TestProbe,
  target: TestProbe,
  target_ref: ActorRef,
  relay: ActorRef,
  sender_failed: Arc<AtomicBool>,
  auto_pilot_handled: Arc<AtomicU32>,
  observed: Observed,
  sent: u32,
  reply_turn: u32,
}

struct FromAnotherThread {
  target: ActorRef,
  sender: ActorRef,
  // `None` sends `Kill`, `Some(id)` sends `Identify` with that id.
  identify: Option<u32>,
}

/// Sends a message to the target from a thread it starts and joins inside
/// its own `receive`, while the replay's thread drives the system.
struct Relay {
  sender_failed: Arc<AtomicBool>,
}

impl Actor for Relay {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(request) = message.downcast_ref::<FromAnotherThread>() else {
      return Ok(());
    };
    let (target, sender, identify) = (request.target.clone(), request.sender.clone(), request.identify);
    let sent = thread::spawn(move || match identify {
      | Some(id) => target.tell(Identify::new(id), sender),
      | None => target.tell(Kill, sender),
    })
    .join();
    if sent.is_err() {
      self.sender_failed.store(true, Ordering::SeqCst);
    };
    Ok(())
  }
}

/// Sends the target one more message, then stops it, while the target
/// handles the message the pilot runs on.
struct StopWithAMessageBehind {
  system: WeakActorSystem,
  target: ActorRef,
}

impl AutoPilot for StopWithAMessageBehind {
  fn run(&mut self, sender: &ActorRef, _message: Message) -> AutoPilotControl {
    self.target.tell("behind", sender.clone());
    self.system.stop(&self.target);
    AutoPilotControl::NoAutoPilot
  }
}

struct QueuedMarker {
  queued: Arc<AtomicU32>,
}

impl AutoPilot for QueuedMarker {
  fn run(&mut self, _sender: &ActorRef, message: Message) -> AutoPilotControl {
    if message == "queued-before-watch" {
      self.queued.fetch_add(1, Ordering::SeqCst);
      AutoPilotControl::NoAutoPilot
    } else {
      AutoPilotControl::KeepRunning
    }
  }
}

struct CountingPilot {
  handled: Arc<AtomicU32>,
}

impl AutoPilot for CountingPilot {
  fn run(&mut self, _sender: &ActorRef, message: Message) -> AutoPilotControl {
    self.handled.fetch_add(1, Ordering::SeqCst);
    if message == "stop-pilot" {
      AutoPilotControl::NoAutoPilot
    } else {
      AutoPilotControl::KeepRunning
    }
  }
}

struct FailingChild {
  restarts: Arc<AtomicU32>,
}

impl Actor for FailingChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "fail", "simulated child failure");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

impl Replay {
  fn new() -> Self {
    let mut system = ActorSystem::new("TestActorAutoReceiveMbt", Arc::new(ChannelBoundary::new()));
    let observer = TestProbe::with_name(&mut system, "observer");
    let peer = TestProbe::with_name(&mut system, "peer");
    let target = TestProbe::with_name(&mut system, "target");
    system.event_stream().subscribe(Some(observer.ref_handle()), EventClass::of::<DeadLetter>());
    system.event_stream().subscribe(Some(observer.ref_handle()), EventClass::of::<Error>());
    let sender_failed = Arc::new(AtomicBool::new(false));
    let relay = system.actor_of(Props::new({
      let sender_failed = Arc::clone(&sender_failed);
      move || Relay { sender_failed: Arc::clone(&sender_failed) }
    }));
    system.run_until_idle();
    let target_ref = target.ref_handle();
    let auto_pilot_handled = Arc::new(AtomicU32::new(0));
    let observed = Observed {
      running: true,
      watched: false,
      dead_letters: 0,
      terminated: 0,
      identified: 0,
      unidentified: 0,
      sender_failed: false,
      letters_before_terminated: 0,
      kill_errors: 0,
      auto_pilot_handled: 0,
      spawned_children: 0,
      supervised_children: 0,
      non_empty_watch_ordered: 0,
      replied_to_sender: 0,
      replied_to_future: 0,
    };
    Self {
      system,
      observer,
      peer,
      target,
      target_ref,
      relay,
      sender_failed,
      auto_pilot_handled,
      observed,
      sent: 0,
      reply_turn: 0,
    }
  }

  fn spawn_failing_child(&mut self, with_strategy: bool) {
    let restarts = Arc::new(AtomicU32::new(0));
    let props = Props::new({
      let restarts = Arc::clone(&restarts);
      move || FailingChild { restarts: Arc::clone(&restarts) }
    });
    let child = if with_strategy {
      self.target.child_actor_of_with_supervisor(props, SupervisorStrategy::default_strategy())
    } else {
      self.target.child_actor_of(props)
    };
    assert_eq!(child.path().parent(), self.target_ref.path());
    self.observed.spawned_children += 1;
    self.observer.send(&child, "fail");
    self.system.run_until_idle();
    if restarts.load(Ordering::SeqCst) > 0 {
      self.observed.supervised_children += 1;
    }
  }

  fn send_from_another_thread(&mut self, identify: bool) {
    self.sent += 1;
    let identify = identify.then_some(self.sent);
    let request = FromAnotherThread { target: self.target_ref.clone(), sender: self.observer.ref_handle(), identify };
    self.observer.send(&self.relay, request);
  }

  fn watch_stopped_with_non_empty_queue(&mut self) {
    let queued = Arc::new(AtomicU32::new(0));
    self.observer.set_auto_pilot(QueuedMarker { queued: Arc::clone(&queued) });
    self.system.run_until_idle();
    self.observer.ref_handle().tell("queued-before-watch", self.observer.ref_handle());
    self.system.run_until_idle();
    assert_eq!(queued.load(Ordering::SeqCst), 1, "the marker is in the observer's queue before the watch");
    self.observer.watch(&self.target_ref);
    self.observer.expect_msg_within(DRAIN, "queued-before-watch");
    let terminated = self.observer.expect_msg_terminated_within(DRAIN);
    assert_eq!(terminated.target(), &self.target_ref);
    assert!(!terminated.existence_confirmed());
    assert!(!terminated.address_terminated());
    self.observed.watched = true;
    self.observed.terminated += 1;
    self.observed.letters_before_terminated = self.observed.dead_letters;
    self.observed.non_empty_watch_ordered += 1;
  }

  fn reply_to_sender(&mut self) {
    let use_peer = self.reply_turn % 2 == 1;
    self.reply_turn += 1;
    let (sender, other) =
      if use_peer { (&mut self.peer, &mut self.observer) } else { (&mut self.observer, &mut self.peer) };
    sender.send(&self.target_ref, "hello-sender");
    self.target.expect_msg_within(DRAIN, "hello-sender");
    self.target.last_message().sender().tell(self.reply_turn, self.target_ref.clone());
    assert_eq!(sender.expect_msg_type::<u32>(), self.reply_turn);
    assert_eq!(sender.last_message().sender(), &self.target_ref);
    other.expect_no_message(Duration::ZERO);
    self.observed.replied_to_sender += 1;
  }

  fn reply_to_ask_future(&mut self) {
    let future = self.target_ref.ask("hello-ask");
    self.target.expect_msg_within(DRAIN, "hello-ask");
    self.target.last_message().sender().tell("world-ask", self.target_ref.clone());
    assert_eq!(future.await_result(Duration::ZERO), "world-ask");
    self.observed.replied_to_future += 1;
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "watchTarget" => {
        self.observer.watch(&self.target_ref);
        self.observed.watched = true;
      },
      | "sendMessage" => self.observer.send(&self.target_ref, "message"),
      | "sendIdentify" => {
        self.sent += 1;
        self.observer.send(&self.target_ref, Identify::new(self.sent));
      },
      | "setAutoPilot" => {
        self.target.set_auto_pilot(CountingPilot { handled: Arc::clone(&self.auto_pilot_handled) });
      },
      | "sendAutoPilotStop" => self.observer.send(&self.target_ref, "stop-pilot"),
      | "spawnChild(true)" => self.spawn_failing_child(true),
      | "spawnChild(false)" => self.spawn_failing_child(false),
      | "watchStoppedWithNonEmptyQueue" => self.watch_stopped_with_non_empty_queue(),
      | "replyToSender" => self.reply_to_sender(),
      | "replyToAskFuture" => self.reply_to_ask_future(),
      | "sendKill" => self.observer.send(&self.target_ref, Kill),
      | "sendPoisonPill" => self.observer.send(&self.target_ref, PoisonPill),
      | "stopTarget" => self.system.stop(&self.target_ref),
      | "sendIdentifyFromAnotherThread" => self.send_from_another_thread(true),
      | "sendKillFromAnotherThread" => self.send_from_another_thread(false),
      | "stopWithAMessageInHand" => {
        self
          .target
          .set_auto_pilot(StopWithAMessageBehind { system: self.system.downgrade(), target: self.target_ref.clone() });
        self.observer.send(&self.target_ref, "in hand");
      },
      | other => panic!("unmapped Quint action {other}"),
    }
  }

  fn observe(&mut self) -> Observed {
    self.system.run_until_idle();
    let target_ref = self.target_ref.clone();
    let idle = TestKitSettings::from_system(&self.system).dilated(DRAIN);
    let seen = self.observer.receive_while(ReceiveWhile::new().max(DRAIN).idle(idle), |message: &Message| {
      Some(classify(message, &target_ref))
    });
    for kind in seen {
      match kind {
        | Seen::DeadLetter => self.observed.dead_letters += 1,
        | Seen::Terminated => {
          self.observed.terminated += 1;
          self.observed.letters_before_terminated = self.observed.dead_letters;
        },
        | Seen::KillError => self.observed.kill_errors += 1,
        | Seen::Identified => self.observed.identified += 1,
        | Seen::Unidentified => self.observed.unidentified += 1,
        | Seen::Other => {},
      }
    }
    self.observed.running = !self.system.is_actor_terminated(&self.target_ref);
    self.observed.sender_failed = self.sender_failed.load(Ordering::SeqCst);
    self.observed.auto_pilot_handled = self.auto_pilot_handled.load(Ordering::SeqCst);
    self.observed
  }
}

fn classify(message: &Message, target: &ActorRef) -> Seen {
  if let Some(letter) = message.downcast_ref::<DeadLetter>() {
    return if letter.recipient() == target { Seen::DeadLetter } else { Seen::Other };
  }
  if let Some(terminated) = message.downcast_ref::<Terminated>() {
    return if terminated.target() == target { Seen::Terminated } else { Seen::Other };
  }
  if let Some(error) = message.downcast_ref::<Error>() {
    let from_target = error.log_source() == target.path().to_string();
    return if from_target && error.message() == Some("Kill") { Seen::KillError } else { Seen::Other };
  }
  if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
    return match identity.actor_ref() {
      | Some(actor) if actor == target => Seen::Identified,
      | Some(_) => Seen::Other,
      | None => Seen::Unidentified,
    };
  }
  Seen::Other
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut replay = Replay::new();
  for row in rows {
    replay.step(&row.action);
    let probe = replay.observe();
    if probe != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state, probe }));
    }
  }
  Ok(())
}

fn assert_rejected(json: &str, steps: &[&str], fixed: impl Fn(&Observed, &Observed) -> bool) {
  for (run, rows) in runs(json) {
    match replay(&rows) {
      | Err(diverged) if steps.contains(&diverged.step.as_str()) && fixed(&diverged.model, &diverged.probe) => {},
      | Ok(()) => panic!("{run}: the probe matches the mutant"),
      | Err(diverged) => panic!("{run}: the probe must leave the copy at one of {steps:?}: {diverged:?}"),
    }
  }
}

#[test]
fn test_actor_auto_receive_replays_the_selected_runs() {
  for (run, rows) in runs(include_str!("test_actor_auto_receive_traces.json")) {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

#[test]
fn test_actor_auto_receive_rejects_the_queued_identify() {
  assert_rejected(
    include_str!("test_actor_auto_receive_identify_is_a_message_traces.json"),
    &["sendIdentify"],
    |model, probe| probe.identified == model.identified + 1,
  );
}

#[test]
fn test_actor_auto_receive_rejects_the_missing_identify_reply_after_stop() {
  assert_rejected(
    include_str!("test_actor_auto_receive_stopped_thread_identify_no_reply_traces.json"),
    &["sendIdentifyFromAnotherThread"],
    |model, probe| !probe.sender_failed && probe.unidentified == model.unidentified + 1,
  );
}

#[test]
fn test_actor_auto_receive_rejects_the_queued_kill() {
  assert_rejected(
    include_str!("test_actor_auto_receive_kill_is_a_message_traces.json"),
    &["sendKill"],
    |model, probe| model.running && !probe.running,
  );
}

#[test]
fn test_actor_auto_receive_rejects_the_kept_queue() {
  assert_rejected(
    include_str!("test_actor_auto_receive_queue_is_kept_traces.json"),
    &["sendKill", "sendPoisonPill", "stopTarget"],
    |model, probe| probe.dead_letters > model.dead_letters,
  );
}

#[test]
fn test_actor_auto_receive_rejects_the_sender_entering_the_system() {
  assert_rejected(
    include_str!("test_actor_auto_receive_sender_enters_the_system_traces.json"),
    &["sendIdentifyFromAnotherThread", "sendKillFromAnotherThread"],
    |model, probe| model.sender_failed && !probe.sender_failed,
  );
}

#[test]
fn test_actor_auto_receive_rejects_the_kept_message_in_hand() {
  assert_rejected(
    include_str!("test_actor_auto_receive_in_hand_is_kept_traces.json"),
    &["stopWithAMessageInHand"],
    |model, probe| probe.dead_letters == model.dead_letters + 2,
  );
}

#[test]
fn test_actor_auto_receive_rejects_the_terminated_before_the_queue() {
  assert_rejected(
    include_str!("test_actor_auto_receive_terminated_first_traces.json"),
    &["sendKill", "stopTarget"],
    |model, probe| probe.letters_before_terminated > model.letters_before_terminated,
  );
}

#[test]
fn test_actor_auto_receive_rejects_the_silent_kill() {
  assert_rejected(
    include_str!("test_actor_auto_receive_kill_is_silent_traces.json"),
    &["sendKill", "sendKillFromAnotherThread"],
    |model, probe| probe.kill_errors == model.kill_errors + 1,
  );
}

#[test]
fn test_actor_auto_receive_rejects_auto_pilot_continuing_after_stop() {
  assert_rejected(
    include_str!("test_actor_auto_receive_auto_pilot_continues_after_stop_traces.json"),
    &["sendMessage"],
    |model, probe| model.auto_pilot_handled == probe.auto_pilot_handled + 1,
  );
}

#[test]
fn test_actor_auto_receive_rejects_spawn_ignoring_strategy() {
  assert_rejected(
    include_str!("test_actor_auto_receive_spawn_ignores_strategy_traces.json"),
    &["spawnChild(true)"],
    |model, probe| probe.supervised_children == model.supervised_children + 1,
  );
}

#[test]
fn test_actor_auto_receive_rejects_watch_non_empty_dropping_terminated() {
  assert_rejected(
    include_str!("test_actor_auto_receive_watch_non_empty_drops_terminated_traces.json"),
    &["watchStoppedWithNonEmptyQueue"],
    |model, probe| {
      probe.terminated == model.terminated + 1 && probe.non_empty_watch_ordered == model.non_empty_watch_ordered + 1
    },
  );
}

#[test]
fn test_actor_auto_receive_rejects_reply_using_stale_sender() {
  assert_rejected(
    include_str!("test_actor_auto_receive_reply_uses_stale_sender_traces.json"),
    &["replyToSender"],
    |model, probe| {
      (model.replied_to_sender, probe.replied_to_sender) == (1, 2)
        && model.replied_to_future == 1
        && probe.replied_to_future == 1
    },
  );
}
