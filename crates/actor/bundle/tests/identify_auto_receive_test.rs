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

// Regression tests for Issue #397: automatic `Identify` handling (`ActorIdentity`)
// across live actors, guardians, `ActorRef::ask`, stopped actors, mailbox drain,
// unresolved `ActorSelection`, `deadLetters`, down guardians, `ReceiveTimeout`,
// and `FunctionRef`.
//
// Mirrors Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/Actor.scala` (`Identify`, `ActorIdentity`)
// - `actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala` (`invoke`, `autoReceiveMessage`)
// - `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala` (`EmptyLocalActorRef.specialHandle`, `DeadLetterActorRef.!`, `FunctionRef`)

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn no_message_window() -> Duration {
  Duration::from_millis(100)
}

fn subscribe(spec: &FraktorSpec, probe: &TestProbe, class: EventClass) {
  spec.system().event_stream().subscribe(Some(probe.ref_handle()), class);
}

fn spawn_stopped_actor(spec: &mut FraktorSpec, sender: &ActorRef) -> ActorRef {
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, sender.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);
  dead_actor
}

fn actor_path(system_name: &str, elements: &[&str]) -> ActorPath {
  let mut path = ActorPath::from_string(&format!("fraktor://{system_name}")).expect("the root path parses");
  for element in elements {
    path = path.with_child(element);
  }
  path
}

// R1: live actor replies `ActorIdentity(id, Some(self))` with `sender == target`.
#[test]
fn r1_live_actor_auto_replies_actor_identity_with_self_as_sender() {
  let mut spec = FraktorSpec::new("IdentifyR1LiveActor");
  let target = spec.system_mut().actor_of(echo_actor_props());
  let mut probe = TestProbe::new(spec.system_mut());

  target.tell(Identify::new(42_u64), probe.ref_handle());

  let identity: ActorIdentity = probe.expect_msg_type();
  assert_eq!(identity.correlation_id().downcast_ref::<u64>(), Some(&42_u64));
  assert_eq!(identity.actor_ref(), Some(&target));
  assert_eq!(probe.last_message().sender(), &target);

  spec.terminate();
}

// R2: `Identify` never reaches user `receive`, swapped behaviors (`change_behavior`),
// or `stash` / `unstash_all`, and publishes no `UnhandledMessage`.
struct RecordingBehaviorActor {
  seen: Arc<Mutex<Vec<String>>>,
  stashing: bool,
}

impl Actor for RecordingBehaviorActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Identify>() {
      self.seen.lock().unwrap().push("initial:Identify".to_string());
      return Ok(());
    }
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      let reply_to = context.sender();
      match *cmd {
        | "ping" if self.stashing => context.tell(&reply_to, "stashing-pong"),
        | "ping" => context.tell(&reply_to, "initial-pong"),
        | "start-stash" => {
          self.stashing = true;
          context.tell(&reply_to, "stashing-on");
        },
        | "unstash" => {
          self.stashing = false;
          context.unstash_all();
          context.tell(&reply_to, "unstashed");
        },
        | "swap" => {
          let seen = Arc::clone(&self.seen);
          context.change_behavior(move |ctx: &mut ActorContext<'_>, msg: Message| {
            if msg.is::<Identify>() {
              seen.lock().unwrap().push("swapped:Identify".to_string());
              return Ok(());
            }
            if let Some(text) = msg.downcast_ref::<&'static str>() {
              seen.lock().unwrap().push(format!("swapped:{text}"));
              let swapped_reply_to = ctx.sender();
              ctx.tell(&swapped_reply_to, "swapped-pong");
            } else {
              ctx.unhandled(msg);
            };
            Ok(())
          });
          context.tell(&reply_to, "swapped");
        },
        | other if self.stashing => {
          self.seen.lock().unwrap().push(format!("stash:{other}"));
          context.stash()?;
        },
        | other => {
          self.seen.lock().unwrap().push(format!("initial:{other}"));
        },
      }
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }
}

#[test]
fn r2_identify_does_not_reach_receive_become_or_stash_and_is_not_unhandled() {
  let mut spec = FraktorSpec::new("IdentifyR2ReceiveIsolation");
  let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let seen_for_actor = Arc::clone(&seen);
  let target = spec
    .system_mut()
    .actor_of(Props::new(move || RecordingBehaviorActor { seen: Arc::clone(&seen_for_actor), stashing: false }));
  let mut probe = TestProbe::new(spec.system_mut());
  let mut unhandled_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &unhandled_listener, EventClass::of::<UnhandledMessage>());

  // Initial receive behavior.
  target.tell(Identify::new("id-initial"), probe.ref_handle());
  let id1: ActorIdentity = probe.expect_msg_type();
  assert_eq!(id1.correlation_id().downcast_ref::<&'static str>(), Some(&"id-initial"));
  assert_eq!(id1.actor_ref(), Some(&target));
  assert_eq!(probe.last_message().sender(), &target);

  // Stashing mode: `Identify` must still auto-reply and not be stashed.
  target.tell("start-stash", probe.ref_handle());
  probe.expect_msg(&"stashing-on");
  target.tell("queued-before", probe.ref_handle());
  target.tell(Identify::new("id-stash"), probe.ref_handle());
  let id2: ActorIdentity = probe.expect_msg_type();
  assert_eq!(id2.correlation_id().downcast_ref::<&'static str>(), Some(&"id-stash"));
  assert_eq!(id2.actor_ref(), Some(&target));
  target.tell("unstash", probe.ref_handle());
  probe.expect_msg(&"unstashed");
  target.tell("ping", probe.ref_handle());
  probe.expect_msg(&"initial-pong");

  // Swapped behavior via `change_behavior`.
  target.tell("swap", probe.ref_handle());
  probe.expect_msg(&"swapped");
  target.tell(Identify::new("id-swapped"), probe.ref_handle());
  let id3: ActorIdentity = probe.expect_msg_type();
  assert_eq!(id3.correlation_id().downcast_ref::<&'static str>(), Some(&"id-swapped"));
  assert_eq!(id3.actor_ref(), Some(&target));
  target.tell("after-swap", probe.ref_handle());
  probe.expect_msg(&"swapped-pong");

  unhandled_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  let recorded = seen.lock().unwrap().clone();
  assert!(
    recorded.iter().all(|entry| !entry.contains("Identify")),
    "Identify must never enter user receive or swapped behavior, saw: {recorded:?}"
  );

  spec.terminate();
}

// R3: live guardians (`/`, `/user`, `/system`) auto-reply `ActorIdentity(id, Some(guardian))`
// via `actor_selection` without publishing `UnhandledMessage`.
#[test]
fn r3_live_guardians_auto_reply_actor_identity_without_unhandled() {
  let system_name = "IdentifyR3Guardians";
  let mut spec = FraktorSpec::new(system_name);
  let mut probe = TestProbe::new(spec.system_mut());
  let mut unhandled_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &unhandled_listener, EventClass::of::<UnhandledMessage>());

  let cases: [(&[&str], &str); 3] = [(&[], "root"), (&["user"], "user"), (&["system"], "system")];
  for (elements, corr_id) in cases {
    let path = actor_path(system_name, elements);
    spec.system().actor_selection(&path).tell(Identify::new(corr_id), probe.ref_handle());

    let identity: ActorIdentity = probe.expect_msg_type();
    assert_eq!(identity.correlation_id().downcast_ref::<&'static str>(), Some(&corr_id));
    let guardian_ref = identity.actor_ref().expect("live guardian must return Some(ref)");
    assert_eq!(guardian_ref.path(), path);
    assert_eq!(probe.last_message().sender(), guardian_ref);
  }

  unhandled_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  spec.terminate();
}

// R4: `ActorRef::ask_with_timeout(Identify::new(id), timeout)` completes with
// `ActorIdentity(id, Some(target))` for a live actor. An ask to a stopped actor
// fails at once, as Pekko's `AskableActorRef.internalAsk` fails one to an
// `isTerminated` recipient (#1299); the `ActorIdentity(id, None)` that a
// stopped actor answers with is covered by R5.
#[test]
fn r4_actor_ref_ask_completes_with_actor_identity_for_live_and_stopped_actors() {
  let mut spec = FraktorSpec::new("IdentifyR4Ask");
  let test_actor = spec.test_actor();
  let live_actor = spec.system_mut().actor_of(echo_actor_props());
  let dead_actor = spawn_stopped_actor(&mut spec, &test_actor);
  let timeout = Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(3)));

  let live_reply = live_actor
    .ask_with_timeout(Identify::new(101_u32), timeout)
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(3)))
    .expect("ask on live actor must succeed");
  let live_identity = live_reply.downcast_ref::<ActorIdentity>().expect("live ask reply must be ActorIdentity");
  assert_eq!(live_identity.correlation_id().downcast_ref::<u32>(), Some(&101_u32));
  assert_eq!(live_identity.actor_ref(), Some(&live_actor));

  let dead_ask = dead_actor.ask_with_timeout(Identify::new(202_u32), timeout);
  assert!(dead_ask.is_completed(), "an ask to a stopped actor completes at once");
  let dead_reply = dead_ask.try_await_result(Duration::ZERO);
  assert!(matches!(dead_reply, Err(AskError::AskTimedOut(_))), "{dead_reply:?}");

  spec.terminate();
}

// R5: `Identify` sent to a stopped actor replies `ActorIdentity(id, None)` from
// `dead_letters` and publishes neither `DeadLetter` nor `SuppressedDeadLetter`.
#[test]
fn r5_stopped_actor_replies_none_without_publishing_dead_letter() {
  let mut spec = FraktorSpec::new("IdentifyR5StoppedActor");
  let test_actor = spec.test_actor();
  let dead_letters = spec.system().dead_letters();
  let dead_actor = spawn_stopped_actor(&mut spec, &test_actor);

  let mut probe = TestProbe::new(spec.system_mut());
  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  dead_actor.tell(Identify::new(55_u64), probe.ref_handle());

  let identity: ActorIdentity = probe.expect_msg_type();
  assert_eq!(identity.correlation_id().downcast_ref::<u64>(), Some(&55_u64));
  assert_eq!(identity.actor_ref(), None);
  assert_eq!(probe.last_message().sender(), &dead_letters);

  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  spec.terminate();
}

// R6: an `Identify` queued right after `PoisonPill` in a stopping actor's mailbox
// is drained during stop cleanup into `ActorIdentity(id, None)` without publishing
// `DeadLetter` or `SuppressedDeadLetter`.
struct PassiveActor;

impl Actor for PassiveActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn r6_queued_identify_drained_after_poison_pill_replies_none_without_dead_letter() {
  let mut system = ActorSystem::new("IdentifyR6Drain", Arc::new(ChannelBoundary::new()));
  let target = system.actor_of(Props::new(|| PassiveActor));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  let replies: Arc<Mutex<Vec<(ActorRef, ActorIdentity)>>> = Arc::new(Mutex::new(Vec::new()));
  let replies_inbox = Arc::clone(&replies);
  let reply_collector =
    system.function_ref("r6-reply-collector", move |sender: Option<&ActorRef>, message: Message| {
      if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
        replies_inbox
          .lock()
          .unwrap()
          .push((sender.cloned().expect("an ActorIdentity carries its sender"), identity.clone()));
      }
    });

  let dead_events: Arc<Mutex<Vec<DeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let dead_inbox = Arc::clone(&dead_events);
  let dead_listener = system.function_ref("r6-dead-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<DeadLetter>() {
      dead_inbox.lock().unwrap().push(event.clone());
    }
  });
  system.event_stream().subscribe(Some(dead_listener), EventClass::of::<DeadLetter>());

  let suppressed_events: Arc<Mutex<Vec<SuppressedDeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let suppressed_inbox = Arc::clone(&suppressed_events);
  let suppressed_listener = system.function_ref("r6-suppressed-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<SuppressedDeadLetter>() {
      suppressed_inbox.lock().unwrap().push(event.clone());
    }
  });
  system.event_stream().subscribe(Some(suppressed_listener), EventClass::of::<SuppressedDeadLetter>());

  // Enqueue `PoisonPill` followed immediately by `Identify` before driving the executor.
  target.tell(PoisonPill, dead_letters.clone());
  target.tell(Identify::new(66_u64), reply_collector);
  system.run_until_idle();

  let recorded_replies = replies.lock().unwrap();
  assert_eq!(recorded_replies.len(), 1, "drained Identify must reply once");
  assert_eq!(recorded_replies[0].0, dead_letters);
  assert_eq!(recorded_replies[0].1.correlation_id().downcast_ref::<u64>(), Some(&66_u64));
  assert_eq!(recorded_replies[0].1.actor_ref(), None);

  assert!(dead_events.lock().unwrap().is_empty(), "drained Identify must not publish DeadLetter");
  assert!(suppressed_events.lock().unwrap().is_empty(), "drained Identify must not publish SuppressedDeadLetter");
  system.terminate();
}

// R7: `ActorSelection::tell(Identify::new(id), sender)` to a missing path replies
// `ActorIdentity(id, None)` from `dead_letters` without publishing `DeadLetter`.
#[test]
fn r7_unresolved_actor_selection_replies_none_without_dead_letter() {
  let system_name = "IdentifyR7Selection";
  let mut spec = FraktorSpec::new(system_name);
  let dead_letters = spec.system().dead_letters();
  let mut probe = TestProbe::new(spec.system_mut());
  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  let missing = actor_path(system_name, &["user", "does-not-exist"]);
  spec.system().actor_selection(&missing).tell(Identify::new(77_u64), probe.ref_handle());

  let identity: ActorIdentity = probe.expect_msg_type();
  assert_eq!(identity.correlation_id().downcast_ref::<u64>(), Some(&77_u64));
  assert_eq!(identity.actor_ref(), None);
  assert_eq!(probe.last_message().sender(), &dead_letters);

  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  spec.terminate();
}

// R8: direct `Identify` to `dead_letters` and `sender == dead_letters` (`noSender`):
// (a) `dead_letters.tell(Identify, probe)` -> `ActorIdentity(_, None)` and 0 `DeadLetter`.
// (b) `dead_letters.tell(Identify, dead_letters)` -> no loop; 1 `DeadLetter(ActorIdentity(_, None), dead_letters, dead_letters)`.
// (c) `live_actor.tell(Identify, dead_letters)` -> 1 `DeadLetter(ActorIdentity(_, Some(live_actor)), live_actor, dead_letters)`.
#[test]
fn r8_dead_letters_direct_identify_and_no_sender_reply_handling() {
  let mut spec = FraktorSpec::new("IdentifyR8DeadLetters");
  let dead_letters = spec.system().dead_letters();
  let live_actor = spec.system_mut().actor_of(echo_actor_props());

  let mut probe = TestProbe::new(spec.system_mut());
  let mut dead_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &dead_listener, EventClass::of::<DeadLetter>());
  let mut suppressed_listener = TestProbe::new(spec.system_mut());
  subscribe(&spec, &suppressed_listener, EventClass::of::<SuppressedDeadLetter>());

  // (a) `dead_letters` with a real sender.
  dead_letters.tell(Identify::new(81_u64), probe.ref_handle());
  let identity_a: ActorIdentity = probe.expect_msg_type();
  assert_eq!(identity_a.correlation_id().downcast_ref::<u64>(), Some(&81_u64));
  assert_eq!(identity_a.actor_ref(), None);
  assert_eq!(probe.last_message().sender(), &dead_letters);
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  // (b) `dead_letters` with `sender == dead_letters` (`noSender`) terminates in 1 hop.
  dead_letters.tell(Identify::new(82_u64), dead_letters.clone());
  let dead_b: DeadLetter = dead_listener.expect_msg_type();
  let identity_b =
    dead_b.message().downcast_ref::<ActorIdentity>().expect("dead letter payload for (b) must be ActorIdentity");
  assert_eq!(identity_b.correlation_id().downcast_ref::<u64>(), Some(&82_u64));
  assert_eq!(identity_b.actor_ref(), None);
  assert_eq!(dead_b.sender(), &dead_letters);
  assert_eq!(dead_b.recipient(), &dead_letters);
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  // (c) `live_actor` with `sender == dead_letters` (`noSender`) publishes 1 `DeadLetter`.
  live_actor.tell(Identify::new(83_u64), dead_letters.clone());
  let dead_c: DeadLetter = dead_listener.expect_msg_type();
  let identity_c =
    dead_c.message().downcast_ref::<ActorIdentity>().expect("dead letter payload for (c) must be ActorIdentity");
  assert_eq!(identity_c.correlation_id().downcast_ref::<u64>(), Some(&83_u64));
  assert_eq!(identity_c.actor_ref(), Some(&live_actor));
  assert_eq!(dead_c.sender(), &live_actor);
  assert_eq!(dead_c.recipient(), &dead_letters);
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));
  suppressed_listener.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  spec.terminate();
}

// R9: `Identify` sent to `/user` after `/user` is going down replies `ActorIdentity(id, None)`
// and publishes no `DeadLetter` or `SuppressedDeadLetter`.
#[test]
fn r9_down_user_guardian_replies_none_without_dead_letter() {
  let system_name = "IdentifyR9DownGuardian";
  let mut system = ActorSystem::new(system_name, Arc::new(ChannelBoundary::new()));
  system.actor_of_named(Props::new(|| PassiveActor), "child").expect("child starts");
  system.run_until_idle();

  // The system under test stops every function reference it owns before the
  // answer to this `Identify` is produced, so the witnesses live in a second
  // system that stays alive: its function references run on the thread that
  // posts to them, and so record the reply and the events the target
  // publishes while it terminates.
  let mut witness = ActorSystem::new("IdentifyR9Witness", Arc::new(ChannelBoundary::new()));
  let dead_letters = system.dead_letters();
  let replies: Arc<Mutex<Vec<(ActorRef, ActorIdentity)>>> = Arc::new(Mutex::new(Vec::new()));
  let replies_inbox = Arc::clone(&replies);
  let reply_collector =
    witness.function_ref("r9-reply-collector", move |sender: Option<&ActorRef>, message: Message| {
      if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
        replies_inbox
          .lock()
          .unwrap()
          .push((sender.cloned().expect("an ActorIdentity carries its sender"), identity.clone()));
      }
    });

  let dead_events: Arc<Mutex<Vec<DeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let dead_inbox = Arc::clone(&dead_events);
  let dead_listener = witness.function_ref("r9-dead-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<DeadLetter>() {
      dead_inbox.lock().unwrap().push(event.clone());
    }
  });
  system.event_stream().subscribe(Some(dead_listener), EventClass::of::<DeadLetter>());

  let suppressed_events: Arc<Mutex<Vec<SuppressedDeadLetter>>> = Arc::new(Mutex::new(Vec::new()));
  let suppressed_inbox = Arc::clone(&suppressed_events);
  let suppressed_listener = witness.function_ref("r9-suppressed-listener", move |_, message: Message| {
    if let Some(event) = message.downcast_ref::<SuppressedDeadLetter>() {
      suppressed_inbox.lock().unwrap().push(event.clone());
    }
  });
  system.event_stream().subscribe(Some(suppressed_listener), EventClass::of::<SuppressedDeadLetter>());

  let user_path = actor_path(system_name, &["user"]);
  system.actor_selection(&user_path).tell(PoisonPill, dead_letters.clone());
  assert!(system.run_one(), "PoisonPill to /user must be delivered");
  assert!(!system.is_terminated(), "system should still be shutting down while child stops");

  system.actor_selection(&user_path).tell(Identify::new(99_u64), reply_collector);
  system.run_until_idle();
  assert!(system.is_terminated(), "system must terminate after /user stops");

  let recorded_replies = replies.lock().unwrap();
  assert_eq!(recorded_replies.len(), 1, "Identify to down /user must reply once");
  assert_eq!(recorded_replies[0].0, dead_letters);
  assert_eq!(recorded_replies[0].1.correlation_id().downcast_ref::<u64>(), Some(&99_u64));
  assert_eq!(recorded_replies[0].1.actor_ref(), None);

  let dead_guard = dead_events.lock().unwrap();
  let identify_dead_letters: Vec<&DeadLetter> = dead_guard.iter().filter(|e| e.message().is::<Identify>()).collect();
  assert!(identify_dead_letters.is_empty(), "Identify to down /user must not publish DeadLetter");
  let suppressed_guard = suppressed_events.lock().unwrap();
  let identify_suppressed: Vec<&SuppressedDeadLetter> =
    suppressed_guard.iter().filter(|e| e.message().is::<Identify>()).collect();
  assert!(identify_suppressed.is_empty(), "Identify to down /user must not publish SuppressedDeadLetter");
  drop(recorded_replies);
  drop(dead_guard);
  drop(suppressed_guard);
  witness.terminate();
}

// R10: (a) `Identify` does not reset a finite `ReceiveTimeout` while still auto-replying
// `ActorIdentity(_, Some(self))`; (b) `FunctionRef` passes `Identify` directly to its
// handler without auto-replying.
#[derive(Clone)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn new(start: Duration) -> Self {
    Self(Arc::new(AtomicU64::new(start.as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct TimeoutWatcher {
  timeout: Duration,
  notify: ActorRef,
}

impl Actor for TimeoutWatcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(self.timeout));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      context.tell(&self.notify, "timeout-fired");
    };
    Ok(())
  }
}

#[test]
fn r10_identify_preserves_receive_timeout_and_function_ref_does_not_auto_reply() {
  let clock = ControlledClock::new(Duration::from_secs(10));
  let mut spec = FraktorSpec::with_setup(
    "IdentifyR10TimeoutAndFunctionRef",
    ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone()))),
  );

  // (a) `ReceiveTimeout` fires on schedule even while `Identify` messages arrive and reply.
  let mut timeout_probe = TestProbe::new(spec.system_mut());
  let notify_ref = timeout_probe.ref_handle();
  let target = spec
    .system_mut()
    .actor_of(Props::new(move || TimeoutWatcher { timeout: Duration::from_millis(1000), notify: notify_ref.clone() }));
  // The port starts an actor on its own run, so the clock is advanced only
  // after `pre_start` has set the timeout, as Pekko's `actorOf` would have
  // done before the first advance.
  spec.system_mut().run_until_idle();
  let mut id_probe = TestProbe::new(spec.system_mut());

  clock.advance(Duration::from_millis(400));
  target.tell(Identify::new(1001_u64), id_probe.ref_handle());
  let first: ActorIdentity = id_probe.expect_msg_type();
  assert_eq!(first.correlation_id().downcast_ref::<u64>(), Some(&1001_u64));
  assert_eq!(first.actor_ref(), Some(&target));

  clock.advance(Duration::from_millis(400));
  target.tell(Identify::new(1002_u64), id_probe.ref_handle());
  let second: ActorIdentity = id_probe.expect_msg_type();
  assert_eq!(second.correlation_id().downcast_ref::<u64>(), Some(&1002_u64));
  assert_eq!(second.actor_ref(), Some(&target));

  // Total elapsed is now 800ms; advancing 250ms crosses the original 1000ms deadline.
  clock.advance(Duration::from_millis(250));
  target.tell(Identify::new(1003_u64), id_probe.ref_handle());
  let third: ActorIdentity = id_probe.expect_msg_type();
  assert_eq!(third.correlation_id().downcast_ref::<u64>(), Some(&1003_u64));
  assert_eq!(third.actor_ref(), Some(&target));

  timeout_probe.expect_msg(&"timeout-fired");

  // (b) `FunctionRef` forwards `Identify` straight to its handler without auto-replying.
  let seen_by_fref: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
  let seen_inbox = Arc::clone(&seen_by_fref);
  let fref = spec.system_mut().function_ref("r10-fref", move |_: Option<&ActorRef>, message: Message| {
    if let Some(identify) = message.downcast_ref::<Identify>() {
      if let Some(id) = identify.message_id().downcast_ref::<u64>() {
        seen_inbox.lock().unwrap().push(*id);
      }
    }
  });
  let mut fref_probe = TestProbe::new(spec.system_mut());
  fref.tell(Identify::new(1099_u64), fref_probe.ref_handle());

  assert_eq!(*seen_by_fref.lock().unwrap(), vec![1099_u64]);
  fref_probe.expect_no_message(TestTimeFactor::from_env().dilated(no_message_window()));

  spec.terminate();
}

// ---------------------------------------------------------------------------
// R11: A panicking `FunctionRef` reply target on `Identify` auto-reply is
// caught by `FailureCatcher` and routed through supervision (live actor) or
// `guardian_failed` (guardian) instead of unwinding out of the executor.
// ---------------------------------------------------------------------------

#[test]
fn r11_panicking_function_ref_reply_is_caught_by_supervision_and_guardian_failure() {
  struct RecordingActor {
    seen: Arc<Mutex<Vec<String>>>,
  }

  impl Actor for RecordingActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      self.seen.lock().unwrap().push(message.payload_type_name().to_owned());
      Ok(())
    }
  }

  // (a) Live actor: panic in synchronous `function_ref` reply is caught and supervised,
  // keeping the system and sibling actors alive.
  let mut spec = FraktorSpec::new("IdentifyR11PanickingFunctionRefActor");
  let seen_by_user = Arc::new(Mutex::new(Vec::<String>::new()));
  let target = spec.system_mut().actor_of(Props::new({
    let seen = Arc::clone(&seen_by_user);
    move || RecordingActor { seen: Arc::clone(&seen) }
  }));
  let sibling = spec.system_mut().actor_of(echo_actor_props());
  let panicking_sender = spec.system_mut().function_ref("r11-panic-actor", |_: Option<&ActorRef>, _: Message| {
    panic!("simulated panic in Identify reply FunctionRef");
  });

  target.tell(Identify::new(1101_u64), panicking_sender);
  spec.system_mut().run_until_idle();

  assert!(
    !spec.system().is_terminated(),
    "a panicking FunctionRef reply on a live actor must be supervised rather than terminating the system"
  );
  assert!(
    seen_by_user.lock().unwrap().is_empty(),
    "Identify must still bypass user receive even when its reply FunctionRef panics"
  );

  let mut probe = TestProbe::new(spec.system_mut());
  sibling.tell(Identify::new(1102_u64), probe.ref_handle());
  let sibling_id: ActorIdentity = probe.expect_msg_type();
  assert_eq!(sibling_id.correlation_id().downcast_ref::<u64>(), Some(&1102_u64));
  assert_eq!(sibling_id.actor_ref(), Some(&sibling));

  target.tell(Identify::new(1103_u64), probe.ref_handle());
  let target_id: ActorIdentity = probe.expect_msg_type();
  assert_eq!(target_id.correlation_id().downcast_ref::<u64>(), Some(&1103_u64));
  assert_eq!(target_id.actor_ref(), Some(&target));

  spec.terminate();

  // (b) Guardian (`/user`): panic in synchronous `function_ref` reply is caught by
  // `FailureCatcher` and routed through `guardian_failed` without unwinding.
  let mut guardian_system =
    ActorSystem::new("IdentifyR11PanickingFunctionRefGuardian", Arc::new(ChannelBoundary::new()));
  guardian_system.actor_of_named(Props::new(|| PassiveActor), "child").expect("child starts");
  guardian_system.run_until_idle();
  let mut witness = ActorSystem::new("IdentifyR11Witness", Arc::new(ChannelBoundary::new()));
  let user_path = guardian_system.dead_letters().path().parent().with_child("user");
  let user_guardian = guardian_system.resolve_actor_ref(&user_path);
  let panicking_guardian_sender =
    guardian_system.function_ref("r11-panic-guardian", |_: Option<&ActorRef>, _: Message| {
      panic!("simulated panic in guardian Identify reply FunctionRef");
    });
  let replies = Arc::new(Mutex::new(Vec::new()));
  let reply_sink = Arc::clone(&replies);
  let after_sender = witness.function_ref("r11-after-guardian", move |sender: Option<&ActorRef>, message: Message| {
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      let id = *identity.correlation_id().downcast_ref::<u64>().expect("correlation id is u64");
      reply_sink.lock().unwrap().push((
        sender.cloned().expect("an ActorIdentity carries its sender"),
        id,
        identity.actor_ref().cloned(),
      ));
    }
  });

  // Enqueue both messages before driving the boundary: the first triggers
  // `guardian_failed` without unwinding, and the second observes `/user` down
  // and receives `ActorIdentity(_, None)` from `dead_letters`.
  user_guardian.tell(Identify::new(1104_u64), panicking_guardian_sender);
  user_guardian.tell(Identify::new(1105_u64), after_sender);
  guardian_system.run_until_idle();
  assert!(
    guardian_system.is_terminated(),
    "panicking FunctionRef reply on /user must trigger guardian_failed and shut down the system cleanly"
  );

  let dead_letters = guardian_system.dead_letters();
  assert_eq!(
    replies.lock().unwrap().as_slice(),
    &[(dead_letters, 1105_u64, None)],
    "after guardian_failed, subsequent Identify to /user must reply ActorIdentity(_, None) from dead_letters"
  );

  witness.terminate();
  guardian_system.terminate();
}
