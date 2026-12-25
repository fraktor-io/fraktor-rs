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

//! Actor-level integration tests for bounded mailbox `pushTimeOut` (#1512).
//!
//! Verifies Pekko v2.0.0 semantics (`dispatch/Mailbox.scala:581-595,628-653,729-750`,
//! `dispatch/Mailboxes.scala:220-226`, `reference.conf:689-694`):
//! - Positive `pushTimeOut` waits for room when full and delivers if drained in time.
//! - Expired `pushTimeOut` delivers `DeadLetter` on the sender's thread.
//! - Built-in `"bounded"` resolves without explicit registration and inherits `default-mailbox`.
//! - `"bounded-capacity:N"` refuses immediately (`pushTimeOut = 0`) regardless of `default-mailbox`.
//! - Negative (`PushTimeout::INFINITE`) waits until room opens or the mailbox closes.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory, UnwindCatcher};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const DEFAULT_MAILBOX_ID: &str = "pekko.actor.default-mailbox";

struct GatedActor {
  entered: mpsc::Sender<&'static str>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
  received: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for GatedActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
      let _ = self.entered.send(text);
      if text == "block" || text == "block-then-stop" {
        let _ = self.release.lock().unwrap().recv();
        if text == "block-then-stop" {
          let me = context.self_ref();
          context.stop(&me);
        }
      }
    }
    Ok(())
  }
}

fn pooled_system(settings: DispatchSettings) -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).expect("non-zero threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(settings);
  ActorSystem::with_setup_and_failure_catcher(
    "BoundedPushTimeoutSpec",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  )
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DeadLetterRecord {
  payload: Option<&'static str>,
  sender: ActorRef,
  recipient: ActorRef,
  thread_id: ThreadId,
}

fn subscribe_dead_letters(system: &mut ActorSystem) -> Arc<Mutex<Vec<DeadLetterRecord>>> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&log);
  let collector = system.function_ref("dead-letter-recorder", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let payload = letter.message().downcast_ref::<&'static str>().copied();
      sink.lock().unwrap().push(DeadLetterRecord {
        payload,
        sender: letter.sender().clone(),
        recipient: letter.recipient().clone(),
        thread_id: thread::current().id(),
      });
    }
  });
  system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
  log
}

fn gated_props(
  entered: mpsc::Sender<&'static str>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
  received: Arc<Mutex<Vec<&'static str>>>,
) -> Props {
  Props::new(move || GatedActor {
    entered: entered.clone(),
    release: Arc::clone(&release),
    received: Arc::clone(&received),
  })
}

#[test]
fn bounded_mailbox_waits_for_room_and_delivers_when_actor_drains_in_time() {
  let factor = TestTimeFactor::from_env();
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(
    "wait-500ms",
    MailboxDefinition::bounded(1, 0)
      .with_push_timeout(PushTimeout::from_duration(factor.dilated(Duration::from_millis(500)))),
  );
  let mut system = pooled_system(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(
    gated_props(entered_tx, Arc::new(Mutex::new(release_rx)), Arc::clone(&received)).with_mailbox("wait-500ms"),
  );
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("block", sender.clone());
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("block"));

  target.tell("queued", sender.clone());
  let waiting_sender = {
    thread::spawn(move || {
      let started = Instant::now();
      target.tell("waited", sender);
      started.elapsed()
    })
  };

  thread::sleep(factor.dilated(Duration::from_millis(40)));
  release_tx.send(()).unwrap();
  let elapsed = waiting_sender.join().expect("waiting sender returned");
  assert!(elapsed < factor.dilated(Duration::from_millis(450)), "sender woke when room opened, took {elapsed:?}");

  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("queued"));
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("waited"));
  assert!(dead_letters.lock().unwrap().is_empty(), "no dead letters when room opened in time");
  assert_eq!(*received.lock().unwrap(), ["block", "queued", "waited"]);
}

#[test]
fn bounded_mailbox_routes_overflow_to_dead_letters_on_sender_thread_after_push_timeout() {
  let push_timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(100));
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(
    "wait-100ms",
    MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::from_duration(push_timeout)),
  );
  let mut system = pooled_system(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(
    gated_props(entered_tx, Arc::new(Mutex::new(release_rx)), Arc::clone(&received)).with_mailbox("wait-100ms"),
  );
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("block", sender.clone());
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("block"));
  target.tell("fill", sender.clone());

  let (sender_thread_id, elapsed) = {
    let target = target.clone();
    let sender = sender.clone();
    thread::spawn(move || {
      let id = thread::current().id();
      let started = Instant::now();
      target.tell("overflow", sender);
      (id, started.elapsed())
    })
    .join()
    .expect("sender thread finished")
  };

  assert!(elapsed >= push_timeout, "sender waited at least push_timeout, took {elapsed:?}");
  let records = dead_letters.lock().unwrap().clone();
  assert_eq!(
    records,
    [DeadLetterRecord { payload: Some("overflow"), sender, recipient: target, thread_id: sender_thread_id }],
    "refused envelope must be routed to DeadLetters on the sender thread"
  );

  release_tx.send(()).unwrap();
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("fill"));
}

#[test]
fn builtin_bounded_mailbox_inherits_default_mailbox_push_timeout() {
  let push_timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(80));
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(
      DEFAULT_MAILBOX_ID,
      MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::from_duration(push_timeout)),
    )
    .set_mailbox_kind(DEFAULT_MAILBOX_ID, MailboxKind::Unbounded);
  let mut system = pooled_system(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system
    .actor_of(gated_props(entered_tx, Arc::new(Mutex::new(release_rx)), Arc::clone(&received)).with_mailbox("bounded"));
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("block", sender.clone());
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("block"));
  target.tell("fill", sender.clone());

  let started = Instant::now();
  let caller_thread = thread::current().id();
  target.tell("overflow-builtin", sender);
  let elapsed = started.elapsed();

  assert!(elapsed >= push_timeout, "built-in bounded waited for default pushTimeOut, took {elapsed:?}");
  let records = dead_letters.lock().unwrap().clone();
  assert_eq!(records.len(), 1);
  assert_eq!(records[0].payload, Some("overflow-builtin"));
  assert_eq!(records[0].thread_id, caller_thread);

  release_tx.send(()).unwrap();
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("fill"));
}

#[test]
fn bounded_capacity_id_refuses_immediately_even_when_default_mailbox_waits() {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(10, 0).with_push_timeout(PushTimeout::DEFAULT))
    .set_mailbox_kind(DEFAULT_MAILBOX_ID, MailboxKind::Unbounded);
  let mut system = pooled_system(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(
    gated_props(entered_tx, Arc::new(Mutex::new(release_rx)), Arc::clone(&received)).with_mailbox("bounded-capacity:1"),
  );
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("block", sender.clone());
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("block"));
  target.tell("fill", sender.clone());

  let started = Instant::now();
  let caller_thread = thread::current().id();
  target.tell("overflow-immediate", sender);
  let elapsed = started.elapsed();

  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(1));
  assert!(elapsed < limit, "bounded-capacity:N must refuse immediately, took {elapsed:?}");
  let records = dead_letters.lock().unwrap().clone();
  assert_eq!(records.len(), 1);
  assert_eq!(records[0].payload, Some("overflow-immediate"));
  assert_eq!(records[0].thread_id, caller_thread);

  release_tx.send(()).unwrap();
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("fill"));
}

#[test]
fn infinite_push_timeout_waits_until_mailbox_closes_and_dead_letters() {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("wait-forever", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::INFINITE));
  let mut system = pooled_system(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(
    gated_props(entered_tx, Arc::new(Mutex::new(release_rx)), Arc::clone(&received)).with_mailbox("wait-forever"),
  );
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("block-then-stop", sender.clone());
  assert_eq!(
    entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))),
    Ok("block-then-stop")
  );
  target.tell("fill", sender.clone());

  let (started_tx, started_rx) = mpsc::channel();
  let tell_finished = Arc::new(AtomicBool::new(false));
  let waiting_sender = {
    let target = target.clone();
    let sender = sender.clone();
    let tell_finished = Arc::clone(&tell_finished);
    thread::spawn(move || {
      let started = Instant::now();
      started_tx.send(()).unwrap();
      target.tell("blocked-until-stop", sender);
      tell_finished.store(true, Ordering::Release);
      started.elapsed()
    })
  };

  assert_eq!(started_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok(()));
  let hold = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  thread::sleep(hold);
  assert!(
    !tell_finished.load(Ordering::Acquire),
    "infinite pushTimeOut sender must still be blocked before the mailbox closes"
  );
  assert!(dead_letters.lock().unwrap().is_empty(), "no dead letters may be published before the mailbox closes");
  release_tx.send(()).unwrap();
  let elapsed = waiting_sender.join().expect("waiting sender woken by close");
  assert!(elapsed >= hold / 2, "infinite pushTimeOut must wait until mailbox closes, took {elapsed:?}");

  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(2));
  let found = loop {
    let records = dead_letters.lock().unwrap().clone();
    if records.iter().any(|r| r.payload == Some("blocked-until-stop") && r.sender == sender && r.recipient == target) {
      break true;
    }
    if Instant::now() >= deadline {
      break false;
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
  };
  assert!(
    found,
    "blocked sender's envelope must be routed to DeadLetters when stopped: {:?}",
    dead_letters.lock().unwrap()
  );
}

#[test]
fn bounded_control_aware_mailbox_honors_push_timeout_on_overflow() {
  let push_timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(80));
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(
    "pekko.actor.mailbox.bounded-control-aware-queue-based",
    MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::from_duration(push_timeout)),
  );
  let mut system = pooled_system(settings);
  let dead_letters = subscribe_dead_letters(&mut system);
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let received = Arc::new(Mutex::new(Vec::new()));
  let target = system.actor_of(
    gated_props(entered_tx, Arc::new(Mutex::new(release_rx)), Arc::clone(&received))
      .with_mailbox("pekko.actor.mailbox.bounded-control-aware-queue-based"),
  );
  let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});

  target.tell("block", sender.clone());
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("block"));
  target.tell("fill", sender.clone());

  let started = Instant::now();
  let caller_thread = thread::current().id();
  target.tell("overflow-control-aware", sender);
  let elapsed = started.elapsed();

  assert!(elapsed >= push_timeout, "bounded-control-aware must wait pushTimeOut, took {elapsed:?}");
  let records = dead_letters.lock().unwrap().clone();
  assert_eq!(records.len(), 1);
  assert_eq!(records[0].payload, Some("overflow-control-aware"));
  assert_eq!(records[0].thread_id, caller_thread);

  release_tx.send(()).unwrap();
  assert_eq!(entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok("fill"));
}
