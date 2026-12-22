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

//! Pekko v2.0.0 `CallingThreadDispatcher` contract tests for the three
//! compatibility divergences tracked in #1831 (to be resolved by #1224 PR 4/5):
//!
//! 1. `CallingThreadDispatcher.scala:144-150, 310-336`: a `tell` from another
//!    thread while a different thread holds the system's permit must run
//!    synchronously on the sending thread before `tell` returns, without
//!    deadlocking when a relay actor joins that sending thread (#1257).
//! 2. `CallingThreadDispatcher.scala:152-160, 209-221`: after a deferred send
//!    followed by `suspend` and `resume`, the thread that resumes the actor
//!    must drain the queued messages immediately without waiting for a later
//!    drive.
//! 3. `CallingThreadDispatcher.scala:232-246`: while spawning a calling-thread
//!    test actor, a `tell` to another calling-thread actor must run
//!    synchronously on the sending thread before `tell` returns.

use core::any::Any;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const WAIT: Duration = Duration::from_secs(5);

struct Recorded {
  messages: Vec<i64>,
  threads: Vec<ThreadId>,
}

type SharedLog = Arc<Mutex<Recorded>>;

fn new_log() -> SharedLog {
  Arc::new(Mutex::new(Recorded { messages: Vec::new(), threads: Vec::new() }))
}

struct RecordingActor {
  log: SharedLog,
}

impl Actor for RecordingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&value) = message.downcast_ref::<i64>() {
      // Exercise a reentrant system API call (`Executor::lend`) while running
      // under per-actor `ctdLock` (even when another thread holds the permit).
      assert!(!context.system().is_actor_terminated(&context.self_ref()));
      let mut log = self.log.lock().unwrap();
      log.messages.push(value);
      log.threads.push(thread::current().id());
    };
    Ok(())
  }
}

struct RelayOutcome {
  messages_immediately_after_tell: Vec<i64>,
  threads_immediately_after_tell: Vec<ThreadId>,
  sender_thread: ThreadId,
}

struct RelayActor {
  target: ActorRef,
  target_log: SharedLog,
  outcome: Arc<Mutex<Option<RelayOutcome>>>,
}

impl Actor for RelayActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let target = self.target.clone();
    let target_log = Arc::clone(&self.target_log);
    let (done_tx, done_rx) = channel();
    let handle = thread::spawn(move || {
      let sender_thread = thread::current().id();
      target.tell(1_i64, target.clone());
      let log = target_log.lock().unwrap();
      let _ = done_tx.send(RelayOutcome {
        messages_immediately_after_tell: log.messages.clone(),
        threads_immediately_after_tell: log.threads.clone(),
        sender_thread,
      });
    });
    if let Ok(observed) = done_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)) {
      handle.join().expect("relay sender thread must not panic");
      *self.outcome.lock().unwrap() = Some(observed);
    };
    Ok(())
  }
}

#[test]
fn tell_while_another_thread_holds_permit_runs_synchronously_on_sender_thread_without_deadlock() {
  let mut spec = FraktorSpec::new("CallingThreadIssue1831PermitTell");
  let target_log = new_log();
  let target = spec.system_mut().actor_of(
    Props::new({
      let log = Arc::clone(&target_log);
      move || RecordingActor { log: Arc::clone(&log) }
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
  );
  let outcome = Arc::new(Mutex::new(None));
  let relay = spec.system_mut().actor_of(Props::new({
    let target_log = Arc::clone(&target_log);
    let outcome = Arc::clone(&outcome);
    move || RelayActor { target: target.clone(), target_log: Arc::clone(&target_log), outcome: Arc::clone(&outcome) }
  }));
  spec.system_mut().run_until_idle();

  relay.tell("go", relay.clone());
  spec.system_mut().run_until_idle();

  let observed = outcome.lock().unwrap().take().expect("relay completed and joined sender thread");
  spec.terminate();

  assert_eq!(
    observed.messages_immediately_after_tell,
    vec![1_i64],
    "target.tell must run target.receive synchronously before returning (CallingThreadDispatcher.scala:144-150, 310-336)"
  );
  assert_eq!(
    observed.threads_immediately_after_tell,
    vec![observed.sender_thread],
    "target.receive must execute on the sending thread"
  );
}

struct BlockerActor {
  entered: Mutex<Sender<()>>,
  release: Mutex<Receiver<()>>,
}

impl Actor for BlockerActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.entered.lock().unwrap().send(()).unwrap();
    self.release.lock().unwrap().recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("test releases blocker");
    Ok(())
  }
}

struct FailingParent {
  target_log: SharedLog,
  target_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for FailingParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let log = Arc::clone(&self.target_log);
    let target = context
      .actor_of(
        Props::new(move || RecordingActor { log: Arc::clone(&log) }).with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
        "target",
      )
      .expect("target starts");
    *self.target_slot.lock().unwrap() = Some(target);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "fail", "parent fails on purpose to suspend child");
    Ok(())
  }
}

struct SuspendedSendObservation {
  sender_thread: ThreadId,
  unprocessed_before_resume: bool,
}

struct ResumingGrandParent {
  target_log: SharedLog,
  target_slot: Arc<Mutex<Option<ActorRef>>>,
  parent_slot: Arc<Mutex<Option<ActorRef>>>,
  suspended_send: Arc<Mutex<Option<SuspendedSendObservation>>>,
}

impl Actor for ResumingGrandParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let target_log = Arc::clone(&self.target_log);
    let target_slot = Arc::clone(&self.target_slot);
    let parent = context
      .actor_of(
        Props::new(move || FailingParent {
          target_log: Arc::clone(&target_log),
          target_slot: Arc::clone(&target_slot),
        })
        .with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
        "parent",
      )
      .expect("parent starts");
    *self.parent_slot.lock().unwrap() = Some(parent);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let target_slot = Arc::clone(&self.target_slot);
    let target_log = Arc::clone(&self.target_log);
    let suspended_send = Arc::clone(&self.suspended_send);
    SupervisorStrategy::one_for_one(10).with_decider(move |_, _| {
      // Target is currently suspended because its parent failed; enqueue 4
      // from another thread before resuming and verify 4 stays unprocessed
      // until resume drains it on the resuming thread
      // (CallingThreadDispatcher.scala:152-160).
      if let Some(target) = target_slot.lock().unwrap().clone() {
        let (done_tx, done_rx) = channel();
        let handle = thread::spawn(move || {
          let sender_thread = thread::current().id();
          target.tell(4_i64, target.clone());
          let _ = done_tx.send(sender_thread);
        });
        if let Ok(sender_thread) = done_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)) {
          handle.join().expect("suspended sender thread must not panic");
          let unprocessed_before_resume = !target_log.lock().unwrap().messages.contains(&4_i64);
          *suspended_send.lock().unwrap() = Some(SuspendedSendObservation { sender_thread, unprocessed_before_resume });
        }
      }
      Directive::Resume
    })
  }
}

#[test]
fn resume_after_deferral_and_suspend_drains_queued_messages_on_resuming_thread() {
  let mut spec = FraktorSpec::new("CallingThreadIssue1831ResumeAfterDeferral");
  let target_log = new_log();
  let target_slot = Arc::new(Mutex::new(None));
  let parent_slot = Arc::new(Mutex::new(None));
  let suspended_send = Arc::new(Mutex::new(None));

  spec.system_mut().actor_of(
    Props::new({
      let target_log = Arc::clone(&target_log);
      let target_slot = Arc::clone(&target_slot);
      let parent_slot = Arc::clone(&parent_slot);
      let suspended_send = Arc::clone(&suspended_send);
      move || ResumingGrandParent {
        target_log: Arc::clone(&target_log),
        target_slot: Arc::clone(&target_slot),
        parent_slot: Arc::clone(&parent_slot),
        suspended_send: Arc::clone(&suspended_send),
      }
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
  );

  let (entered_tx, entered_rx) = channel();
  let (release_tx, release_rx) = channel();
  let blocker_parts = Arc::new(Mutex::new(Some((Mutex::new(entered_tx), Mutex::new(release_rx)))));
  let blocker = spec.system_mut().actor_of(Props::new(move || {
    let (entered, release) = blocker_parts.lock().unwrap().take().expect("blocker starts once");
    BlockerActor { entered, release }
  }));
  spec.system_mut().run_until_idle();

  let target = target_slot.lock().unwrap().clone().expect("target started");
  let parent = parent_slot.lock().unwrap().clone().expect("parent started");

  // Hold the system permit on another thread while a separate thread sends 2
  // to target so this thread can always release the blocker without deadlocking.
  blocker.tell("block", blocker.clone());
  let system = spec.system().downgrade();
  let holder = thread::spawn(move || {
    system.run_one();
  });
  entered_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("blocker holds permit");

  let (sent_two_tx, sent_two_rx) = channel();
  let sender_two = thread::spawn({
    move || {
      target.tell(2_i64, target.clone());
      let _ = sent_two_tx.send(());
    }
  });
  let sent_two_finished = sent_two_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).is_ok();

  release_tx.send(()).unwrap();
  holder.join().expect("holder thread finished");
  assert!(sent_two_finished, "sending 2 while another thread held the permit must not block");
  sender_two.join().expect("sender thread for 2 finished");

  // Trigger parent failure -> suspends target -> grandparent enqueues 4 from
  // another thread while suspended and resumes parent -> parent resumes
  // target, all on the current thread without driving the manual executor.
  let resuming_thread = thread::current().id();
  parent.tell("fail", parent.clone());

  let (messages_after_resume, threads_after_resume) = {
    let log = target_log.lock().unwrap();
    (log.messages.clone(), log.threads.clone())
  };
  let suspended_observation = suspended_send.lock().unwrap().take();
  spec.terminate();

  let suspended_observation =
    suspended_observation.expect("sending 4 from another thread while suspended must not deadlock");
  assert!(
    suspended_observation.unprocessed_before_resume,
    "message 4 queued while suspended must remain unprocessed until resume"
  );
  assert_eq!(
    messages_after_resume,
    vec![2_i64, 4_i64],
    "resume must drain queued messages immediately on the resuming thread (CallingThreadDispatcher.scala:152-160, 209-221)"
  );
  assert_ne!(suspended_observation.sender_thread, resuming_thread);
  assert_eq!(
    threads_after_resume.last().copied(),
    Some(resuming_thread),
    "message queued by another thread while suspended must run on the resuming thread"
  );
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct SendDuringSpawnSink {
  other: ActorRef,
  other_log: SharedLog,
  target_name: &'static str,
  triggered: AtomicBool,
  handled_before_tell_returned: AtomicBool,
}

impl EventSink for SendDuringSpawnSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Debug
      && event.message().is_some_and(|text| text.contains("now supervising "))
      && event.message().is_some_and(|text| text.contains(self.target_name))
      && !self.triggered.swap(true, Ordering::SeqCst)
    {
      self.other.tell(99_i64, self.other.clone());
      let handled = self.other_log.lock().unwrap().messages.contains(&99_i64);
      self.handled_before_tell_returned.store(handled, Ordering::SeqCst);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[test]
fn tell_to_other_calling_thread_actor_during_test_actor_spawn_runs_synchronously() {
  let setup = ActorSystemSetup::empty().and(DebugSettings::defaults().with_lifecycle(true));
  let mut spec = FraktorSpec::with_setup("CallingThreadIssue1831SpawnTell", setup);
  let other_log = new_log();
  let other = spec.system_mut().actor_of(
    Props::new({
      let log = Arc::clone(&other_log);
      move || RecordingActor { log: Arc::clone(&log) }
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
  );
  spec.system_mut().run_until_idle();

  let sink = Arc::new(SendDuringSpawnSink {
    other,
    other_log: Arc::clone(&other_log),
    target_name: "spawned-test-actor",
    triggered: AtomicBool::new(false),
    handled_before_tell_returned: AtomicBool::new(false),
  });
  spec.system_mut().set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);

  let handle = ActorHandle::new();
  let props = Props::new(|| IdleActor).with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
  spec
    .system()
    .downgrade()
    .try_spawn_test_actor(None, props, Some("spawned-test-actor"), handle)
    .expect("calling-thread test actor spawns");

  let triggered = sink.triggered.load(Ordering::SeqCst);
  let handled_before_tell_returned = sink.handled_before_tell_returned.load(Ordering::SeqCst);
  spec.terminate();

  assert!(triggered, "lifecycle debug event sink must fire during test actor spawn");
  assert!(
    handled_before_tell_returned,
    "tell to an unrelated calling-thread actor during test actor spawn must run synchronously before tell returns (CallingThreadDispatcher.scala:232-246)"
  );
}
