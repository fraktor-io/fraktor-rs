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

//! Replays the named runs of `crates/actor/kernel/specs/impl/calling_thread_dispatch_impl.qnt`
//! from `calling_thread_dispatch_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py calling_thread_dispatch`) on a real
//! actor of the calling-thread dispatcher (#259).
//!
//! The target is a child of a parent that resumes it when it fails, in a
//! `FraktorSpec` system, which knows the calling-thread dispatcher. The
//! target records each number it handles, and the handler of an odd number
//! below `ECHO` tells the target that number plus `ECHO` from inside
//! `receive`. `send` tells the target from the test thread and records the
//! number in `returnedUnprocessed` when `tell` returns before the target has
//! handled it; a panic of the sending thread sets `senderFailed`.
//! `holdPermit` makes another thread hold the system's permit: it runs one
//! message of a blocker actor whose `receive` waits until `releasePermit`.
//! `drive` and `resume` drive the system on the test thread; `suspend` makes
//! the target fail, so it waits for its parent, which has not run yet.
//! `process` and `finishRun` are the steps of a run that the target takes
//! inside the call that started it; the replay compares the model only once
//! the model's run has finished (`runner` is `"none"`).
//!
//! The negative controls replay the copies of the spec that keep each
//! mistake the design avoids; each diverges at the step that shows it.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const ECHO: i64 = 10;
const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  processed: Vec<i64>,
  returned_unprocessed: Vec<i64>,
  sender_failed: bool,
  ran_inside_direct: bool,
  spawned: bool,
  started_without_handle: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  runner: String,
  processed: Vec<i64>,
  returned_unprocessed: Vec<i64>,
  sender_failed: bool,
  ran_inside_direct: bool,
  spawned: bool,
  started_without_handle: bool,
}

impl Row {
  fn state(&self) -> Observed {
    Observed {
      processed: self.processed.clone(),
      returned_unprocessed: self.returned_unprocessed.clone(),
      sender_failed: self.sender_failed,
      ran_inside_direct: self.ran_inside_direct,
      spawned: self.spawned,
      started_without_handle: self.started_without_handle,
    }
  }
}

/// The step at which the actor left the model, and both states there.
struct Diverged {
  step: String,
  states: Box<(Observed, Observed)>,
}

/// Records the numbers it handles, as its handler for each ends, and the
/// thread that handled each; tells itself `m + ECHO` for an odd `m` below
/// `ECHO`, and fails on `"fail"`.
struct Target {
  processed: Arc<Mutex<Vec<i64>>>,
  threads: Arc<Mutex<Vec<thread::ThreadId>>>,
}

impl Actor for Target {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "fail", "the target fails on purpose");
    if let Some(&number) = message.downcast_ref::<i64>() {
      if number < ECHO && number % 2 == 1 {
        context.self_ref().tell(number + ECHO, context.self_ref());
      }
      // Recorded once the handler is done: a send that ran the actor inside
      // the handler records its message first.
      self.processed.lock().unwrap().push(number);
      self.threads.lock().unwrap().push(thread::current().id());
    };
    Ok(())
  }
}

/// Starts the target on the calling-thread dispatcher and resumes it when it
/// fails.
struct Parent {
  processed: Arc<Mutex<Vec<i64>>>,
  threads: Arc<Mutex<Vec<thread::ThreadId>>>,
  target: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let processed = Arc::clone(&self.processed);
    let threads = Arc::clone(&self.threads);
    let props = Props::new(move || Target { processed: Arc::clone(&processed), threads: Arc::clone(&threads) })
      .with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
    let target = context.actor_of(props, "target").expect("the target starts");
    *self.target.lock().unwrap() = Some(target);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(10).with_decider(|_, _| Directive::Resume)
  }
}

/// Holds the system's permit while its `receive` waits for the release.
struct Blocker {
  entered: Mutex<Sender<()>>,
  release: Mutex<Receiver<()>>,
}

impl Actor for Blocker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.entered.lock().unwrap().send(()).unwrap();
    self
      .release
      .lock()
      .unwrap()
      .recv_timeout(TestTimeFactor::from_env().dilated(WAIT))
      .expect("the replay releases the blocker");
    Ok(())
  }
}

struct Replay {
  spec: FraktorSpec,
  target: ActorRef,
  blocker: ActorRef,
  processed: Arc<Mutex<Vec<i64>>>,
  threads: Arc<Mutex<Vec<thread::ThreadId>>>,
  entered: Receiver<()>,
  release: Sender<()>,
  holder: Option<JoinHandle<()>>,
  observed: Observed,
}

impl Replay {
  fn new() -> Self {
    let mut spec = FraktorSpec::new("CallingThreadDispatchMbt");
    let processed = Arc::new(Mutex::new(Vec::new()));
    let threads = Arc::new(Mutex::new(Vec::new()));
    let slot = Arc::new(Mutex::new(None));
    spec.system_mut().actor_of(Props::new({
      let processed = Arc::clone(&processed);
      let threads = Arc::clone(&threads);
      let slot = Arc::clone(&slot);
      move || Parent { processed: Arc::clone(&processed), threads: Arc::clone(&threads), target: Arc::clone(&slot) }
    }));
    let (entered_sender, entered) = channel();
    let (release, release_receiver) = channel();
    let entered_sender = Mutex::new(entered_sender);
    let release_receiver = Mutex::new(release_receiver);
    let blocker_parts = Arc::new(Mutex::new(Some((entered_sender, release_receiver))));
    let blocker = spec.system_mut().actor_of(Props::new(move || {
      let (entered, release) = blocker_parts.lock().unwrap().take().expect("the blocker starts once");
      Blocker { entered, release }
    }));
    spec.system_mut().run_until_idle();
    let target = slot.lock().unwrap().clone().expect("the parent started the target");
    let observed = Observed {
      processed: Vec::new(),
      returned_unprocessed: Vec::new(),
      sender_failed: false,
      ran_inside_direct: false,
      spawned: false,
      started_without_handle: false,
    };
    Self { spec, target, blocker, processed, threads, entered, release, holder: None, observed }
  }

  /// Sends from the test thread for `T1` and from a thread of its own for
  /// `T2`.
  fn send(&mut self, thread_name: &str, number: i64) {
    let target = self.target.clone();
    let sent = if thread_name == "T1" {
      catch_unwind(AssertUnwindSafe(|| target.tell(number, target.clone()))).is_ok()
    } else {
      thread::spawn(move || target.tell(number, target.clone())).join().is_ok()
    };
    if !sent {
      self.observed.sender_failed = true;
      return;
    }
    if !self.processed.lock().unwrap().contains(&number) {
      self.observed.returned_unprocessed.push(number);
      self.observed.returned_unprocessed.sort_unstable();
    }
  }

  fn hold_permit(&mut self) {
    self.blocker.tell("block", self.blocker.clone());
    let system = self.spec.system().downgrade();
    self.holder = Some(thread::spawn(move || {
      system.run_one();
    }));
    self.entered.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("the blocker holds the permit");
  }

  fn release_permit(&mut self) {
    self.release.send(()).unwrap();
    self.holder.take().expect("a thread holds the permit").join().expect("the holding thread ends");
  }

  /// Resumes the target on the test thread: drives only the parent's run,
  /// whose `Resume` reaches the target, so that what the target handles in
  /// this step it handles inside the resume, on the test thread, and not in
  /// a later drive (`CallingThreadDispatcher.resume` runs the queue, :209-221).
  fn resume(&mut self) {
    let handled = self.threads.lock().unwrap().len();
    self.spec.system().downgrade().run_one();
    let threads = self.threads.lock().unwrap();
    assert!(
      threads[handled..].iter().all(|id| *id == thread::current().id()),
      "the target handled a message on another thread than the one that resumed it"
    );
  }

  /// `TestActorRef.receive`: the target handles `number` outside its
  /// mailbox, with its cell out. A run it starts from inside panics (the
  /// kernel's I1).
  fn direct_receive(&mut self, number: i64) {
    let (target, sender) = (self.target.clone(), self.spec.system().dead_letters());
    let system = self.spec.system().downgrade();
    if catch_unwind(AssertUnwindSafe(|| system.receive_directly(&target, Message::new(number), sender))).is_err() {
      self.observed.ran_inside_direct = true;
    }
  }

  /// Spawns a test actor on the calling-thread dispatcher and reads at once,
  /// without driving the system, whether its handle saw the start.
  fn spawn(&mut self) {
    let handle = ActorHandle::new();
    let props =
      Props::new(|| Target { processed: Arc::new(Mutex::new(Vec::new())), threads: Arc::new(Mutex::new(Vec::new())) })
        .with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
    self.spec.system().downgrade().try_spawn_test_actor(None, props, None, handle.clone()).expect("the actor spawns");
    self.observed.spawned = true;
    self.observed.started_without_handle = !handle.has_started();
  }

  fn step(&mut self, action: &str) {
    let (name, arguments) = action.split_once('(').unwrap_or((action, ""));
    match name {
      | "init" | "process" | "finishRun" => {},
      | "send" => {
        let (thread_name, number) = arguments.trim_end_matches(')').split_once(',').unwrap();
        self.send(thread_name.trim().trim_matches('"'), number.trim().parse().unwrap());
      },
      | "holdPermit" => self.hold_permit(),
      | "releasePermit" => self.release_permit(),
      | "drive" => self.spec.system_mut().run_until_idle(),
      | "resume" => self.resume(),
      | "suspend" => self.target.tell("fail", self.target.clone()),
      | "directReceive" => {
        let number = arguments.trim_end_matches(')').rsplit(',').next().unwrap().trim().parse().unwrap();
        self.direct_receive(number);
      },
      | "spawn" => self.spawn(),
      | other => panic!("unmapped Quint action {other}"),
    }
  }

  fn observe(&self) -> Observed {
    Observed { processed: self.processed.lock().unwrap().clone(), ..self.observed.clone() }
  }
}

/// The runs of a fixture; a mutant keeps only the run it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  send_runs_on_the_sender_test: Option<Vec<Row>>,
  reentrant_send_is_deferred_test: Option<Vec<Row>>,
  send_from_another_thread_while_permit_taken_test: Option<Vec<Row>>,
  suspended_send_runs_on_resume_test: Option<Vec<Row>>,
  direct_receive_queues_the_self_send_test: Option<Vec<Row>>,
  spawn_starts_with_the_handle_test: Option<Vec<Row>>,
}

/// Lets a thread that still holds the permit go before the system ends, for
/// a replay that stopped between `holdPermit` and `releasePermit`.
impl Drop for Replay {
  fn drop(&mut self) {
    if self.holder.is_some() {
      self.release_permit();
    }
  }
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("the Quint fixture decodes");
  [
    ("sendRunsOnTheSenderTest", runs.send_runs_on_the_sender_test),
    ("reentrantSendIsDeferredTest", runs.reentrant_send_is_deferred_test),
    ("sendFromAnotherThreadWhilePermitTakenTest", runs.send_from_another_thread_while_permit_taken_test),
    ("suspendedSendRunsOnResumeTest", runs.suspended_send_runs_on_resume_test),
    ("directReceiveQueuesTheSelfSendTest", runs.direct_receive_queues_the_self_send_test),
    ("spawnStartsWithTheHandleTest", runs.spawn_starts_with_the_handle_test),
  ]
  .into_iter()
  .filter_map(|(run, rows)| rows.map(|rows| (run, rows)))
  .collect()
}

fn replay(rows: &[Row]) -> Result<(), Diverged> {
  let mut replay = Replay::new();
  for row in rows {
    replay.step(&row.action);
    if row.runner != "none" {
      continue;
    }
    let actor = replay.observe();
    if actor != row.state() {
      return Err(Diverged { step: row.action.clone(), states: Box::new((row.state(), actor)) });
    }
  }
  Ok(())
}

fn assert_rejected(json: &str, steps: &[&str]) {
  for (run, rows) in runs(json) {
    match replay(&rows) {
      | Err(Diverged { step, .. }) if steps.iter().any(|expected| step.starts_with(expected)) => {},
      | Ok(()) => panic!("{run}: the actor follows the copy with the mistake"),
      | Err(Diverged { step, states }) => {
        panic!("{run}: the actor must leave the copy at one of {steps:?}, left at {step}: (model, actor) = {states:?}")
      },
    }
  }
}

#[test]
fn calling_thread_dispatch_replays_the_selected_runs() {
  for (run, rows) in runs(include_str!("calling_thread_dispatch_traces.json")) {
    if let Err(Diverged { step, states }) = replay(&rows) {
      panic!("{run}: the actor left the model at {step}: (model, actor) = {states:?}");
    }
  }
}

#[test]
fn calling_thread_dispatch_rejects_the_submitted_send() {
  assert_rejected(include_str!("calling_thread_dispatch_always_submit_traces.json"), &["send"]);
}

#[test]
fn calling_thread_dispatch_rejects_the_nested_run() {
  assert_rejected(include_str!("calling_thread_dispatch_nested_run_traces.json"), &["finishRun"]);
}

#[test]
fn calling_thread_dispatch_rejects_the_run_while_suspended() {
  assert_rejected(include_str!("calling_thread_dispatch_run_while_suspended_traces.json"), &["finishRun"]);
}

#[test]
fn calling_thread_dispatch_rejects_the_idle_resume() {
  assert_rejected(include_str!("calling_thread_dispatch_resume_idle_traces.json"), &["resume"]);
}

#[test]
fn calling_thread_dispatch_rejects_the_sender_entering_the_system() {
  assert_rejected(include_str!("calling_thread_dispatch_sender_enters_traces.json"), &["send"]);
}

#[test]
fn calling_thread_dispatch_rejects_the_run_inside_a_direct_receive() {
  assert_rejected(include_str!("calling_thread_dispatch_run_inside_direct_traces.json"), &["directReceive"]);
}

#[test]
fn calling_thread_dispatch_rejects_the_start_before_the_handle() {
  assert_rejected(include_str!("calling_thread_dispatch_start_before_handle_traces.json"), &["spawn"]);
}
