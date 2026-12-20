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

//! Replays runs of `specs/mailbox_close_drain.qnt` on the executor (#739).
//!
//! The traces come from `tests/mailbox_close_drain_traces.json`, written by
//! `scripts/quint_run_fixtures.py`; each state keeps the action that led to it.
//! A run of the model is one stop of the reproduction of #323, so the replay
//! reads the run's actions to set the stop up and then lets the executor do
//! the rest:
//!
//! - the first action fixes the system messages around the stop: `baseline`
//!   and `current` send `stop` and `batch1`, `init` adds `batch2` and
//!   `batchStop`, and `withChild` gives the actor a child to wait for;
//! - each `sendBeforeSeal` is one system message the stop hook sends
//!   (`queued1` is `Create`, `queued2` is `Suspend`), and `finishHook(true)`
//!   makes the hook fail after it has sent them;
//! - `sendAfterSeal` sends `closed` (a `Recreate`) to the closed mailbox when
//!   dead letters have received as many messages as the model had observed
//!   before that action;
//! - `childFinishes` is the child's notice, after which the replay sends
//!   `batch2` at once, as the model's fixture does.
//!
//! At the end of each run the order of dead letters, by the model's ids, the
//! failure of the hook, and the number of stop hooks are compared with the
//! model's last state. `currentOrderTest` is the model's record of the order
//! before #323 (`OneAtATime`), so the executor must not match it.
//!
//! In `childWaitTest` the model lets the child's notice arrive while `batch1`
//! still waits in the earlier drain. The executor's manual dispatcher runs the
//! child after that drain has finished, which the model also allows; the end
//! state is the same.
//!
//! `openUnwindTest` is not replayed here: the executor has no system message
//! whose invocation unwinds while the mailbox stays open.
//! `dispatch/mailbox/run_test.rs`
//! (`issue323_open_unwind_runs_the_old_system_tail_before_a_new_arrival`)
//! covers that order on the mailbox alone.

use crate::kernel::dispatch::calling_thread::ManualExecutor;
use alloc::{
  string::{String, ToString},
  vec::Vec,
};
use core::sync::atomic::{AtomicUsize, Ordering};

use serde::Deserialize;

use super::{
  closed_cause, closed_recreate, executor_with_dead_letter_bus, HeldMailbox, RecoveryEventSink, RecoveryObservations,
  Sink,
};
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::supervision::SupervisorStrategy,
  actor::{
    dead_letter::{AnyDeadLetter, DeadLetter, SuppressedDeadLetter},
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    Actor, ActorContext, Props,
  },
  dispatch::{calling_thread::ManualTask, mailbox::Mailbox, SystemMessage},
  event::EventClass,
  executor::Executor,
  message::Message,
  sync::Arc,
  tests::UnwindCatcher,
};

use crate::kernel::actor::dispatch_settings::PushTimeout;
use crate::kernel::actor::supervision::ActorError;
use alloc::vec;
#[cfg(test)]
use std::sync::Mutex;
#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  s: ModelState,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  observed: Vec<String>,
  hook_failed: bool,
  handled: Vec<ModelMessage>,
}

#[derive(Debug, Deserialize)]
struct ModelMessage {
  id: String,
}

// Written by scripts/quint_run_fixtures.py.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  same_drain_test: Vec<Step>,
  two_lists_and_closed_send_test: Vec<Step>,
  non_fatal_hook_test: Vec<Step>,
  child_wait_test: Vec<Step>,
  current_order_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("../../../../../fraktor-actor/tests/mailbox_close_drain_traces.json"))
    .expect("decode the mailbox close drain traces")
}

/// How a run of the model sets the stop up.
#[derive(Debug)]
struct Setup {
  start: String,
  queued: usize,
  hook_fails: bool,
  closed_after: Option<usize>,
}

impl Setup {
  fn of(run: &str, steps: &[Step]) -> Self {
    let actions: Vec<&str> = steps.iter().map(|step| step.action.as_str()).collect();
    for action in &actions[1..] {
      assert!(
        matches!(
          *action,
          "drain"
            | "handle"
            | "childFinishes"
            | "sendBeforeSeal"
            | "finishHook(false)"
            | "finishHook(true)"
            | "seal"
            | "cleanSystem"
            | "cleanNormal"
            | "finishCleanup"
            | "routeTail"
            | "finishRun"
            | "sendAfterSeal"
        ),
        "{run}: the replay does not know the action {action}"
      );
    }
    Self {
      start: actions[0].to_string(),
      queued: actions.iter().filter(|&&action| action == "sendBeforeSeal").count(),
      hook_fails: actions.contains(&"finishHook(true)"),
      closed_after: actions
        .iter()
        .position(|&action| action == "sendAfterSeal")
        .map(|at| steps[at - 1].s.observed.len()),
    }
  }

  /// The system messages sent right after the stop, by the model's ids.
  fn after_stop(&self) -> Vec<(&'static str, SystemMessage)> {
    match self.start.as_str() {
      | "baseline" | "current" | "withChild" => vec![("batch1", SystemMessage::Resume { cause: None })],
      | "init" => vec![
        ("batch1", SystemMessage::Resume { cause: None }),
        ("batch2", SystemMessage::Resume { cause: Some(closed_cause("R2")) }),
        ("batchStop", SystemMessage::Terminate),
      ],
      | other => panic!("the replay does not know the start {other}"),
    }
  }
}

/// What the replay compares at the end of a run.
#[derive(Debug, PartialEq, Eq)]
struct Outcome {
  observed: Vec<String>,
  hook_failed: bool,
  stop_hooks: usize,
}

impl Outcome {
  fn of_model(steps: &[Step]) -> Self {
    let last = &steps.last().expect("a run has states").s;
    Self {
      observed: last.observed.clone(),
      hook_failed: last.hook_failed,
      stop_hooks: last.handled.iter().filter(|message| message.id == "stop").count(),
    }
  }
}

/// Stashes every message, sends `queued` system messages to its own mailbox
/// from its stop hook, unstashes into the bounded mailbox, and then fails if
/// told to.
struct QueuesOnStop {
  mailbox: HeldMailbox,
  queued: usize,
  hook_fails: bool,
  stop_hooks: Arc<AtomicUsize>,
}

impl Actor for QueuesOnStop {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.stash();
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stop_hooks.fetch_add(1, Ordering::SeqCst);
    let mailbox = self.mailbox.get().unwrap().upgrade().unwrap();
    for message in [SystemMessage::Create, SystemMessage::Suspend].into_iter().take(self.queued) {
      assert!(Mailbox::system_send(&mailbox, message).is_ok());
    }
    context.unstash_all();
    assert!(!self.hook_fails, "post_stop fails after unstash");
    Ok(())
  }
}

/// The model's id of a message that reached dead letters.
fn model_id(event: &AnyDeadLetter) -> String {
  if let Some(&text) = event.message().downcast_ref::<&'static str>() {
    return text.to_string();
  }
  let id = match event.message().downcast_ref::<SystemMessage>().expect("a system message or a text") {
    | SystemMessage::Create => "queued1",
    | SystemMessage::Suspend => "queued2",
    | SystemMessage::Resume { cause: None } => "batch1",
    | SystemMessage::Resume { cause: Some(cause) } if cause.message == "R2" => "batch2",
    | SystemMessage::Terminate => "batchStop",
    | SystemMessage::Recreate { cause } if cause.message == "C" => "closed",
    | other => panic!("unexpected system message in dead letters: {other:?}"),
  };
  id.to_string()
}

fn run_next(executor: &Executor) {
  let task = ManualExecutor::pop(&executor.manual).expect("a run is scheduled");
  assert!(matches!(task.0, ManualTask::Run(_)), "a run is scheduled");
  executor.run_task(task, None);
}

fn replay(setup: &Setup) -> Outcome {
  let (executor, bus) = executor_with_dead_letter_bus();
  executor.set_failure_catcher(Arc::new(UnwindCatcher));
  let failures = Arc::new(Mutex::new(RecoveryObservations::default()));
  executor.set_event_sink(Arc::new(RecoveryEventSink(failures.clone())));
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded3", MailboxDefinition::bounded(3, 20).with_push_timeout(PushTimeout::ZERO));
  executor.set_dispatch_settings(settings);
  let held = HeldMailbox::default();
  let stop_hooks = Arc::new(AtomicUsize::new(0));
  let owner = executor
    .try_spawn_user(
      Props::new({
        let (mailbox, stop_hooks) = (held.clone(), stop_hooks.clone());
        let (queued, hook_fails) = (setup.queued, setup.hook_fails);
        move || QueuesOnStop { mailbox: mailbox.clone(), queued, hook_fails, stop_hooks: stop_hooks.clone() }
      })
      .with_dispatcher("bounded3"),
      None,
    )
    .unwrap();
  let sender = executor.try_spawn_user(Props::new(|| Sink), None).unwrap();
  let with_child = setup.start == "withChild";
  if with_child {
    let _child =
      executor.spawn_child(&owner, Props::new(|| Sink), Some("child"), SupervisorStrategy::default_strategy());
  }
  executor.run_until_idle();
  let mailbox = executor.mailbox_of(&owner).unwrap();
  assert!(held.set(Arc::downgrade(&mailbox)).is_ok());

  let observed = Arc::new(Mutex::new(Vec::new()));
  let collector = executor.function_ref("closeDrainCollector", {
    let observed = observed.clone();
    let (held, target) = (held, owner.clone());
    let (route, dead_letters) = (executor.dead_letters_shared.clone(), executor.dead_letters());
    let closed_after = setup.closed_after;
    move |_: Option<&ActorRef>, message: Message| {
      let event = AnyDeadLetter::from_message(&message).expect("subscribed to both dead letter classes");
      // The model holds the owner's mailbox only. A Resume the owner passes
      // on to its child after the child has closed is the child's dead
      // letter, so only what the owner's mailbox routes is recorded: a dead
      // letter addressed to it, or a suppressed one it sent.
      let ours = if matches!(event, AnyDeadLetter::Suppressed(_)) {
        event.sender() == Some(&target)
      } else {
        event.recipient() == &target
      };
      if !ours {
        return;
      }
      let count = {
        let mut observed = observed.lock().unwrap();
        observed.push(model_id(&event));
        observed.len()
      };
      if closed_after == Some(count) {
        let mailbox = held.get().unwrap().upgrade().unwrap();
        let rejected = Mailbox::system_send(&mailbox, closed_recreate("C")).expect_err("closed during cleanup");
        route.route_system_undeliverable(rejected, target.clone(), &dead_letters);
      }
    }
  });
  bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
  bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());

  for text in ["a", "b", "c"] {
    owner.tell(text, sender.clone());
  }
  executor.run_until_idle();
  for text in ["late1", "late2"] {
    owner.tell(text, sender.clone());
  }
  executor.stop(&owner);
  for (_, message) in setup.after_stop() {
    assert!(Mailbox::system_send(&mailbox, message).is_ok());
  }
  if with_child {
    // The owner's run takes `stop` and `batch1` and waits for the child; the
    // child's run stops it and queues its notice, which `batch2` follows.
    run_next(&executor);
    run_next(&executor);
    assert!(!mailbox.is_closed(), "the owner waits for its child's notice");
    assert!(Mailbox::system_send(&mailbox, SystemMessage::Resume { cause: Some(closed_cause("R2")) }).is_ok());
  }
  executor.run_until_idle();

  let observed = observed.lock().unwrap().clone();
  let hook_failed = !failures.lock().unwrap().events.is_empty();
  Outcome { observed, hook_failed, stop_hooks: stop_hooks.load(Ordering::SeqCst) }
}

#[test]
fn mailbox_close_drain_runs_replay_on_the_executor() {
  let traces = traces();
  for (run, steps) in [
    ("sameDrainTest", traces.same_drain_test),
    ("twoListsAndClosedSendTest", traces.two_lists_and_closed_send_test),
    ("nonFatalHookTest", traces.non_fatal_hook_test),
    ("childWaitTest", traces.child_wait_test),
  ] {
    let setup = Setup::of(run, &steps);
    assert_eq!(replay(&setup), Outcome::of_model(&steps), "{run} ({setup:?})");
  }
}

// Negative control: the model's record of the order before #323 puts `batch1`
// before the normal cleanup; the executor routes it after.
#[test]
fn mailbox_close_drain_replay_rejects_the_current_order_run() {
  let steps = traces().current_order_test;
  let setup = Setup::of("currentOrderTest", &steps);
  let model = Outcome::of_model(&steps);
  let replayed = replay(&setup);
  assert_ne!(replayed, model, "the executor keeps the order before #323");
  assert_eq!((replayed.hook_failed, replayed.stop_hooks), (model.hook_failed, model.stop_hooks));
  let mut sorted_executor = replayed.observed;
  let mut sorted_model = model.observed;
  sorted_executor.sort();
  sorted_model.sort();
  assert_eq!(sorted_executor, sorted_model, "only the order differs");
}
