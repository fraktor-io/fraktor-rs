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

//! Replays runs of `crates/actor/kernel/specs/impl/mailbox_close_drain_impl.qnt`
//! on the executor via `quint-connect` (#739, #2158, #2440).
//!
//! Each run of the model describes one stop of the #323 reproduction:
//! - `sameDrainTest`, `twoListsAndClosedSendTest`, `nonFatalHookTest`, and
//!   `childWaitTest` are replayed against the real [`Executor`], comparing the
//!   observed dead-letter order, hook failure flag, and stop-hook count at the
//!   end of each run;
//! - `currentOrderTest` is the negative control recording the pre-#323
//!   one-at-a-time order (`batch1` before normal cleanup), which the executor
//!   must reject on `observed` order.
//!
//! `openUnwindTest` and `closedUnwindTest` are covered on the mailbox alone by
//! `dispatch/mailbox/run_test.rs`
//! (`an_open_unwind_drops_the_taken_tail_and_reschedules_new_arrivals` and
//! `issue533_closed_unwind_after_a_single_invocation_leaves_no_run_or_tail`).

use alloc::{
  collections::BTreeSet,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  cell::RefCell,
  result,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{rc::Rc, sync::Mutex};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{Deserialize, Deserializer};

use super::{
  catching_executor, closed_cause, closed_recreate, run_popped_task, with_dead_letter_bus, HeldMailbox,
  RecoveryEventSink, RecoveryObservations, Sink,
};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dead_letter::{AnyDeadLetter, DeadLetter, SuppressedDeadLetter},
    dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{
    calling_thread::{ManualExecutor, ManualTask},
    mailbox::Mailbox,
    SystemMessage,
  },
  event::EventClass,
  executor::Executor,
  message::Message,
  sync::Arc,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/mailbox_close_drain_impl.qnt";
const SEED: &str = "0x323";

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct ModelMessage {
  id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  mode: Tag,
  phase: Tag,
  waits_for_child: bool,
  hook_failed: bool,
  observed: Vec<String>,
  handled: Vec<ModelMessage>,
  sent: BTreeSet<ModelMessage>,
}

/// How a run of the model sets the stop up.
#[derive(Debug, Clone)]
struct Setup {
  start: String,
  queued: usize,
  hook_fails: bool,
  closed_after: Option<usize>,
}

impl Setup {
  fn from_done_state(state: &ModelState) -> Self {
    let has_sent = |id: &str| state.sent.iter().any(|message| message.id == id);
    let start = if state.waits_for_child {
      "withChild"
    } else if state.mode.tag == "OneAtATime" {
      "current"
    } else if has_sent("batchStop") {
      "init"
    } else {
      "baseline"
    };
    let queued = usize::from(has_sent("queued1")) + usize::from(has_sent("queued2"));
    let closed_after = state.observed.iter().position(|id| id == "closed");
    Self { start: start.to_string(), queued, hook_fails: state.hook_failed, closed_after }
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
#[derive(Debug, Clone, PartialEq, Eq)]
struct Outcome {
  observed: Vec<String>,
  hook_failed: bool,
  stop_hooks: usize,
}

impl Outcome {
  fn of_model(state: &ModelState) -> Self {
    Self {
      observed: state.observed.clone(),
      hook_failed: state.hook_failed,
      stop_hooks: state.handled.iter().filter(|message| message.id == "stop").count(),
    }
  }
}

#[derive(Debug)]
struct RecordedRun {
  setup: Setup,
  model: Outcome,
  replayed: Outcome,
}

#[derive(Debug)]
struct Compared {
  state: Option<ModelState>,
  recorded: Option<Rc<RefCell<Vec<RecordedRun>>>>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Wrapper {
      s: ModelState,
    }
    Wrapper::deserialize(deserializer).map(|wrapper| Self { state: Some(wrapper.s), recorded: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, driver) = if self.recorded.is_some() { (other, self) } else { (self, other) };
    if let (Some(state), Some(recorded)) = (&model.state, &driver.recorded) {
      if state.phase.tag == "Done" {
        let setup = Setup::from_done_state(state);
        let replayed = replay(&setup);
        recorded.borrow_mut().push(RecordedRun { setup, model: Outcome::of_model(state), replayed });
      }
    }
    true
  }
}

#[derive(Default)]
struct CloseDrainDriver {
  recorded: Rc<RefCell<Vec<RecordedRun>>>,
}

impl ReplayDriver for CloseDrainDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &[], nondet: &["s", "phase"] })
  }

  fn step(&mut self, _step: &dyn StepView) -> ReplayResult {
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CloseDrainDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

impl State<CloseDrainDriver> for Compared {
  fn from_driver(driver: &CloseDrainDriver) -> ReplayResult<Self> {
    Ok(Self { state: None, recorded: Some(Rc::clone(&driver.recorded)) })
  }
}

fn follow(runs: &str) -> Vec<RecordedRun> {
  let driver = CloseDrainDriver::default();
  let recorded = Rc::clone(&driver.recorded);
  let config = TestRunner {
    test_name: format!("mailbox_close_drain {runs}"),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some("mailbox_close_drain".to_string()),
      test: runs.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{runs} was not replayed to its end: {error:#}"));
  Rc::into_inner(recorded).expect("the replay has ended").into_inner()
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
    context.stash()?;
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stop_hooks.fetch_add(1, Ordering::SeqCst);
    let mailbox = self.mailbox.get().unwrap().upgrade().unwrap();
    for message in [SystemMessage::Create { failure: None }, SystemMessage::Suspend].into_iter().take(self.queued) {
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
    | SystemMessage::Create { .. } => "queued1",
    | SystemMessage::Suspend => "queued2",
    | SystemMessage::Resume { cause: None } => "batch1",
    | SystemMessage::Resume { cause: Some(cause) } if cause.message() == Some("R2") => "batch2",
    | SystemMessage::Terminate => "batchStop",
    | SystemMessage::Recreate { cause } if cause.message() == Some("C") => "closed",
    | other => panic!("unexpected system message in dead letters: {other:?}"),
  };
  id.to_string()
}

fn run_next(executor: &Executor) {
  let task = ManualExecutor::pop(&executor.manual).expect("a run is scheduled");
  assert!(matches!(*task, ManualTask::Run(_)), "a run is scheduled");
  run_popped_task(executor, task);
}

fn replay(setup: &Setup) -> Outcome {
  let (executor, bus) = with_dead_letter_bus(catching_executor("ClosedSystemMessages"));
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
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_close_drain_runs_replay_on_the_executor() {
  let runs = follow("(sameDrain|twoListsAndClosedSend|nonFatalHook|childWait)Test");
  assert_eq!(runs.len(), 4, "all four positive runs must reach Done");
  for recorded in runs {
    assert_eq!(recorded.replayed, recorded.model, "{:?}", recorded.setup);
  }
}

// Negative control: the model's record of the order before #323 puts `batch1`
// before the normal cleanup; the executor routes it after.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_close_drain_replay_rejects_the_current_order_run() {
  let runs = follow("currentOrderTest");
  assert_eq!(runs.len(), 1, "currentOrderTest must reach Done");
  let recorded = &runs[0];
  assert_ne!(recorded.replayed.observed, recorded.model.observed, "the executor keeps the order before #323");
  assert_eq!(recorded.model.observed, ["b", "a", "batch1", "c", "late1", "late2"]);
  assert_eq!(recorded.replayed.observed, ["b", "a", "c", "late1", "late2", "batch1"]);
  assert_eq!(
    (recorded.replayed.hook_failed, recorded.replayed.stop_hooks),
    (recorded.model.hook_failed, recorded.model.stop_hooks)
  );
}
