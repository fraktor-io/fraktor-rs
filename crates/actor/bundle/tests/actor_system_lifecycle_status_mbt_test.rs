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

//! Replays the named runs of `specs/interface/actor_system_lifecycle_status_contract.qnt` (#2097)
//! against real `Actor`, `ActorSystem`, and `Settings` instances.

use core::time::Duration;
use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::WakeSignal;
use serde::Deserialize;

use core::fmt;
const USER_NAME: &str = "pekko-mbt-user";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelActorState {
  #[serde(rename = "ActorAlive")]
  Alive,
  #[serde(rename = "ActorTerminated")]
  Terminated,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelContinuationState {
  #[serde(rename = "ContPending")]
  Pending,
  #[serde(rename = "ContSucceeded")]
  Succeeded,
  #[serde(rename = "ContFailedNpe")]
  FailedNpe,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelTerminatedTarget {
  #[serde(rename = "NoTarget")]
  None,
  #[serde(rename = "RootGuardian")]
  RootGuardian,
  #[serde(rename = "OtherTarget")]
  Other,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  actor_state: ModelActorState,
  context_available: bool,
  continuation: ModelContinuationState,
  terminate_requested: bool,
  sys_terminated: bool,
  when_terminated_completed: bool,
  terminate_future_completed: bool,
  terminated_target: ModelTerminatedTarget,
  address_terminated: bool,
  existence_confirmed: bool,
  same_terminated_instance: bool,
  settings_rendered: bool,
  contains_username: bool,
  contains_user_home: bool,
  contains_redacted_placeholder: bool,
}

#[derive(Clone, Deserialize)]
struct Step {
  action: String,
  state: ModelState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct PositiveTraces {
  non_null_context_after_termination_test: Vec<Step>,
  is_terminated_status_transition_test: Vec<Step>,
  settings_to_string_redacts_username_test: Vec<Step>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct NegativeTraces {
  null_context_on_stop_breaks_invariant_test: Vec<Step>,
  early_terminated_breaks_invariant_test: Vec<Step>,
  status_mismatch_breaks_invariant_test: Vec<Step>,
  wrong_terminated_payload_breaks_invariant_test: Vec<Step>,
  unredacted_settings_breaks_invariant_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: ModelState,
  actual: ModelState,
}

struct JavaPropertyHome {
  home: String,
}

impl fmt::Debug for JavaPropertyHome {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("JavaPropertyHome").field("home", &self.home).finish()
  }
}

impl Setup for JavaPropertyHome {}

struct NamedUserBoundary {
  transport: ChannelBoundary,
}

impl ShardBoundary for NamedUserBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn user_name(&self) -> Option<String> {
    Some(String::from(USER_NAME))
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.transport.failure_catcher()
  }

  fn exit_on_fatal_error(&self) {
    self.transport.exit_on_fatal_error();
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.transport.wake_signal()
  }

  fn close(&self) {
    self.transport.close();
  }
}

struct SelfStoppingActor {
  captured_system: Arc<Mutex<Option<WeakActorSystem>>>,
  reply_to: Arc<Mutex<Option<ActorRef>>>,
  stopped_flag: Arc<AtomicBool>,
}

impl Actor for SelfStoppingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "ping" {
      *self.captured_system.lock().unwrap() = Some(context.system());
      *self.reply_to.lock().unwrap() = Some(context.sender());
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped_flag.store(true, Ordering::SeqCst);
    Ok(())
  }
}

struct ReplayHarness {
  system: ActorSystem,
  root_path: ActorPath,
  actor: ActorRef,
  actor_stopped: Arc<AtomicBool>,
  reply_receiver: ActorRef,
  captured_system: Arc<Mutex<Option<WeakActorSystem>>>,
  reply_to: Arc<Mutex<Option<ActorRef>>>,
  received_pong: Arc<Mutex<bool>>,
  when_terminated: TerminationFuture,
  terminate_future: Option<TerminationFuture>,
  terminated_from_wt: Option<Terminated>,
  terminated_from_term: Option<Terminated>,
  continuation: ModelContinuationState,
  terminate_requested: bool,
  use_weak_terminate: bool,
  settings_rendered: bool,
  contains_username: bool,
  contains_user_home: bool,
  contains_redacted_placeholder: bool,
  user_home: String,
}

impl ReplayHarness {
  fn new(use_weak_terminate: bool) -> Self {
    let user_home = format!("/home/{USER_NAME}");
    let boundary = Arc::new(NamedUserBoundary { transport: ChannelBoundary::new() });
    let setup = ActorSystemSetup::empty().with_setup(JavaPropertyHome { home: user_home.clone() });
    let mut system = ActorSystem::with_setup("lifecycle-status-mbt", boundary, setup);
    let root_path = ActorPath::from_string("fraktor://lifecycle-status-mbt").expect("valid root path");
    let captured_system = Arc::new(Mutex::new(None));
    let reply_to = Arc::new(Mutex::new(None));
    let actor_stopped = Arc::new(AtomicBool::new(false));
    let actor = system.actor_of(Props::new({
      let captured_system = Arc::clone(&captured_system);
      let reply_to = Arc::clone(&reply_to);
      let stopped_flag = Arc::clone(&actor_stopped);
      move || SelfStoppingActor {
        captured_system: Arc::clone(&captured_system),
        reply_to: Arc::clone(&reply_to),
        stopped_flag: Arc::clone(&stopped_flag),
      }
    }));
    let received_pong = Arc::new(Mutex::new(false));
    let reply_receiver = system.function_ref("reply-sink", {
      let received_pong = Arc::clone(&received_pong);
      move |_: Option<&ActorRef>, msg: Message| {
        if msg == "pong" {
          *received_pong.lock().unwrap() = true;
        }
      }
    });
    let when_terminated = system.when_terminated();
    Self {
      system,
      root_path,
      actor,
      actor_stopped,
      reply_receiver,
      captured_system,
      reply_to,
      received_pong,
      when_terminated,
      terminate_future: None,
      terminated_from_wt: None,
      terminated_from_term: None,
      continuation: ModelContinuationState::Pending,
      terminate_requested: false,
      use_weak_terminate,
      settings_rendered: false,
      contains_username: false,
      contains_user_home: false,
      contains_redacted_placeholder: false,
      user_home,
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init"
      | "initNullContextOnStop"
      | "initEarlyTerminated"
      | "initStatusMismatch"
      | "initWrongTerminatedPayload"
      | "initUnredactedSettings" => {},
      | "stopSelfActor" => {
        self.actor.tell("ping", self.reply_receiver.clone());
        self.system.run_until_idle();
      },
      | "runPostTerminationContinuation" => {
        let maybe_sys = self.captured_system.lock().unwrap().clone();
        let maybe_reply = self.reply_to.lock().unwrap().clone();
        if let (Some(weak_sys), Some(target)) = (maybe_sys, maybe_reply) {
          let dead_letters = weak_sys.dead_letters();
          target.tell("pong", dead_letters);
          self.system.run_until_idle();
          self.continuation = if *self.received_pong.lock().unwrap() {
            ModelContinuationState::Succeeded
          } else {
            ModelContinuationState::FailedNpe
          };
        } else {
          self.continuation = ModelContinuationState::FailedNpe;
        }
      },
      | "terminateSystem" => {
        self.terminate_requested = true;
        let future =
          if self.use_weak_terminate { self.system.downgrade().terminate() } else { self.system.terminate() };
        self.system.run_until_idle();
        if let Some(t) = self.when_terminated.result() {
          self.terminated_from_wt = Some(t);
        }
        if let Some(t) = future.result() {
          self.terminated_from_term = Some(t);
        }
        self.terminate_future = Some(future);
      },
      | "renderSettingsToString" => {
        let rendered = self.system.settings().to_string();
        self.settings_rendered = true;
        self.contains_username = rendered.contains(USER_NAME);
        self.contains_user_home = rendered.contains(&self.user_home);
        self.contains_redacted_placeholder = rendered.contains("<username>");
      },
      | other => panic!("unrecognized action {other}"),
    }
  }

  fn observe(&self) -> ModelState {
    let actor_terminated = self.actor_stopped.load(Ordering::SeqCst);
    let actor_state = if actor_terminated { ModelActorState::Terminated } else { ModelActorState::Alive };
    let context_available = if actor_terminated { self.captured_system.lock().unwrap().is_some() } else { true };
    let sys_terminated = self.system.is_terminated();
    let when_terminated_completed = self.when_terminated.is_completed();
    let terminate_future_completed = self.terminate_future.as_ref().is_some_and(TerminationFuture::is_completed);
    let (terminated_target, address_terminated, existence_confirmed) = match &self.terminated_from_wt {
      | Some(t) => {
        let target = if t.target().path() == self.root_path {
          ModelTerminatedTarget::RootGuardian
        } else {
          ModelTerminatedTarget::Other
        };
        (target, t.address_terminated(), t.existence_confirmed())
      },
      | None => (ModelTerminatedTarget::None, false, false),
    };
    let same_terminated_instance = match (&self.terminated_from_wt, &self.terminated_from_term) {
      | (Some(a), Some(b)) => a == b,
      | _ => false,
    };
    ModelState {
      actor_state,
      context_available,
      continuation: self.continuation,
      terminate_requested: self.terminate_requested,
      sys_terminated,
      when_terminated_completed,
      terminate_future_completed,
      terminated_target,
      address_terminated,
      existence_confirmed,
      same_terminated_instance,
      settings_rendered: self.settings_rendered,
      contains_username: self.contains_username,
      contains_user_home: self.contains_user_home,
      contains_redacted_placeholder: self.contains_redacted_placeholder,
    }
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  replay_with(steps, false)
}

fn replay_with(steps: &[Step], use_weak_terminate: bool) -> Result<(), Difference> {
  let mut harness = ReplayHarness::new(use_weak_terminate);
  for step in steps {
    harness.apply(&step.action);
    let actual = harness.observe();
    if actual != step.state {
      return Err(Difference { action: step.action.clone(), model: step.state, actual });
    }
  }
  Ok(())
}

#[test]
fn actor_system_lifecycle_status_replays_positive_runs() {
  let traces: PositiveTraces = itf::from_str(include_str!("actor_system_lifecycle_status_traces.json")).unwrap();
  let is_terminated_trace = traces.is_terminated_status_transition_test.clone();
  for trace in [
    traces.non_null_context_after_termination_test,
    traces.is_terminated_status_transition_test,
    traces.settings_to_string_redacts_username_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
  replay_with(&is_terminated_trace, true).unwrap();
}

#[test]
fn actor_system_lifecycle_status_rejects_negative_controls() {
  let traces: NegativeTraces =
    itf::from_str(include_str!("actor_system_lifecycle_status_negative_traces.json")).unwrap();

  let diff = replay(&traces.null_context_on_stop_breaks_invariant_test).expect_err("null context must diverge");
  assert_eq!(diff.action, "stopSelfActor");
  assert!(!diff.model.context_available && diff.actual.context_available);

  let diff = replay(&traces.early_terminated_breaks_invariant_test).expect_err("early terminated must diverge");
  assert_eq!(diff.action, "initEarlyTerminated");
  assert!(diff.model.sys_terminated && !diff.actual.sys_terminated);
  assert!(diff.model.when_terminated_completed && !diff.actual.when_terminated_completed);

  let diff = replay(&traces.status_mismatch_breaks_invariant_test).expect_err("status mismatch must diverge");
  assert_eq!(diff.action, "initStatusMismatch");
  assert!(diff.model.sys_terminated && !diff.actual.sys_terminated);
  assert!(!diff.model.when_terminated_completed && !diff.actual.when_terminated_completed);

  let diff =
    replay(&traces.wrong_terminated_payload_breaks_invariant_test).expect_err("wrong terminated payload must diverge");
  assert_eq!(diff.action, "terminateSystem");
  assert_eq!(diff.model.terminated_target, ModelTerminatedTarget::Other);
  assert_eq!(diff.actual.terminated_target, ModelTerminatedTarget::RootGuardian);
  assert!(!diff.model.address_terminated && diff.actual.address_terminated);
  assert!(!diff.model.existence_confirmed && diff.actual.existence_confirmed);

  let diff = replay(&traces.unredacted_settings_breaks_invariant_test).expect_err("unredacted settings must diverge");
  assert_eq!(diff.action, "renderSettingsToString");
  assert!(diff.model.contains_username && !diff.actual.contains_username);
  assert!(diff.model.contains_user_home && !diff.actual.contains_user_home);
  assert!(!diff.model.contains_redacted_placeholder && diff.actual.contains_redacted_placeholder);
}
