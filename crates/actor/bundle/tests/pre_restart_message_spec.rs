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

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{RestartWindow, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
const SPEC_SYSTEM_NAME: &str = "PreRestartMessageSpec";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FailWith(u32);

struct Ping;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Pong;

#[derive(Clone)]
struct SpawnChild {
  name: &'static str,
  props: Props,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservedMessage {
  None,
  FailWith(u32),
  Kill,
  Other(&'static str),
}

impl ObservedMessage {
  fn from_option(message: Option<&Message>) -> Self {
    match message {
      | None => Self::None,
      | Some(msg) => {
        if let Some(value) = msg.downcast_ref::<FailWith>() {
          Self::FailWith(value.0)
        } else if msg.is::<Kill>() {
          Self::Kill
        } else {
          Self::Other(msg.payload_type_name())
        }
      },
    }
  }
}

struct Supervisor {
  strategy: SupervisorStrategy,
}

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(spawn) = message.downcast_ref::<SpawnChild>() else {
      return Ok(());
    };
    let child = context.actor_of(spawn.props.clone(), spawn.name).expect("supervisor spawns child");
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

struct RecordingChild {
  seen: Arc<Mutex<Vec<ObservedMessage>>>,
  forward_to: Option<ActorRef>,
}

impl Actor for RecordingChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      context.sender().tell(Pong, context.self_ref());
      return Ok(());
    }
    if let Some(fail) = message.downcast_ref::<FailWith>() {
      panic!("failed on {}", fail.0);
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.seen.lock().unwrap().push(ObservedMessage::from_option(message));
    if let (Some(target), Some(msg)) = (&self.forward_to, message) {
      target.tell(msg.clone(), context.self_ref());
    };
    Ok(())
  }
}

struct SurvivingChildParent {
  seen: Arc<Mutex<Vec<ObservedMessage>>>,
}

impl Actor for SurvivingChildParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(spawn) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of(spawn.props.clone(), spawn.name).expect("parent spawns child");
      context.sender().tell(child, context.self_ref());
      return Ok(());
    }
    if let Some(fail) = message.downcast_ref::<FailWith>() {
      panic!("parent failed on {}", fail.0);
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.seen.lock().unwrap().push(ObservedMessage::from_option(message));
    Ok(())
  }
}

struct EscalatingParent {
  seen_messages: Arc<Mutex<Vec<ObservedMessage>>>,
  seen_senders: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for EscalatingParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(spawn) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of(spawn.props.clone(), spawn.name).expect("escalating parent spawns child");
      context.sender().tell(child, context.self_ref());
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3).with_decider(|_, _| panic!("escalate to guardian"))
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.seen_messages.lock().unwrap().push(ObservedMessage::from_option(message));
    self.seen_senders.lock().unwrap().push(context.sender());
    Ok(())
  }
}

fn spawn_child_under(spec: &mut FraktorSpec, parent: &ActorRef, name: &'static str, props: Props) -> ActorRef {
  let probe = spec.test_actor();
  parent.tell(SpawnChild { name, props }, probe);
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<ActorRef>()
}

fn start_supervisor(spec: &mut FraktorSpec, strategy: SupervisorStrategy) -> ActorRef {
  let supervisor = spec.system_mut().actor_of(Props::new(move || Supervisor { strategy: strategy.clone() }));
  spec.system_mut().run_until_idle();
  supervisor
}

#[test]
fn pre_restart_receives_typed_message_and_forwards_clone() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = start_supervisor(&mut spec, SupervisorStrategy::one_for_one(3));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let probe = spec.test_actor();
  let child = spawn_child_under(
    &mut spec,
    &supervisor,
    "worker",
    Props::new({
      let seen = Arc::clone(&seen);
      let forward_to = probe.clone();
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: Some(forward_to.clone()) }
    }),
  );

  child.tell(FailWith(42), probe.clone());
  spec.system_mut().run_until_idle();

  assert_eq!(*seen.lock().unwrap(), vec![ObservedMessage::FailWith(42)]);
  assert_eq!(spec.expect_msg_type::<FailWith>(), FailWith(42));

  child.tell(Ping, probe);
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<Pong>(), Pong);
  spec.terminate();
}

#[test]
fn pre_restart_receives_kill_message_when_restarted_by_kill() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = start_supervisor(&mut spec, SupervisorStrategy::one_for_one(3));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let probe = spec.test_actor();
  let child = spawn_child_under(
    &mut spec,
    &supervisor,
    "killed",
    Props::new({
      let seen = Arc::clone(&seen);
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: None }
    }),
  );

  child.tell(Kill, probe.clone());
  spec.system_mut().run_until_idle();

  assert_eq!(*seen.lock().unwrap(), vec![ObservedMessage::Kill]);

  child.tell(Ping, probe);
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<Pong>(), Pong);
  spec.terminate();
}

#[test]
fn pre_restart_receives_none_for_all_for_one_sibling() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = start_supervisor(&mut spec, SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded));
  let failing_seen = Arc::new(Mutex::new(Vec::new()));
  let sibling_seen = Arc::new(Mutex::new(Vec::new()));
  let probe = spec.test_actor();

  let failing = spawn_child_under(
    &mut spec,
    &supervisor,
    "failing",
    Props::new({
      let seen = Arc::clone(&failing_seen);
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: None }
    }),
  );
  let sibling = spawn_child_under(
    &mut spec,
    &supervisor,
    "sibling",
    Props::new({
      let seen = Arc::clone(&sibling_seen);
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: None }
    }),
  );

  sibling.tell(Ping, probe.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<Pong>(), Pong);

  failing.tell(FailWith(7), probe);
  spec.system_mut().run_until_idle();

  assert_eq!(*failing_seen.lock().unwrap(), vec![ObservedMessage::FailWith(7)]);
  assert_eq!(*sibling_seen.lock().unwrap(), vec![ObservedMessage::None]);
  spec.terminate();
}

#[test]
fn pre_restart_receives_none_for_surviving_child_on_parent_restart() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = start_supervisor(&mut spec, SupervisorStrategy::one_for_one(3));
  let parent_seen = Arc::new(Mutex::new(Vec::new()));
  let child_seen = Arc::new(Mutex::new(Vec::new()));
  let probe = spec.test_actor();

  let parent = spawn_child_under(
    &mut spec,
    &supervisor,
    "parent",
    Props::new({
      let seen = Arc::clone(&parent_seen);
      move || SurvivingChildParent { seen: Arc::clone(&seen) }
    }),
  );
  let child = spawn_child_under(
    &mut spec,
    &parent,
    "child",
    Props::new({
      let seen = Arc::clone(&child_seen);
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: None }
    }),
  );

  child.tell(Ping, probe.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<Pong>(), Pong);

  parent.tell(FailWith(99), probe);
  spec.system_mut().run_until_idle();

  assert_eq!(*parent_seen.lock().unwrap(), vec![ObservedMessage::FailWith(99)]);
  assert_eq!(*child_seen.lock().unwrap(), vec![ObservedMessage::None]);
  spec.terminate();
}

#[test]
fn pre_restart_receives_failure_and_child_sender_on_escalation() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let guardian = start_supervisor(&mut spec, SupervisorStrategy::default_strategy());
  let parent_seen = Arc::new(Mutex::new(Vec::new()));
  let parent_senders = Arc::new(Mutex::new(Vec::new()));
  let child_seen = Arc::new(Mutex::new(Vec::new()));
  let probe = spec.test_actor();

  let parent = spawn_child_under(
    &mut spec,
    &guardian,
    "parent",
    Props::new({
      let seen_messages = Arc::clone(&parent_seen);
      let seen_senders = Arc::clone(&parent_senders);
      move || EscalatingParent { seen_messages: Arc::clone(&seen_messages), seen_senders: Arc::clone(&seen_senders) }
    }),
  );
  let child = spawn_child_under(
    &mut spec,
    &parent,
    "child",
    Props::new({
      let seen = Arc::clone(&child_seen);
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: None }
    }),
  );

  child.tell(FailWith(13), probe);
  spec.system_mut().run_until_idle();

  let recorded_messages = parent_seen.lock().unwrap().clone();
  assert_eq!(recorded_messages.len(), 1, "{recorded_messages:?}");
  match recorded_messages[0] {
    | ObservedMessage::Other(type_name) => {
      assert!(type_name.ends_with("::Failure"), "expected Failure payload, got {type_name}");
    },
    | ref other => panic!("expected Failure payload, got {other:?}"),
  }

  let recorded_senders = parent_senders.lock().unwrap().clone();
  assert_eq!(recorded_senders.len(), 1);
  assert_eq!(recorded_senders[0].path().to_string(), child.path().to_string());
  spec.terminate();
}

#[test]
fn pre_restart_clears_previous_failed_message_before_subsequent_restart() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let supervisor = start_supervisor(&mut spec, SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded));
  let target_seen = Arc::new(Mutex::new(Vec::new()));
  let peer_seen = Arc::new(Mutex::new(Vec::new()));
  let probe = spec.test_actor();

  let target = spawn_child_under(
    &mut spec,
    &supervisor,
    "target",
    Props::new({
      let seen = Arc::clone(&target_seen);
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: None }
    }),
  );
  let peer = spawn_child_under(
    &mut spec,
    &supervisor,
    "peer",
    Props::new({
      let seen = Arc::clone(&peer_seen);
      move || RecordingChild { seen: Arc::clone(&seen), forward_to: None }
    }),
  );

  target.tell(FailWith(1), probe.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(*target_seen.lock().unwrap(), vec![ObservedMessage::FailWith(1)]);
  assert_eq!(*peer_seen.lock().unwrap(), vec![ObservedMessage::None]);

  peer.tell(FailWith(2), probe);
  spec.system_mut().run_until_idle();
  assert_eq!(*target_seen.lock().unwrap(), vec![ObservedMessage::FailWith(1), ObservedMessage::None]);
  assert_eq!(*peer_seen.lock().unwrap(), vec![ObservedMessage::None, ObservedMessage::FailWith(2)]);
  spec.terminate();
}
