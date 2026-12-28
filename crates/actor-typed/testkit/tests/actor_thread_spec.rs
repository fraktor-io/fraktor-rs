// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Runtime substitute tests for Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorThreadSpec.scala`.
//!
//! Compile-time borrow-checker invariants (cases 1-4 and 7-8) are verified by
//! `compile_fail` doctests on `Behaviors::setup`, `Behaviors::receive`, and
//! `ExtensibleBehavior`. This file covers the runtime invariants for cases 2-3
//! (a task of the actor's execution context runs while the actor is in its
//! turn, and after the actor has stopped), cases 5-6 (message adapter and ask
//! response mapper execution on the target actor's receive thread) and cases
//! 7-8 (shared `ExtensibleBehavior` instances receive each actor's own
//! `ActorContext`). Case 9 checks that a mutable instance refuses a second actor.

use std::{
  sync::{
    mpsc::{self, Receiver},
    Arc,
  },
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::{ActorContext, WrongActorContextError},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestKitSettings};

#[derive(Clone, Debug)]
struct EchoMsg {
  value: i32,
  reply_to: ActorRef<i32>,
}

fn echo_behavior() -> Behavior<EchoMsg> {
  Behaviors::receive_message(|msg: EchoMsg| {
    msg.reply_to.tell(msg.value);
    Behaviors::same()
  })
}

// Substitute for ActorThreadSpec.scala:70-89 ("detect illegal access to
// ActorContext from other thread when processing message"). A task cannot take
// the context along here, so it tells the turn where it runs.
#[test]
fn a_task_of_the_execution_context_runs_while_the_actor_processes_its_message() {
  let mut kit = ActorTestKit::new("ActorThreadSpecDuringMessage");
  let probe = kit.create_test_probe::<(ThreadId, ThreadId)>();
  let timeout = TestKitSettings::new().dilated(Duration::from_secs(5));

  let actor = kit.spawn(Behaviors::receive(
    move |ctx: &mut dyn ActorContext<ActorRef<(ThreadId, ThreadId)>>, reply_to: ActorRef<(ThreadId, ThreadId)>| {
      let (started, task) = mpsc::channel();
      ctx
        .execution_context()
        .execute(Box::new(move || started.send(thread::current().id()).unwrap()))
        .expect("the executor takes the task");
      let task_thread = task.recv_timeout(timeout).expect("the task runs while the actor waits for it");
      reply_to.tell((thread::current().id(), task_thread));
      Behaviors::same()
    },
  ));

  actor.tell(probe.actor_ref().clone());
  let (actor_thread, task_thread) = probe.receive_message();
  assert_ne!(actor_thread, task_thread);
  kit.shutdown_test_kit();
}

// Substitute for ActorThreadSpec.scala:91-117 ("detect illegal access to
// ActorContext from other thread after processing message").
#[test]
fn a_task_of_the_execution_context_runs_after_the_actor_has_stopped() {
  let mut kit = ActorTestKit::new("ActorThreadSpecAfterStop");
  let probe = kit.create_test_probe::<&'static str>();
  let probe_ref = probe.actor_ref().clone();
  let timeout = TestKitSettings::new().dilated(Duration::from_secs(5));

  let actor = kit.spawn(Behaviors::receive(move |ctx: &mut dyn ActorContext<Receiver<()>>, latch: Receiver<()>| {
    let probe_ref = probe_ref.clone();
    ctx
      .execution_context()
      .execute(Box::new(move || {
        latch.recv_timeout(timeout).expect("the test opens the latch");
        probe_ref.tell("the task has run");
      }))
      .expect("the executor takes the task");
    Behaviors::stopped()
  }));

  let (latch, closed) = mpsc::channel();
  actor.tell(closed);
  probe.expect_terminated(&actor);
  latch.send(()).expect("the task waits for the latch");
  probe.expect_message("the task has run");
  kit.shutdown_test_kit();
}

#[derive(Clone, Debug)]
struct MappedReply {
  mapper_thread: ThreadId,
  value: String,
}

// Substitute for ActorThreadSpec.scala:146-165 ("allow access from message adapter").
#[test]
fn message_adapter_runs_mapper_on_target_actor_receive_thread_and_reads_children() {
  let mut kit = ActorTestKit::new("ActorThreadSpecMessageAdapter");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();
  let echo = kit.spawn(echo_behavior());

  let _actor = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<MappedReply>| {
    let reply_adapter =
      ctx.message_adapter(|i: i32| MappedReply { mapper_thread: thread::current().id(), value: i.to_string() });
    echo.tell(EchoMsg { value: 17, reply_to: reply_adapter });

    let probe_ref = probe_ref.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<MappedReply>, msg: MappedReply| {
      assert_eq!(msg.mapper_thread, thread::current().id());
      assert!(ctx.children().is_empty());
      probe_ref.tell(msg.value);
      Behaviors::same()
    })
  }));

  probe.expect_message(String::from("17"));
  kit.shutdown_test_kit();
}

// Substitute for ActorThreadSpec.scala:167-187 ("allow access from ask response mapper").
#[test]
fn ask_response_mapper_runs_on_target_actor_receive_thread_and_reads_children() {
  let mut kit = ActorTestKit::new("ActorThreadSpecAskMapper");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();
  let echo = kit.spawn(echo_behavior());
  let timeout = TestKitSettings::new().dilated(Duration::from_secs(3));

  let _actor = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<MappedReply>| {
    ctx.ask(
      &echo,
      timeout,
      |reply_to| EchoMsg { value: 18, reply_to },
      |res: Result<i32, _>| {
        let i = res.expect("echo reply should succeed");
        MappedReply { mapper_thread: thread::current().id(), value: i.to_string() }
      },
    );

    let probe_ref = probe_ref.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<MappedReply>, msg: MappedReply| {
      assert_eq!(msg.mapper_thread, thread::current().id());
      assert!(ctx.children().is_empty());
      probe_ref.tell(msg.value);
      Behaviors::same()
    })
  }));

  probe.expect_message(String::from("18"));
  kit.shutdown_test_kit();
}

struct ReportSelfPathBehavior;

impl ExtensibleBehavior<ActorRef<String>> for ReportSelfPathBehavior {
  fn receive(
    &self,
    ctx: &mut dyn ActorContext<ActorRef<String>>,
    reply_to: ActorRef<String>,
  ) -> Result<Behavior<ActorRef<String>>, ActorError> {
    reply_to.tell(ctx.self_ref().path().to_string());
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _ctx: &mut dyn ActorContext<ActorRef<String>>,
    _signal: &Signal,
  ) -> Result<Behavior<ActorRef<String>>, ActorError> {
    Ok(Behaviors::same())
  }
}

// Substitute for ActorThreadSpec.scala:189-242 using a stateless ExtensibleBehavior.
#[test]
fn shared_extensible_behavior_receives_distinct_actor_context_self_paths() {
  let mut kit = ActorTestKit::new("ActorThreadSpecSharedExtensible");
  let shared = Behavior::from_extensible(Arc::new(ReportSelfPathBehavior));

  let ref1 = kit.spawn_named(shared.clone(), "actor-one");
  let ref2 = kit.spawn_named(shared, "actor-two");

  let probe1 = kit.create_test_probe::<String>();
  let probe2 = kit.create_test_probe::<String>();

  ref1.tell(probe1.actor_ref().clone());
  ref2.tell(probe2.actor_ref().clone());

  let path1 = probe1.receive_message();
  let path2 = probe2.receive_message();

  assert_eq!(path1, ref1.path().to_string());
  assert_eq!(path2, ref2.path().to_string());
  assert_ne!(path1, path2);
  kit.shutdown_test_kit();
}

// ActorThreadSpec.scala:244-278 and SupervisionSpec.scala:1557-1580.
// Sequential dispatch distinguishes wrong ownership from overlapping borrows.
#[test]
fn sharing_one_mutable_behavior_rejects_the_second_actor() {
  let kit = ActorTestKit::new("MutableOwner");
  let probe = kit.create_test_probe::<u32>();
  let reply = probe.actor_ref().clone();
  let shared = Behaviors::receive_mut(0, move |state, _, value: u32| {
    *state += value;
    reply.tell(*state);
    Behaviors::same()
  });
  let owner = kit.spawn(shared.clone());
  let other = kit.spawn(shared);
  owner.tell(1);
  assert_eq!(probe.receive_message(), 1);
  LoggingTestKit::error_cause::<WrongActorContextError>().with_occurrences(2).expect(kit.system(), || {
    other.tell(10);
    probe.expect_terminated(&other);
  });
  owner.tell(1);
  assert_eq!(probe.receive_message(), 2, "foreign delivery must not mutate the owner's state");
}
