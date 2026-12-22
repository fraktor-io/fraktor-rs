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

//! Port of Pekko v2.0.0 `dispatch/ForkJoinPoolStarvationSpec.scala`.
//!
//! The original leaves its case pending on JDK 17 and later, whose own pool
//! starves (issue #31117). The case is about the dispatcher's executor, which
//! here is `ForkJoinExecutor` (#118), so it runs. A constructor has no
//! `context` here, so `SelfBusyActor` sends its first tick from `pre_start`.

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};
use fraktor_testkit::test_kit::TestKit;
use std::sync::Arc;

const DISPATCHER: &str = "actorhang.task-dispatcher";
const MAILBOX: &str = "org.apache.pekko.dispatch.SingleConsumerOnlyUnboundedMailbox";
const ITERATIONS: usize = 1000;

fn spec_system() -> ActorSystem {
  let executor = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ForkJoin)
    .with_parallelism_factor(2.0)
    .with_parallelism_max(2)
    .with_parallelism_min(2)
    .with_throughput(5);
  let mailbox = DispatchSettings::builtin_mailbox_kind(MAILBOX).expect("mailbox-type").clone();
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher(DISPATCHER, MailboxDefinition::default())
    .set_dispatcher_mailbox_kind(DISPATCHER, mailbox)
    .set_dispatcher_executor_settings(DISPATCHER, executor);
  ActorSystem::with_setup(
    "ForkJoinPoolStarvationSpec",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  )
}

struct SelfBusyActor;

impl Actor for SelfBusyActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.self_ref().tell("tick", ctx.self_ref());
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"tick") {
      ctx.self_ref().tell("tick", ctx.self_ref());
    }
    Ok(())
  }
}

struct InnocentActor;

impl Actor for InnocentActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"ping") {
      ctx.sender().tell("All fine", ctx.self_ref());
    }
    Ok(())
  }
}

// PekkoForkJoinPool must: not starve tasks arriving from external dispatchers under high internal traffic
#[test]
fn not_starve_tasks_arriving_from_external_dispatchers_under_high_internal_traffic() {
  let mut kit = TestKit::new(spec_system());
  // Two busy actors take both threads. What they submit goes to the queue of
  // their own worker, so they could starve what arrives from outside.
  kit.system_mut().actor_of(Props::new(|| SelfBusyActor).with_dispatcher(DISPATCHER));
  kit.system_mut().actor_of(Props::new(|| SelfBusyActor).with_dispatcher(DISPATCHER));
  let innocent = kit.system_mut().actor_of(Props::new(|| InnocentActor).with_dispatcher(DISPATCHER));

  let test_actor = kit.test_actor();
  for _ in 0..ITERATIONS {
    innocent.tell("ping", test_actor.clone());
    kit.expect_msg(&"All fine");
  }
}
