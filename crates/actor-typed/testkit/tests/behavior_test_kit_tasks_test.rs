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

//! Tests of the tasks that a behavior hands to its execution context in
//! `BehaviorTestKit` (#2684), for what the replay of
//! `behavior_test_kit_tasks.qnt` does not show.

use std::{
  convert::Infallible,
  sync::{Arc, Mutex},
};

use crate::support::Promise;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;

/// Pekko's callbacks of a future are tasks of the execution context. Here the
/// kit polls the future when it runs the self inbox, and that poll may hand
/// over tasks as well.
#[test]
fn a_piped_future_gets_its_value_from_a_task_that_its_poll_hands_over() {
  let handled = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&handled);
  let mut kit = BehaviorTestKit::new(Behaviors::receive(move |ctx: &mut dyn ActorContext<u32>, message: u32| {
    if message == 0 {
      let executor = ctx.execution_context();
      let value = async move {
        let promise = Promise::new();
        let completed = promise.clone();
        executor.execute(Box::new(move || completed.complete(7))).expect("the executor takes the task");
        Ok::<_, Infallible>(promise.await)
      };
      ctx.pipe_to_self(value, |value| value.expect("the value of the promise"));
    } else {
      seen.lock().unwrap().push(message);
    }
    Behaviors::same()
  }));

  kit.run(0);
  while kit.self_inbox().has_messages() {
    kit.run_one();
  }
  assert_eq!(*handled.lock().unwrap(), [7]);
}

#[test]
fn a_behavior_below_a_transformer_hands_its_tasks_to_the_kit() {
  let did = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&did);
  let inner: Behavior<u32> = Behaviors::receive(move |ctx, message| {
    let seen = Arc::clone(&seen);
    ctx
      .execution_context()
      .execute(Box::new(move || seen.lock().unwrap().push(message)))
      .expect("the executor takes the task");
    Behaviors::same()
  });
  let mut kit = BehaviorTestKit::new(inner.transform_messages(|message: String| message.parse().ok()));

  kit.run("7".to_owned());
  assert_eq!(*did.lock().unwrap(), [7]);
}

/// Hands a task over as it is dropped.
struct HandsOver {
  context: Arc<dyn TaskExecutor>,
  held: Arc<()>,
}

impl Drop for HandsOver {
  fn drop(&mut self) {
    let left = (Arc::clone(&self.held), Arc::clone(&self.context));
    self.context.execute(Box::new(move || drop(left))).expect("the executor takes the task");
  }
}

/// A task that waits may hold the execution context that keeps it. So may one that comes
/// when the first is dropped.
#[test]
fn a_task_that_has_not_run_goes_with_the_kit() {
  let held = Arc::new(());
  let watched = Arc::downgrade(&held);
  let mut kit: BehaviorTestKit<()> = BehaviorTestKit::new(Behaviors::receive_signal(move |ctx, _signal| {
    let left = HandsOver { context: ctx.execution_context(), held: Arc::clone(&held) };
    ctx.execution_context().execute(Box::new(move || drop(left))).expect("the executor takes the task");
    Behaviors::same()
  }));

  kit.signal(&Signal::PreRestart);
  drop(kit);
  assert!(watched.upgrade().is_none(), "the task outlives its kit");
}
