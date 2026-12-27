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

use super::*;
use crate::kernel::actor::system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone};

struct HookTerminationRecorder {
  received: Arc<Mutex<Vec<ActorRef>>>,
  system_guardian: ActorRef,
}

impl Actor for HookTerminationRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let me = context.self_ref();
    self.system_guardian.tell(RegisterTerminationHook, me);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.received.lock().unwrap().push(notice.target().clone());
    } else if message.is::<TerminationHook>() {
      let me = context.self_ref();
      context.sender().tell(TerminationHookDone, me);
    }
    Ok(())
  }
}

fn registered_watchers(executor: &Executor, target: &ActorRef) -> Vec<ActorRef> {
  executor
    .mailbox_of(target)
    .and_then(|mailbox| mailbox.with_cell_mut(|cell| cell.death_watch_mut().take_watchers()))
    .unwrap()
}

#[test]
fn user_guardian_watch_keeps_the_incoming_direction_during_shutdown() {
  let executor = death_watch_executor();
  let user = executor.user_guardian().clone();
  let target = executor.try_spawn_user(Props::new(|| Guardian), Some("watchee")).unwrap();
  let received = Arc::new(Mutex::new(Vec::new()));
  let inbox = received.clone();
  let system_guardian = executor.system_guardian.clone();
  let watcher = executor
    .try_spawn_child_from_weak(
      &executor.system_guardian,
      Props::new(move || HookTerminationRecorder { received: inbox.clone(), system_guardian: system_guardian.clone() }),
      Some("observer"),
      SupervisorStrategy::default_strategy(),
    )
    .unwrap();
  executor.run_until_idle();
  executor.watch(&watcher, &user);
  executor.watch(&user, &target);
  executor.run_until_idle();
  assert!(executor.is_watching(&watcher, &user));
  assert!(executor.is_watching(&user, &target));

  executor.stop(&target);
  super::settle_now(&executor);
  assert!(executor.is_terminated());
  assert_eq!(*received.lock().unwrap(), [user]);
}

struct RewatchOnDrop {
  shared: Weak<SharedTables>,
  target: ActorRef,
}

impl PartialEq for RewatchOnDrop {
  fn eq(&self, other: &Self) -> bool {
    Weak::ptr_eq(&self.shared, &other.shared) && self.target == other.target
  }
}

impl Drop for RewatchOnDrop {
  fn drop(&mut self) {
    if let Some(shared) = self.shared.upgrade() {
      shared.watch(shared.user_guardian(), &self.target);
    }
  }
}

#[test]
fn user_guardian_watch_reentrant_drop_preserves_target_side_command_order() {
  let executor = death_watch_executor();
  let user = executor.user_guardian().clone();
  let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let shared = Arc::downgrade(&executor.shared);
  executor.run_until_idle();
  arm_observation(&executor);
  executor.watch_with(&user, &target, RewatchOnDrop { shared: shared.clone(), target: target.clone() });
  executor.unwatch(&user, &target);
  observed_drain(&executor);

  let sends: Vec<_> =
    take_observation(&executor).unwrap().into_iter().filter(|(recipient, _)| recipient == &target).collect();
  assert!(matches!(&sends[..], [
    (first, SystemMessage::Watch { .. }),
    (second, SystemMessage::Unwatch { .. }),
    (third, SystemMessage::Watch { .. }),
  ] if first == &target && second == &target && third == &target));
  assert!(executor.is_watching(&user, &target));
  executor.unwatch(&user, &target);
  executor.run_until_idle();
  assert!(registered_watchers(&executor, &target).is_empty());
  drop(executor);
  assert!(shared.upgrade().is_none());
}

#[test]
fn user_guardian_watch_closes_on_every_down_path_and_refuses_drop_reentry() {
  let exits: [fn(&Executor); 4] = [
    |executor| {
      executor.stop(executor.user_guardian());
      executor.run_until_idle();
    },
    |executor| {
      executor.begin_termination();
      executor.run_until_idle();
    },
    |executor| {
      executor.stop(&executor.root_guardian);
      executor.run_until_idle();
    },
    |executor| {
      executor.force_release();
    },
  ];
  for exit in exits {
    let executor = death_watch_executor();
    let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
    let user = executor.user_guardian().clone();
    executor.run_until_idle();
    executor.watch_with(
      &user,
      &target,
      RewatchOnDrop { shared: Arc::downgrade(&executor.shared), target: target.clone() },
    );
    executor.run_until_idle();
    exit(&executor);
    assert!(executor.guardian_is_down(&user));
    assert!(!executor.is_watching(&user, &target));
    if !executor.is_actor_terminated(&target) {
      assert!(registered_watchers(&executor, &target).is_empty());
    }
  }
}

// Pekko's `checkWatchingSame` compares the messages with `!=`
// (DeathWatch.scala:126-131): an equal value of the same type registers
// nothing new (#1468).
#[test]
fn user_guardian_watch_with_an_equal_message_is_idempotent() {
  let executor = death_watch_executor();
  let user = executor.user_guardian().clone();
  let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();
  executor.watch_with(&user, &target, String::from("first"));
  executor.watch_with(&user, &target, String::from("first"));
  executor.run_until_idle();
  assert!(executor.is_watching(&user, &target));
}

// Another value of the same type is another message (#1468).
#[test]
fn user_guardian_watch_with_another_value_of_the_same_type_is_refused() {
  let executor = death_watch_executor();
  let user = executor.user_guardian().clone();
  let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();
  executor.watch_with(&user, &target, String::from("first"));
  executor.in_context_of(&user, |context| {
    let refused = context.watch_with(&target, String::from("second")).expect_err("another value is another message");
    let text = "termination message was not overwritten from [Some(first)] to [Some(second)]";
    assert!(refused.to_string().contains(text), "{refused}");
  });
}

// What `checkWatchingSame` throws fails the actor that handles the `Watch`
// (DeathWatch.scala:126-132, ActorCell.scala:542-543), here the guardian
// (#2410).
#[test]
fn an_outside_watch_over_a_message_of_the_user_guardian_fails_the_guardian() {
  let executor = death_watch_executor();
  let user = executor.user_guardian().clone();
  let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();
  executor.watch_with(&user, &target, String::from("first"));
  executor.watch(&user, &target);
  executor.run_until_idle();
  assert!(executor.guardian_is_down(&user));
}
