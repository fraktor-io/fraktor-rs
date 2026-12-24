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
use crate::kernel::dispatch::calling_thread::ManualExecutor;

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
  let watcher = executor
    .try_spawn_child_from_weak(
      &executor.system_guardian,
      Props::new(move || TerminationRecorder(inbox.clone())),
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

#[test]
fn user_guardian_watch_does_not_deliver_a_duplicate_or_stale_ticket() {
  let executor = death_watch_executor();
  let user = executor.user_guardian().clone();
  let old = executor.try_spawn_user(Props::new(|| Guardian), Some("same")).unwrap();
  executor.run_until_idle();
  executor.watch_with(&user, &old, PoisonPill);
  executor.run_until_idle();
  executor.stop(&old);
  // Finish the old cell and leave the ordinary notice on the boundary.
  let task = ManualExecutor::pop(&executor.manual).unwrap();
  run_popped_task(&executor, task);
  let old_delivery = executor.boundary.poll().unwrap();
  let duplicate = old_delivery.message().downcast_ref::<UserGuardianWatchDelivery>().unwrap();
  assert_eq!(duplicate.notice.target(), &old);

  executor.deliver_non_cell_notice(&user, &old, true, false);
  assert!(executor.boundary.poll().is_none());
  executor.unwatch(&user, &old);
  let replacement = executor.try_spawn_user(Props::new(|| Guardian), Some("same")).unwrap();
  executor.watch(&user, &replacement);
  executor.run_until_idle();
  assert!(executor.is_watching(&user, &replacement));

  executor.watch_with(&user, &old, PoisonPill);
  let fresh = executor.boundary.poll().unwrap();
  let fresh_delivery = fresh.message().downcast_ref::<UserGuardianWatchDelivery>().unwrap();
  assert_eq!(fresh_delivery.notice.target(), &old);
  assert!(!fresh_delivery.notice.existence_confirmed());
  assert_ne!(duplicate.serial, fresh_delivery.serial);

  executor.set_guardian_strategy(SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Resume));
  replacement.tell(Kill, executor.dead_letters());
  executor.run_until_idle();
  assert_eq!(executor.inner.with(|s| s.user_guardian_last_sender.clone()), Some(replacement.clone()));

  let (recipient, message, sender) = old_delivery.into_parts();
  assert!(executor.deliver(recipient.unwrap(), message, sender, None));
  assert_eq!(
    executor.inner.with(|s| s.user_guardian_last_sender.clone()),
    Some(replacement.clone()),
    "a stale watch delivery is consumed without clearing the failure sender"
  );
  assert!(executor.inner.with(|s| s.user_guardian_pending_watches.contains_key(&old.watch_key())));
  executor.receive_user_guardian_watch_delivery(fresh_delivery, old.clone());
  executor.receive_user_guardian_watch_delivery(fresh_delivery, old);
  assert!(executor.inner.with(|s| s.user_guardian_pending_watches.is_empty()));
  assert!(executor.is_watching(&user, &replacement));
  assert!(!executor.guardian_is_down(&user), "a substituted PoisonPill is an ordinary custom value");
  executor.unwatch(&user, &replacement);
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

  let sends = take_observation(&executor).unwrap();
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
  let exits: [fn(&Executor); 6] = [
    |executor| executor.stop_user_guardian(),
    |executor| executor.mark_guardian_down(executor.user_guardian()),
    |executor| executor.mark_guardian_down(&executor.root_guardian),
    |executor| {
      executor.begin_termination();
      executor.advance_termination();
    },
    |executor| {
      executor.inner.with(|state| state.lifecycle.order_system_first());
      executor.begin_termination();
      executor.advance_termination();
    },
    |executor| {
      executor.fatal.store(true, Ordering::Release);
      executor.stop_all();
    },
  ];
  for exit in exits {
    let executor = death_watch_executor();
    let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
    let pending = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
    let user = executor.user_guardian().clone();
    executor.run_until_idle();
    executor.watch_with(
      &user,
      &target,
      RewatchOnDrop { shared: Arc::downgrade(&executor.shared), target: target.clone() },
    );
    executor.watch(&user, &pending);
    executor.run_until_idle();
    let queued = executor.prepare_user_guardian_watch_delivery(Terminated::new(pending.clone(), true, false)).unwrap();
    arm_observation(&executor);
    exit(&executor);
    let sends = take_observation(&executor).unwrap();
    let unwatch_count = sends
      .iter()
      .filter(|(recipient, message)| {
        recipient == &target && matches!(message, SystemMessage::Unwatch { watcher, .. } if watcher == &user)
      })
      .count();
    // An exit that has already closed `target`'s mailbox drops the Unwatch
    // there, so it never waits in a queue; the watch tables below still show
    // the watch closed.
    let target_open = executor.mailbox_of(&target).is_some_and(|mailbox| !mailbox.is_closed());
    assert_eq!(unwatch_count, usize::from(target_open));
    assert!(executor.guardian_is_down(&user));
    assert!(!executor.is_watching(&user, &target));
    assert!(executor.inner.with(|s| s.user_guardian_pending_watches.is_empty()));
    executor.receive_user_guardian_watch_delivery(&queued, pending);
    executor.run_until_idle();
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
#[should_panic(expected = "termination message was not overwritten from [Some(first)] to [Some(second)]")]
fn user_guardian_watch_with_another_value_of_the_same_type_panics() {
  let executor = death_watch_executor();
  let user = executor.user_guardian().clone();
  let target = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();
  executor.watch_with(&user, &target, String::from("first"));
  executor.watch_with(&user, &target, String::from("second"));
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
  assert!(executor.guardian_is_down(&user));
}
