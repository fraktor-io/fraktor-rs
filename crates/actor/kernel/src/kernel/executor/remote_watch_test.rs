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

//! Watches that involve remote references: a remote watchee is recognised in
//! every reference that names it, and remote watchers hear of an end first.

use super::*;
use crate::kernel::actor::actor_ref::ActorRefKind;

const WORKER: &str = "pekko://peer@10.0.0.2:2552/user/worker#77";

/// Decodes `path` once more, as a remote message that carries it does.
pub(super) fn decoded(path: &str) -> ActorRef {
  ActorRef::for_remote_path(ActorPath::from_string(path).expect("a valid remote path"))
}

/// The targets and flags of the `Terminated` messages an actor received.
pub(super) type Notices = Arc<Mutex<Vec<(ActorRef, bool, bool)>>>;

struct RecordsTerminated(Notices);

impl Actor for RecordsTerminated {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let notice = message.downcast_ref::<Terminated>().expect("only Terminated is sent");
    let entry = (notice.target().clone(), notice.existence_confirmed(), notice.address_terminated());
    self.0.lock().unwrap().push(entry);
    Ok(())
  }
}

pub(super) fn spawn_recorder(executor: &Executor) -> (ActorRef, Notices) {
  let notices = Notices::default();
  let inbox = notices.clone();
  let watcher = executor.try_spawn_user(Props::new(move || RecordsTerminated(inbox.clone())), None).unwrap();
  executor.run_until_idle();
  (watcher, notices)
}

fn watched_count(executor: &Executor, watcher: &ActorRef) -> usize {
  let mailbox = executor.mailbox_of(watcher).expect("the watcher runs");
  mailbox.with_cell_mut(|cell| cell.watching().take_all().len()).expect("the cell is in its mailbox")
}

#[test]
fn a_remote_watch_is_found_through_another_reference_to_the_same_actor() {
  let executor = death_watch_executor();
  let (watcher, _) = spawn_recorder(&executor);
  let (first, second) = (decoded(WORKER), decoded(WORKER));
  assert_eq!(first, second);

  executor.watch(&watcher, &first);
  executor.run_until_idle();
  assert!(executor.is_watching(&watcher, &second), "an equal reference names the same watch");
  executor.in_context_of(&watcher, |context| assert!(context.is_watching(&second)));

  for other in [
    "pekko://peer@10.0.0.2:2552/user/worker#78",
    "pekko://peer@10.0.0.2:2552/user/worker",
    "pekko://peer@10.0.0.2:2552/user/other#77",
    "pekko://peer@10.0.0.2:2552/user/worker/worker#77",
    "pekko://peer@10.0.0.2:2553/user/worker#77",
    "pekko://peer@10.0.0.3:2552/user/worker#77",
    "pekko://other@10.0.0.2:2552/user/worker#77",
    "tcp://peer@10.0.0.2:2552/user/worker#77",
  ] {
    assert!(!executor.is_watching(&watcher, &decoded(other)), "{other} names another actor");
  }
}

#[test]
fn unwatch_through_another_reference_ends_the_remote_watch() {
  let executor = death_watch_executor();
  let (watcher, notices) = spawn_recorder(&executor);
  let (first, second) = (decoded(WORKER), decoded(WORKER));
  executor.watch(&watcher, &first);
  executor.run_until_idle();

  executor.unwatch(&watcher, &second);
  executor.run_until_idle();

  assert!(!executor.is_watching(&watcher, &first));
  watcher.send_death_watch_notification(&first, true, false);
  executor.run_until_idle();
  assert!(notices.lock().unwrap().is_empty(), "an ended watch gives no Terminated");
}

#[test]
fn a_second_watch_through_another_reference_adds_no_remote_watch() {
  let executor = death_watch_executor();
  let (watcher, _) = spawn_recorder(&executor);
  executor.watch(&watcher, &decoded(WORKER));
  executor.watch(&watcher, &decoded(WORKER));
  executor.run_until_idle();

  assert_eq!(watched_count(&executor, &watcher), 1);
}

#[test]
fn a_notification_with_another_reference_gives_one_terminated() {
  let executor = death_watch_executor();
  let (watcher, notices) = spawn_recorder(&executor);
  let (first, second) = (decoded(WORKER), decoded(WORKER));
  executor.watch(&watcher, &first);
  executor.run_until_idle();

  watcher.send_death_watch_notification(&second, false, true);
  executor.run_until_idle();
  assert_eq!(*notices.lock().unwrap(), [(second, false, true)]);
  assert!(!executor.is_watching(&watcher, &first));

  watcher.send_death_watch_notification(&first, false, true);
  executor.run_until_idle();
  assert_eq!(notices.lock().unwrap().len(), 1, "the watch has ended already");
}

#[test]
fn a_watcher_without_a_cell_finds_a_remote_watch_through_another_reference() {
  let executor = death_watch_executor();
  let parent = executor.try_spawn_user(Props::empty(), None).unwrap();
  let function = executor.add_function_ref(&parent, |_, _| {});
  let (first, second) = (decoded(WORKER), decoded(WORKER));

  executor.function_ref_watch(&function, &first);
  assert!(executor.function_ref_is_watching(&function, &second));
  executor.function_ref_unwatch(&function, &second);
  assert!(!executor.function_ref_is_watching(&function, &first));
}

/// The names of the watchers in the order in which they were notified.
pub(super) type Order = Arc<Mutex<Vec<&'static str>>>;

/// Returns a reference at `path` that writes `name` down for each
/// `DeathWatchNotification` it gets. `kind` says whether it is remote.
pub(super) fn recording_watcher(
  executor: &Executor,
  path: &str,
  kind: ActorRefKind,
  name: &'static str,
  order: &Order,
) -> ActorRef {
  let path = ActorPath::from_string(path).expect("a valid path");
  let order = order.clone();
  let uid = path.uid();
  next_actor_ref(path, executor.boundary.clone()).with_uid(uid).with_kind(kind).with_system_route(Arc::new(
    move |message, _| {
      assert!(matches!(
        message,
        SystemMessage::DeathWatchNotification { existence_confirmed: true, address_terminated: false, .. }
      ));
      order.lock().unwrap().push(name);
    },
  ))
}

pub(super) fn watch_from_outside(executor: &Executor, watchee: &ActorRef, watcher: &ActorRef) {
  let message = SystemMessage::Watch { watchee: watchee.clone(), watcher: watcher.clone() };
  executor.send_system_message(watchee, message);
}

#[test]
fn a_stopping_actor_notifies_remote_watchers_before_local_watchers() {
  let executor = death_watch_executor();
  let watchee = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let order = Order::default();
  for (path, kind, name) in [
    ("pekko://DeathWatch/user/a", ActorRefKind::Child, "local a"),
    ("pekko://peer@10.0.0.2:2552/user/a#1", ActorRefKind::Remote, "remote a"),
    ("pekko://DeathWatch/user/b", ActorRefKind::Child, "local b"),
    ("pekko://peer@10.0.0.2:2552/user/b#2", ActorRefKind::Remote, "remote b"),
  ] {
    watch_from_outside(&executor, &watchee, &recording_watcher(&executor, path, kind, name, &order));
  }
  executor.run_until_idle();

  executor.stop(&watchee);
  executor.run_until_idle();

  let mut order = order.lock().unwrap().clone();
  assert_eq!(order.len(), 4, "each watcher is notified once: {order:?}");
  order[..2].sort_unstable();
  order[2..].sort_unstable();
  assert_eq!(order, ["remote a", "remote b", "local a", "local b"]);
}

#[test]
fn a_remote_watcher_is_listed_once_and_removed_through_another_reference() {
  let executor = death_watch_executor();
  let watchee = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  let order = Order::default();
  let remote = |name| recording_watcher(&executor, WORKER, ActorRefKind::Remote, name, &order);
  watch_from_outside(&executor, &watchee, &remote("first"));
  watch_from_outside(&executor, &watchee, &remote("second"));
  executor.run_until_idle();
  let listed = |cell: &mut ActorCell| cell.death_watch_mut().take_watchers();
  let mailbox = executor.mailbox_of(&watchee).unwrap();
  assert_eq!(mailbox.with_cell_mut(listed).unwrap().len(), 1);

  watch_from_outside(&executor, &watchee, &remote("first"));
  let unwatch = SystemMessage::Unwatch { watchee: watchee.clone(), watcher: remote("second") };
  executor.send_system_message(&watchee, unwatch);
  executor.run_until_idle();
  assert!(mailbox.with_cell_mut(listed).unwrap().is_empty());
}
