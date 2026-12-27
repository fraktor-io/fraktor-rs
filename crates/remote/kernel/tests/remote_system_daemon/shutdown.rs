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

//! The end of the daemon and of the supervisors, where the contract has no word for it
//! (`RemoteDaemon.scala:147-281`).

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Weak},
  thread,
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, system_guardian::TerminationHook, Props};

use super::{DaemonHost, Request, Supervisor, Trust};

fn hook(daemon: &ActorRef) {
  daemon.tell(TerminationHook, daemon.no_sender());
}

/// The switch lets its holder in again (`LockUtil.scala:94-110`), so a hook that the creation itself sends
/// finds no child yet.
#[test]
fn a_hook_from_within_a_creation_is_done_at_once() {
  let mut host = DaemonHost::new(Trust::Open);
  let daemon = host.daemon.actor_ref().clone();
  host.provider.during_next_creation(move || {
    hook(&daemon);
    Ok(None)
  });
  host.deploy(1, Request::ListedClass);
  assert_eq!((host.hook_dones(), host.view().running), (1, [1].into()));
  host.end_child(1);
  assert_eq!(host.hook_dones(), 2, "the end of the last child reports again");
  host.finish();
}

/// Every thread deploys a child of its own, and one thread sends the hook in between.
#[test]
fn a_hook_among_deployments_of_other_threads_leaves_no_child() {
  let mut host = DaemonHost::new(Trust::Open);
  thread::scope(|scope| {
    for child in [1, 2, 3] {
      let (daemon, message) = (host.daemon.actor_ref().clone(), host.message(child, Request::ListedClass));
      scope.spawn(move || daemon.tell(message, daemon.no_sender()));
    }
    let daemon = host.daemon.actor_ref().clone();
    scope.spawn(move || hook(&daemon));
  });
  host.settle();
  assert!(host.hook_dones() == 0 || host.provider.created().is_empty());
  for child in [1, 2, 3] {
    host.run_held(child);
  }
  for (path, actor) in host.provider.created() {
    assert!(host.node.system.is_actor_terminated(&actor), "{path} has ended");
  }
  assert_eq!(host.hook_dones(), 1, "the last child ends the hook");
  assert!(host.provider.watched().is_empty());
  host.finish();
}

/// The end of the last child is the last message that the daemon gets, so nothing would finish the hook
/// later.
#[test]
fn a_watch_that_unwinds_does_not_hold_the_hook_back() {
  let mut host = DaemonHost::new(Trust::Open);
  host.deploy(1, Request::ListedClass);
  host.hook();
  host.provider.unwind_next_unwatch();
  let (daemon, child) = (host.daemon.actor_ref().clone(), host.child(1));
  let ended = catch_unwind(AssertUnwindSafe(|| daemon.send_death_watch_notification(&child, true, false)));
  assert!(ended.is_err(), "the sender sees the unwind");
  assert_eq!(host.hook_dones(), 1);
  host.finish();
}

/// The death watch of a child that has ended already answers within the watch, so the daemon hears of the
/// end in the middle of the creation (`RemoteDaemon.scala:147-153, 256-271`).
#[test]
fn a_child_that_has_ended_before_its_watch_leaves_nothing_behind() {
  let mut host = DaemonHost::new(Trust::Open);
  let ended = host.ended_actor();
  host.provider.during_next_creation(move || Ok(Some(ended)));
  host.deploy(1, Request::ListedClass);
  assert!(host.provider.watched().is_empty(), "the only child is gone");
  let elements = || DaemonHost::names(DaemonHost::elements(1));
  assert_eq!(host.identify(elements()), Some(None), "the table is empty");

  host.deploy(2, Request::ListedClass);
  let ended = host.ended_actor();
  host.provider.during_next_creation(move || Ok(Some(ended)));
  host.deploy(1, Request::ListedClass);
  assert_eq!(host.provider.watched(), [DaemonHost::supervisor(Supervisor::West)], "child 2 is left");
  assert_eq!(host.identify(elements()), Some(None));

  host.end_child(2);
  assert!(host.provider.watched().is_empty());
  host.hook();
  assert_eq!(host.hook_dones(), 1, "no child is left");
  host.finish();
}

/// A child whose supervisor nobody watches would outlive it, so the creation is undone.
#[test]
fn a_supervisor_watch_that_unwinds_undoes_the_creation() {
  let mut host = DaemonHost::new(Trust::Open);
  host.provider.unwind_next_watch();
  let message = host.message(1, Request::ListedClass);
  assert!(catch_unwind(AssertUnwindSafe(|| host.tell(message))).is_err(), "the sender sees the unwind");
  let elements = DaemonHost::names(DaemonHost::elements(1));
  assert_eq!(host.identify(elements), Some(None), "the table is empty");
  host.run_held(1);
  let (path, actor) = host.provider.created()[0].clone();
  assert!(host.node.system.is_actor_terminated(&actor), "{path} is told to stop");
  assert!(host.provider.watched().is_empty());

  host.deploy(2, Request::ListedClass);
  assert_eq!(host.provider.watched(), [DaemonHost::supervisor(Supervisor::West)], "the next child is the first");
  host.end_child(2);
  host.hook();
  assert_eq!(host.hook_dones(), 1, "no child is left");
  host.finish();
}

/// `RemoteDaemon.scala:147, 154`: `isLocal` alone tells a child from a supervisor. The end of a supervisor
/// on this node is the one of a non-child and stops nobody, and the end of one on another node stops its
/// children.
#[test]
fn only_a_supervisor_on_another_node_takes_its_children_with_it() {
  let mut host = DaemonHost::new(Trust::Open);
  let supervisor = host.node.system.actor_of(Props::empty());
  host.settle();
  for child in [1, 2] {
    let message = host.message_of(child, Request::ListedClass, supervisor.clone());
    host.tell(message);
  }
  host.deploy(3, Request::ListedClass);
  let created = host.provider.created();
  host.node.system.stop(&supervisor);
  host.settle();
  assert!(host.node.system.is_actor_terminated(&supervisor));
  assert!(host.log().last().is_some_and(|line| line.starts_with("warning: trying to remove non-child ")));
  for (child, (path, actor)) in [1, 2].into_iter().zip(&created) {
    host.run_held(child);
    assert!(!host.node.system.is_actor_terminated(actor), "{path} goes on");
    let elements = DaemonHost::names(DaemonHost::elements(child));
    assert_eq!(host.identify(elements), Some(Some(actor.clone())), "child {child} stays in the table");
  }

  host.end_supervisor(Supervisor::East);
  let elements = DaemonHost::names(DaemonHost::elements(3));
  assert_eq!(host.identify(elements), Some(None), "child 3 has left the table");
  host.run_held(3);
  assert!(host.node.system.is_actor_terminated(&host.child(3)), "child 3 is told to stop");

  host.hook();
  for child in [1, 2] {
    host.run_held(child);
  }
  assert_eq!(host.hook_dones(), 1, "the hook stops the children that are left");
  host.finish();
}

/// `RemoteDaemon.scala:147-165`: the children left the table with their supervisor, so each one that ends
/// later is a non-child.
#[test]
fn a_child_that_outlives_its_supervisor_is_no_child_when_it_ends() {
  let mut host = DaemonHost::new(Trust::Open);
  host.deploy(1, Request::ListedClass);
  host.end_supervisor(Supervisor::West);
  assert_eq!(host.view().orphaned, [1].into());
  host.end_child(1);
  assert!(host.log().last().is_some_and(|line| line.starts_with("warning: trying to remove non-child ")));
  host.finish();
}

/// The system holds the daemon, and the daemon holds the provider. Nothing may lead back.
#[test]
fn the_end_of_the_system_releases_the_provider() {
  let mut host = DaemonHost::new(Trust::Open);
  let kept: Weak<()> = {
    let witness = Arc::new(());
    let kept = Arc::downgrade(&witness);
    host.provider.during_next_creation(move || {
      drop(witness);
      Ok(None)
    });
    kept
  };
  host.finish();
  assert!(kept.upgrade().is_some(), "the step has not run");
  drop(host);
  assert!(kept.upgrade().is_none(), "nothing keeps the provider after the daemon and its system");
}
