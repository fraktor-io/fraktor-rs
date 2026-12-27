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

//! A termination hook that arrives while the daemon creates a child (`RemoteDaemon.scala:224-281`).
//!
//! Pekko holds the `terminating` switch during a creation, so the hook waits for it. Here the hook does not
//! wait, so it must not be done before the creation is over.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{mpsc, Arc, Weak},
  thread,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  error::{ActorCreationError, InvalidActorNameError},
  system_guardian::TerminationHook,
};

use super::{DaemonHost, Request, Supervisor, Trust};

fn hook(daemon: &ActorRef) {
  daemon.tell(TerminationHook, daemon.no_sender());
}

#[test]
fn a_hook_during_a_creation_waits_for_the_new_child() {
  let mut host = DaemonHost::new(Trust::Open);
  let daemon = host.daemon.actor_ref().clone();
  let (send, dones) = mpsc::channel();
  let seen = host.hook_dones_probe();
  host.provider.during_next_creation(move || {
    hook(&daemon);
    send.send(seen()).expect("the test listens");
    Ok(())
  });
  host.deploy(1, Request::ListedClass);
  assert_eq!(dones.recv(), Ok(0), "a creation is under way");
  let view = host.view();
  assert_eq!((view.stopping, view.hook_dones), ([1].into(), 0), "the new child is told to stop");
  host.end_child(1);
  assert_eq!(host.hook_dones(), 1);
  assert!(host.provider.watched().is_empty());
  host.finish();
}

#[test]
fn a_hook_during_a_creation_that_fails_is_done() {
  let mut host = DaemonHost::new(Trust::Open);
  let daemon = host.daemon.actor_ref().clone();
  host.provider.during_next_creation(move || {
    hook(&daemon);
    Err(ActorCreationError::InvalidName(InvalidActorNameError::null_name()))
  });
  host.tell(host.message(1, Request::ListedClass, 41));
  assert_eq!(host.hook_dones(), 1);
  let log = host.log();
  assert!(log.iter().any(|line| line.starts_with("error: exception while processing remote command [")), "{log:?}");
  host.finish();
}

#[test]
fn a_hook_during_a_creation_that_unwinds_is_done() {
  let mut host = DaemonHost::new(Trust::Open);
  let daemon = host.daemon.actor_ref().clone();
  host.provider.during_next_creation(move || {
    hook(&daemon);
    panic!("the provider unwinds")
  });
  let message = host.message(1, Request::ListedClass, 41);
  assert!(catch_unwind(AssertUnwindSafe(|| host.tell(message))).is_err());
  assert_eq!(host.hook_dones(), 1);
  assert!(host.provider.created().is_empty());
  host.finish();
}

/// Every thread deploys a child of its own, and one thread sends the hook in between.
#[test]
fn a_hook_among_deployments_of_other_threads_leaves_no_child() {
  let mut host = DaemonHost::new(Trust::Open);
  thread::scope(|scope| {
    for child in [1, 2, 3] {
      let (daemon, message) = (host.daemon.actor_ref().clone(), host.message(child, Request::ListedClass, 41));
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
      Ok(())
    });
    kept
  };
  host.finish();
  assert!(kept.upgrade().is_some(), "the step has not run");
  drop(host);
  assert!(kept.upgrade().is_none(), "nothing keeps the provider after the daemon and its system");
}
