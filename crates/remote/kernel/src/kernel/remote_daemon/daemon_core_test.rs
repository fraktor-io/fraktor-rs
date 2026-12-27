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

//! What reaches the daemon before it knows its own reference.

extern crate fraktor_remote_testkit;
extern crate std;

use std::{
  collections::VecDeque,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
  },
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::ActorCreationError,
    setup::ActorSystemSetup,
    system_guardian::{TerminationHook, TerminationHookDone},
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
  sync::Arc,
};

use super::DaemonCore;
use crate::kernel::{
  remote_daemon::RemoteDaemonHost,
  serialization::remote_deployment::{DaemonMsgCreate, RemoteDeploymentAllowList},
};

/// A system that nobody runs: the daemon and the terminator work on the thread of the test.
struct IdleBoundary {
  envelopes: Mutex<VecDeque<Envelope>>,
  is_closed: AtomicBool,
  started: Instant,
}

impl IdleBoundary {
  fn new() -> Self {
    Self { envelopes: Mutex::default(), is_closed: AtomicBool::new(false), started: Instant::now() }
  }
}

impl ShardBoundary for IdleBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.started.elapsed())
  }

  fn post(&self, envelope: Envelope) {
    self.envelopes.lock().expect("envelopes").push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.envelopes.lock().expect("envelopes").pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.envelopes.lock().expect("envelopes").is_empty()
  }

  fn close(&self) {
    self.is_closed.store(true, Ordering::SeqCst);
  }

  fn is_closed(&self) -> bool {
    self.is_closed.load(Ordering::SeqCst)
  }
}

struct NoProvider;

impl RemoteDaemonHost for NoProvider {
  fn create_child(&self, _create: &DaemonMsgCreate, path: &ActorPath) -> Result<ActorRef, ActorCreationError> {
    panic!("nothing is deployed at {path}")
  }

  fn watch_supervisor(&self, _supervisor: &ActorRef, _daemon: &ActorRef) {}

  fn unwatch_supervisor(&self, _supervisor: &ActorRef, _daemon: &ActorRef) {}
}

#[test]
fn a_message_before_the_registration_is_handled_with_it() {
  let mut system = ActorSystem::with_setup("daemon", Arc::new(IdleBoundary::new()), ActorSystemSetup::empty());
  let dones = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&dones);
  let terminator = system.function_ref("terminator", move |_, message| {
    assert!(message.is::<TerminationHookDone>());
    counted.fetch_add(1, Ordering::SeqCst);
  });
  let allow_list = RemoteDeploymentAllowList::disabled();
  let core = DaemonCore::new(system.downgrade(), terminator, allow_list, false, NoProvider);
  let this = system.function_ref("remote", |_, _| {});

  core.receive(None, &Message::new(TerminationHook));
  assert_eq!(dones.load(Ordering::SeqCst), 0, "the answer has no sender yet");
  core.register(&this);
  assert_eq!(dones.load(Ordering::SeqCst), 1, "the hook is not lost");

  drop(system.terminate());
  system.run_until_idle();
}
