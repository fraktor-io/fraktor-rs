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

//! A deployment whose creation the test holds open, and the hooks that arrive meanwhile.

use std::{
  sync::mpsc::{channel, Sender},
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  error::{ActorCreationError, InvalidActorNameError},
  system_guardian::TerminationHook,
};
use fraktor_remote_kernel::kernel::serialization::remote_deployment::DaemonMsgCreate;

use super::{Ending, TestProvider};
use crate::support::TestTime;

/// Long enough for a thread that has nothing to wait for.
const GRACE: Duration = Duration::from_millis(20);
const PATIENCE: Duration = Duration::from_secs(10);

pub(crate) struct OpenCreation {
  pub(crate) child: usize,
  end: Sender<Ending>,
  deployment: JoinHandle<()>,
  hooks: Vec<JoinHandle<()>>,
}

impl OpenCreation {
  /// Sends `message` on a thread of its own, and returns once the provider is in the middle of it. The
  /// child is `ended`, an actor that has ended, when the creation ends with [`Ending::Ended`].
  pub(crate) fn start(
    child: usize,
    message: DaemonMsgCreate,
    ended: ActorRef,
    daemon: &ActorRef,
    provider: &TestProvider,
  ) -> Self {
    let (entered, has_entered) = channel();
    let (end, ending) = channel();
    provider.during_next_creation(move || {
      entered.send(()).expect("the test waits for the creation");
      match ending.recv().expect("the test ends the creation") {
        | Ending::Made => Ok(None),
        | Ending::Ended => Ok(Some(ended)),
        | Ending::Refused => Err(ActorCreationError::InvalidName(InvalidActorNameError::null_name())),
        | Ending::Fatal => panic!("the provider unwinds"),
      }
    });
    let daemon = daemon.clone();
    let deployment = thread::spawn(move || daemon.tell(message, daemon.no_sender()));
    has_entered.recv_timeout(TestTime::dilated(PATIENCE)).expect("the creation starts");
    Self { child, end, deployment, hooks: Vec::new() }
  }

  /// Sends a termination hook from another thread, and gives it the time to return.
  pub(crate) fn hook(&mut self, daemon: &ActorRef) {
    let (sending, is_sending) = channel();
    let daemon = daemon.clone();
    let hook = thread::spawn(move || {
      sending.send(()).expect("the test waits for the hook");
      daemon.tell(TerminationHook, daemon.no_sender());
    });
    is_sending.recv_timeout(TestTime::dilated(PATIENCE)).expect("the hook starts");
    Self::has_returned(&hook, GRACE);
    self.hooks.push(hook);
  }

  pub(crate) fn hook_waits(&self) -> bool {
    self.hooks.iter().any(|hook| !hook.is_finished())
  }

  /// Lets the creation end. Returns whether the deployment came back without a panic, and whether a hook
  /// still waits.
  pub(crate) fn finish(self, ending: Ending) -> (bool, bool) {
    self.end.send(ending).expect("the provider waits");
    let has_returned = self.deployment.join().is_ok();
    let mut hook_waits = false;
    for hook in self.hooks {
      if Self::has_returned(&hook, PATIENCE) {
        hook.join().expect("the hook returns");
      } else {
        hook_waits = true;
      }
    }
    (has_returned, hook_waits)
  }

  fn has_returned(thread: &JoinHandle<()>, limit: Duration) -> bool {
    let deadline = Instant::now() + TestTime::dilated(limit);
    while !thread.is_finished() && Instant::now() < deadline {
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
    thread.is_finished()
  }
}
