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

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef, actor_system::coordinated_shutdown::CoordinatedShutdown,
};
use fraktor_remote_testkit::{
  testconductor::{
    extension::{Pending, TestConductorError},
    throttle_domain::Direction,
    RoleName,
  },
  FakeClock,
};
use serde::Deserialize;

use crate::support::TestNodes;

/// Longer than any walk, so that nothing times out.
const TIMEOUT: Duration = Duration::from_secs(600);
/// The most rounds in which both systems do what is left to do.
const ROUNDS: usize = 32;

/// What the last command has returned.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Answer {
  #[default]
  NotAsked,
  Awaited,
  Confirmed,
  Disconnected,
}

/// What the test on the node `a` sees, and whether `b` has cleaned up.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct View {
  pub(crate) answer: Answer,
  pub(crate) server_runs: bool,
  pub(crate) cleaned_up: bool,
}

/// The node `a` with the controller, and the node `b`, whose end the model follows.
pub(crate) struct EndHost {
  nodes: TestNodes,
  /// The name of the node `b`.
  client: RoleName,
  /// The server of the controller for the connection to `b`.
  server: ActorRef,
  waiting: Option<Pending<()>>,
  answer: Answer,
  has_cleaned_up: Arc<AtomicBool>,
}

impl EndHost {
  pub(crate) fn new(client: RoleName) -> Self {
    let mut nodes = TestNodes::start(TIMEOUT, Arc::new(FakeClock::new(0)));
    let has_cleaned_up = Arc::new(AtomicBool::new(false));
    let noted = Arc::clone(&has_cleaned_up);
    let clean_up = move || {
      noted.store(true, Ordering::Release);
      async { Ok(()) }
    };
    CoordinatedShutdown::get(&*nodes.specs[1].system_mut())
      .add_task("before-service-unbind", "clean-up", clean_up)
      .expect("the phase is known");
    let system = nodes.specs[0].system_mut();
    // The client of `a` is the first one to connect, and that of `b` the second one.
    let path = ["system", "controller", "in-memory-server2"]
      .iter()
      .fold(system.dead_letters().path().parent(), |path, name| path.with_child(name));
    let server = system.resolve_actor_ref(&path);
    assert_eq!(server.path(), path, "the server for `b` runs");
    Self { nodes, client, server, waiting: None, answer: Answer::default(), has_cleaned_up }
  }

  /// Runs both systems until neither has anything left to do for the other one.
  fn settle(&mut self) {
    for _ in 0..ROUNDS {
      self.nodes.turn();
    }
    let Some(waiting) = self.waiting.take() else { return };
    if !waiting.is_completed() {
      self.answer = Answer::Awaited;
      self.waiting = Some(waiting);
      return;
    }
    self.answer = match waiting.wait(Duration::ZERO) {
      | Ok(()) => Answer::Confirmed,
      | Err(cause) if cause.to_string().contains("client disconnected in state Ready") => Answer::Disconnected,
      | Err(cause) => panic!("the command fails for another reason: {cause}"),
    };
  }

  fn ask(&mut self, asked: Result<Pending<()>, TestConductorError>) {
    self.waiting = Some(asked.expect("the controller runs"));
    self.settle();
  }

  pub(crate) fn command(&mut self) {
    let asked = self.nodes.conductors[0].blackhole(self.client.clone(), RoleName::new("a"), Direction::Both);
    self.ask(asked);
  }

  pub(crate) fn ignored_command(&mut self) {
    let asked = self.nodes.conductors[0].disconnect(self.client.clone(), RoleName::new("a"));
    self.ask(asked);
  }

  pub(crate) fn shutdown(&mut self, abort: bool) {
    let asked = self.nodes.conductors[0].shutdown(self.client.clone(), abort);
    self.ask(asked);
    self.expect_the_end();
  }

  /// The system of `b` ends without a word to `a`. Its client closes the control channel as it stops.
  pub(crate) fn lose(&mut self) {
    self.nodes.specs[1].system_mut().downgrade().abort();
    self.settle();
    self.expect_the_end();
  }

  fn expect_the_end(&mut self) {
    assert!(self.nodes.specs[1].system_mut().when_terminated().is_completed(), "the system of `b` has ended");
  }

  pub(crate) fn view(&mut self) -> View {
    View {
      answer: self.answer,
      server_runs: !self.nodes.specs[0].system_mut().is_actor_terminated(&self.server),
      cleaned_up: self.has_cleaned_up.load(Ordering::Acquire),
    }
  }

  pub(crate) fn finish(&mut self) {
    self.nodes.finish();
  }
}
