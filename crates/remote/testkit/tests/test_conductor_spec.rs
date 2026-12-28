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

//! `remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala` with both
//! nodes in one process.

mod support {
  mod test_nodes;

  pub(super) use test_nodes::TestNodes;
}

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::coordinated_shutdown::CoordinatedShutdown, address::AddressFromUriString,
};
use fraktor_remote_testkit::{
  testconductor::{extension::TestConductorError, throttle_domain::Direction, RoleName},
  FakeClock,
};

use support::TestNodes;

const BARRIER_TIMEOUT: Duration = Duration::from_secs(10);

fn start() -> TestNodes {
  TestNodes::start(BARRIER_TIMEOUT, Arc::new(FakeClock::new(0)))
}

/// Lets both nodes enter `names`, each on a thread of its own as in two processes.
fn enter_together(nodes: &mut TestNodes, names: [&'static str; 2]) -> Vec<Result<(), TestConductorError>> {
  let waits: Vec<_> = nodes
    .conductors
    .iter()
    .zip(names)
    .map(|(conductor, name)| {
      let conductor = conductor.clone();
      thread::spawn(move || conductor.enter(&[name]))
    })
    .collect();
  while waits.iter().any(|wait| !wait.is_finished()) {
    nodes.turn();
    thread::yield_now();
  }
  waits.into_iter().map(|wait| wait.join().expect("no panic")).collect()
}

// TestConductorSpec.scala:53-55
#[test]
fn a_test_conductor_must_enter_a_barrier() {
  let mut nodes = start();
  assert!(enter_together(&mut nodes, ["name", "name"]).iter().all(Result::is_ok));
  nodes.finish();
}

// Conductor.scala:510-512 and Player.scala:135-138
#[test]
fn a_player_asks_for_the_address_of_a_node() {
  let mut nodes = start();
  let asked = nodes.conductors[0].get_address_for(RoleName::new("b")).expect("the client runs");
  assert_eq!(nodes.settle(asked).expect("`b` has registered"), AddressFromUriString::apply("pekko://b@b:1"));
  let asked = nodes.conductors[0].get_nodes().expect("the controller runs");
  let expected = ["a", "b"].map(RoleName::new).into();
  assert_eq!(nodes.settle(asked).expect("the controller answers"), expected);
  nodes.finish();
}

// Conductor.scala:115-184: the node confirms each command once it has done it.
#[test]
fn a_node_confirms_what_it_throttles() {
  let mut nodes = start();
  let (a, b) = (RoleName::new("a"), RoleName::new("b"));
  for direction in [Direction::Send, Direction::Receive, Direction::Both] {
    let done = nodes.conductors[0].blackhole(a.clone(), b.clone(), direction).expect("the injector is on");
    nodes.settle(done).expect("`a` confirms the blackhole");
    let done = nodes.conductors[0].throttle(b.clone(), a.clone(), direction, 0.01).expect("the injector is on");
    nodes.settle(done).expect("`b` confirms the throttle");
    let done = nodes.conductors[0].pass_through(a.clone(), b.clone(), direction).expect("the injector is on");
    nodes.settle(done).expect("`a` confirms the end of it");
  }
  let refused = nodes.conductors[1].blackhole(a, b, Direction::Both).err().expect("`b` has no controller");
  assert_eq!(refused.to_string(), "TestConductorServer was not started");
  nodes.finish();
}

// Player.scala:284-286: a node ignores the command, so nobody confirms it.
#[test]
fn a_node_ignores_a_disconnect() {
  let mut nodes = start();
  let pending = nodes.conductors[0].disconnect(RoleName::new("b"), RoleName::new("a")).expect("the controller runs");
  nodes.turn();
  assert!(!pending.is_completed());
  nodes.finish();
}

// Conductor.scala:229-239: a node that has ended before it confirms its end has ended.
#[test]
fn a_node_that_shuts_down_leaves_the_test() {
  let mut nodes = start();
  let ended = nodes.conductors[0].shutdown(RoleName::new("b"), false).expect("the controller runs");
  nodes.settle(ended).expect("`b` ends");
  let asked = nodes.conductors[0].get_nodes().expect("the controller runs");
  assert_eq!(nodes.settle(asked).expect("the controller answers"), [RoleName::new("a")].into());
  nodes.finish();
}

/// Lets `a` shut down `b`, and returns whether `b` has run the tasks of its coordinated shutdown.
fn cleans_up_when_shut_down(abort: bool) -> bool {
  let mut nodes = start();
  let has_cleaned_up = Arc::new(AtomicBool::new(false));
  let noted = Arc::clone(&has_cleaned_up);
  let coordinated = CoordinatedShutdown::get(&*nodes.specs[1].system_mut());
  coordinated
    .add_task("before-service-unbind", "clean-up", move || {
      noted.store(true, Ordering::Release);
      async { Ok(()) }
    })
    .expect("the phase is known");
  let ended = nodes.conductors[0].shutdown(RoleName::new("b"), abort).expect("the controller runs");
  nodes.settle(ended).expect("`b` ends");
  while !nodes.specs[1].system_mut().when_terminated().is_completed() {
    nodes.turn();
    thread::yield_now();
  }
  nodes.finish();
  has_cleaned_up.load(Ordering::Acquire)
}

// Player.scala:287-289: `terminate` runs the coordinated shutdown.
#[test]
fn a_node_that_shuts_down_cleans_up() {
  assert!(cleans_up_when_shut_down(false));
}

// Player.scala:290-292 and ActorSystem.scala:1156-1165: `abort` does not run the coordinated shutdown.
#[test]
fn a_node_that_aborts_does_not_clean_up() {
  assert!(!cleans_up_when_shut_down(true));
}
