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

//! The test kit that runs beside an actor system.

mod actor;
mod actor_queue;
mod auto_pilot;
mod auto_pilot_control;
pub mod expected_messages;
mod receive_while;
mod received_message;
mod set_auto_pilot;
mod set_ignore;
mod test_kit_base;
mod test_kit_impl;
mod test_latch;
mod test_probe;
mod un_watch;
mod watch;

pub(crate) use actor::TestActor;
pub(crate) use actor_queue::TestActorQueue;
pub use auto_pilot::AutoPilot;
pub use auto_pilot_control::AutoPilotControl;
pub use receive_while::ReceiveWhile;
pub use received_message::ReceivedMessage;
pub(crate) use test_kit_base::TestKitBase;
pub use test_latch::TestLatch;
pub use test_probe::TestProbe;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

#[cfg(test)]
#[path = "test_kit_test.rs"]
mod tests;

/// Owns an actor system and the test actor whose messages a test inspects.
///
/// Mirrors `org.apache.pekko.testkit.TestKit`: it owns the system and the test
/// actor, and offers the `expectMsg...` family, which waits for the next
/// message of the test actor and compares it with the expected value. Pekko
/// runs the test actor on a dispatcher and blocks on a concurrent queue; the
/// port drives the system on the test thread and reads a queue guarded by a
/// mutex. That difference is invisible to a test: `expect_msg` still waits for
/// the dilated single-expect-default timeout and still fails on a timeout or on
/// a mismatch.
pub struct TestKit {
  system: ActorSystem,
  base: TestKitBase,
}
