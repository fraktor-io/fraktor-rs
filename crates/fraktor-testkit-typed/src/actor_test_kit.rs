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

//! The test kit that runs typed actors in a real system.

use crate::{system_driver::SystemDriver, test_kit_settings::TestKitSettings};
use fraktor_actor_typed::actor_system::ActorSystem;

mod actor_test_kit_impl;
mod event_stream_bridge;
mod test_kit_command;

pub(crate) use event_stream_bridge::EventStreamBridge;
pub use test_kit_command::TestKitCommand;

/// A test kit that runs typed actors in an actor system of its own.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.ActorTestKit`. The
/// system's guardian is the test kit's guardian, which spawns and stops the
/// actors under test as the test asks. The test kit waits for the guardian
/// by delivering the system's messages on the test thread.
pub struct ActorTestKit {
  system: ActorSystem<TestKitCommand>,
  driver: SystemDriver,
  settings: TestKitSettings,
}
