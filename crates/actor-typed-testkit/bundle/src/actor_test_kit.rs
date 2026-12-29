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
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, actor_system::ActorSystem};

mod actor_test_kit_impl;
mod test_kit_command;

pub use test_kit_command::TestKitCommand;

/// A test kit that runs typed actors in an actor system of its own or wraps
/// an existing typed [`ActorSystem`].
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.ActorTestKit`
/// (`ActorTestKit.scala:71-80,236-267,305-319`). When created directly, the
/// system's user guardian is the test kit's guardian; when wrapping an
/// existing [`ActorSystem<T>`], a dedicated `TestKitCommand` system actor
/// (`test`, `test-2`, ...) serves as the test kit's guardian.
pub struct ActorTestKit<T: Send + 'static = TestKitCommand> {
  system: ActorSystem<T>,
  test_kit_guardian: ActorRef<TestKitCommand>,
  driver: SystemDriver,
  settings: TestKitSettings,
}
