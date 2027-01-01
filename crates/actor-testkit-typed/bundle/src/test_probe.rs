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

//! A probe that a typed test sends messages to and checks.

use crate::{
  system_driver::SystemDriver,
  test_kit_settings::TestKitSettings,
  test_probe::{probe_command::ProbeCommand, probe_message::ProbeMessage},
};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Terminated};
use std::{
  collections::VecDeque,
  sync::{atomic::AtomicBool, Arc, Mutex},
  time::Instant,
};

mod probe_command;
mod probe_message;
mod probe_ref;
mod test_probe_impl;

#[cfg(test)]
#[path = "test_probe_test.rs"]
mod tests;

/// An actor a typed test sends messages to and checks what it received.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.TestProbe` as
/// `TestProbeImpl` implements it: an actor below `/system` named
/// `<name>-<n>` queues the messages it receives and the `Terminated` of the
/// actors it watches, and the test takes them from the queues. A wait
/// delivers the system's messages on the test thread until what it waits
/// for arrives or its time is up.
pub struct TestProbe<M: 'static> {
  actor: ActorRef<ProbeCommand<M>>,
  reference: ActorRef<M>,
  /// A message of another type waits here, too, and the check that takes it fails.
  /// The probe or its actor may be the last owner. Either drops the messages
  /// that nobody has received one by one, as each drop may panic.
  queue: Arc<Mutex<DropOneByOne<VecDeque<ProbeMessage<M>>>>>,
  terminations: Arc<Mutex<VecDeque<Terminated>>>,
  driver: SystemDriver,
  settings: TestKitSettings,
  /// The deadline of the innermost enclosing `within` block, as the
  /// original's `end`.
  within_end: Mutex<Option<Instant>>,
  /// Whether the last check was an `expect_no_message` that saw nothing, as
  /// the original's `lastWasNoMessage`.
  last_was_no_message: AtomicBool,
}
