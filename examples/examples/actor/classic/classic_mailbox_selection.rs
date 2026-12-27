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

//! Select a classic child's mailbox in code with `Props::with_mailbox`.
//!
//! Teaches:
//! - Registering a named bounded mailbox with `DispatchSettings::define_mailbox` and passing it to
//!   the system through `ActorSystemSetup`
//! - Selecting that mailbox for a child with `Props::with_mailbox`, while a child without a mailbox
//!   name keeps the default unbounded mailbox
//! - A bounded mailbox with a zero push timeout keeps only as many messages as its capacity; the
//!   rest go to dead letters
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala:414-417`
//!   (`#defining-mailbox-in-code`)
//! - `actor/src/main/scala/org/apache/pekko/actor/Props.scala:168-170` (`Props.mailbox` default)
//!
//! Upstream names a priority mailbox; this example names a bounded mailbox of capacity one so the
//! selection is visible in the numbers each child receives.
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_mailbox_selection`

use std::{
  io,
  sync::{mpsc, Arc},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_examples::{
  classic_mailbox_selection::{mailbox_selection_setup, MailboxParent, SEND_NUMBERS},
  run_example,
};

fn main() -> io::Result<()> {
  let (default_delivery, default_received) = mpsc::channel();
  let (configured_delivery, configured_received) = mpsc::channel();
  let setup = mailbox_selection_setup()
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off).with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-mailbox-selection", Arc::new(ChannelBoundary::new()), setup);
  let parent = system
    .actor_of_named(
      Props::new(move || MailboxParent::new(default_delivery.clone(), configured_delivery.clone())),
      "parent",
    )
    .map_err(|err| io::Error::other(format!("parent creation failed: {err:?}")))?;
  system.run_until_idle();

  // The parent sends all three numbers before either child runs its mailbox.
  parent.tell(SEND_NUMBERS, parent.no_sender());
  system.run_until_idle();
  let _termination = system.terminate();
  system.run_until_idle();

  run_example(|out| {
    writeln!(out, "default-mailbox-child received {:?}", default_received.try_iter().collect::<Vec<_>>())?;
    writeln!(out, "from-config-mailbox-child received {:?}", configured_received.try_iter().collect::<Vec<_>>())
  })
}
