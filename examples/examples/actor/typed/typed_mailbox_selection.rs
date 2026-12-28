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

//! Select a child's mailbox by capacity or by a registered name.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/MailboxDocSpec.scala:32-49`
//! (`#select-mailbox`) and `:57-64` (`#interoperability-with-dispatcher`). This example uses two
//! bounded mailboxes with different capacities so their selection is visible in the messages each
//! child receives. Each child also selects the default dispatcher, and keeps its mailbox.
//!
//! Run with `cargo run -p fraktor-examples --example typed_mailbox_selection`.

use std::{
  io,
  sync::{mpsc, Arc},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_examples::{
  run_example,
  typed_props::{mailbox_selection_parent, mailbox_selection_setup},
};

fn main() -> io::Result<()> {
  let (bounded_delivery, bounded_received) = mpsc::channel();
  let (configured_delivery, configured_received) = mpsc::channel();
  let setup = mailbox_selection_setup()
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off).with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup(
    mailbox_selection_parent(bounded_delivery, configured_delivery),
    "mailbox-selection",
    Arc::new(ChannelBoundary::new()),
    setup,
  );
  system.run_until_idle();

  // The parent sends all three messages before either child runs its mailbox.
  system.tell(());
  system.run_until_idle();
  let _termination = system.terminate();
  system.run_until_idle();

  run_example(|out| {
    writeln!(out, "bounded-mailbox-child received {:?}", bounded_received.try_iter().collect::<Vec<_>>())?;
    writeln!(out, "from-config-mailbox-child received {:?}", configured_received.try_iter().collect::<Vec<_>>())
  })
}
