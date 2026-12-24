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

//! A system whose configured logger starts the unsubscriber, with
//! `pekko.actor.debug.event-stream` on, finishes its start: the watch of the
//! default dead-letter listener and its `watching` record are not left for
//! the next driver.
//!
//! The file is a submodule of `actor_system_value_test` so it can read the
//! executor through the private `executor` field.

use alloc::vec;

use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::InitializeLogger;
use crate::kernel::actor::logging::LoggerInitialized;
use crate::kernel::actor::logging::LoggerSpec;
use crate::kernel::actor::logging::LoggersSetup;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::executor::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

struct StartingLogger {
  starts_the_unsubscriber: bool,
}

impl Actor for StartingLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      if self.starts_the_unsubscriber {
        context.system().event_stream().expect("the system starts its loggers").start_unsubscriber();
      }
      context.tell(&context.sender(), LoggerInitialized);
    }
    Ok(())
  }
}

fn leaves_an_unsubscriber_record_waiting(starts_the_unsubscriber: bool) -> bool {
  let logger = LoggerSpec::new("starting", Props::new(move || StartingLogger { starts_the_unsubscriber }));
  let setup = ActorSystemSetup::empty()
    .with_setup(DebugSettings::defaults().with_event_stream(true))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![logger]));
  let system = ActorSystem::with_setup("LoggerStart", Arc::new(ChannelBoundary::new()), setup);
  Executor::lend(&system.executor, |executor| executor.take_unsubscriber_debug()).is_some()
}

#[test]
fn a_logger_that_starts_the_unsubscriber_leaves_nothing_for_the_next_driver() {
  assert!(!leaves_an_unsubscriber_record_waiting(true));
}

/// Control: a logger that does not start the unsubscriber leaves the start
/// to the system, which watches the listener with no notice.
#[test]
fn a_logger_that_does_not_start_the_unsubscriber_leaves_nothing_for_the_next_driver() {
  assert!(!leaves_an_unsubscriber_record_waiting(false));
}
