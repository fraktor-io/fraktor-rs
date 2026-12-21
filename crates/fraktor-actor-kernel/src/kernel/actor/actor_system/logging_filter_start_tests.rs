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

//! A system whose logging filter factory starts the unsubscriber, with
//! `pekko.actor.debug.event-stream` on, finishes its start: the watch of the
//! default dead-letter listener and its `watching` record are not left for
//! the next driver.
//!
//! The file is a submodule of `actor_system_value_test` so it can read the
//! executor through the private `executor` field.

use alloc::boxed::Box;

use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::filter::DefaultLoggingFilter;
use crate::kernel::actor::logging::filter::LoggingFilter;
use crate::kernel::actor::logging::filter::LoggingFilterSetup;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::event::EventStream;
fn debug_setup() -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true))
}

fn default_filter(stream: &EventStream) -> Arc<dyn LoggingFilter> {
  Arc::from(Box::new(DefaultLoggingFilter::new(stream)) as Box<dyn LoggingFilter>)
}

fn leaves_an_unsubscriber_record_waiting(setup: ActorSystemSetup) -> bool {
  let system = ActorSystem::with_setup("LoggingFilterStart", Arc::new(ChannelBoundary::new()), setup);
  Executor::lend(&system.executor, |executor| executor.take_unsubscriber_debug()).is_some()
}

#[test]
fn a_filter_factory_that_starts_the_unsubscriber_leaves_nothing_for_the_next_driver() {
  let setup = debug_setup().with_setup(LoggingFilterSetup::new(|stream| {
    stream.start_unsubscriber();
    default_filter(stream)
  }));

  assert!(!leaves_an_unsubscriber_record_waiting(setup));
}

/// Control: a factory that does not start the unsubscriber leaves the start
/// to the system, which watches the listener with no notice.
#[test]
fn a_filter_factory_that_does_not_start_the_unsubscriber_leaves_nothing_for_the_next_driver() {
  let setup = debug_setup().with_setup(LoggingFilterSetup::new(default_filter));

  assert!(!leaves_an_unsubscriber_record_waiting(setup));
}
