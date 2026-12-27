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

//! Send each plugin a shutdown marker, and close its admission once the marker finds its mailbox empty.

mod accepted_call_guard;
mod call_drain_tracker;
mod drain_accepted_calls;
mod drain_accepted_calls_done;
mod drain_coordinator;
mod plugin_registry;
mod plugin_start;

pub(crate) use accepted_call_guard::AcceptedCallGuard;
pub(crate) use call_drain_tracker::CallDrainTracker;
use drain_accepted_calls::DrainAcceptedCalls;
use drain_accepted_calls_done::DrainAcceptedCallsDone;
use drain_coordinator::DrainCoordinator;
pub(super) use plugin_registry::PluginRegistry;
pub(crate) use plugin_start::PluginStart;

/// The mailbox of the termination hook. The default mailbox can be bounded, and would then lose
/// the message that ends the wait of the system.
const UNBOUNDED_MAILBOX: &str = "pekko.actor.mailbox.unbounded-queue-based";
