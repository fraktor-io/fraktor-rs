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

//! The blocking waits of an actor system: the contexts that may drive it
//! while they wait, the limit of one wait, the waker a wait polls with, and
//! the error a wait for the end of the system returns.

mod deadline;
mod drivers;
mod signal_waker;
mod termination_wait_error;
mod waits;

pub(crate) use deadline::WaitDeadline;
pub(crate) use drivers::WaitDrivers;
pub(crate) use signal_waker::SignalWaker;
pub use termination_wait_error::TerminationWaitError;
