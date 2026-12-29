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

//! Why the barrier coordinator fails (`Conductor.scala:561-583`).

mod barrier_empty_error;
mod barrier_timeout_error;
mod client_lost_error;
mod duplicate_node_error;
mod failed_barrier_error;
mod wrong_barrier_error;

pub use barrier_empty_error::BarrierEmptyError;
pub use barrier_timeout_error::BarrierTimeoutError;
pub use client_lost_error::ClientLostError;
pub use duplicate_node_error::DuplicateNodeError;
pub use failed_barrier_error::FailedBarrierError;
pub use wrong_barrier_error::WrongBarrierError;
