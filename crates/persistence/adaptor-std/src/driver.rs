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

//! Synchronous executor-independent persistence future driver and blocking I/O bridge.

mod blocking_port_future;
mod driver_error;
mod driver_shutdown;
mod sync_driver;

pub use blocking_port_future::BlockingPortFuture;
pub use driver_error::DriverError;
pub use driver_shutdown::DriverShutdown;
pub use sync_driver::SyncDriver;

pub(crate) use blocking_port_future::IoExecutor;
pub(crate) use driver_shutdown::WakeLatch;
