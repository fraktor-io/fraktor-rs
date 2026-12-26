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

//! Blocking I/O bridge running file storage work on the dispatchers of the actor system.

mod blocking_port_future;
mod dispatcher_lookup;
mod serial_task_executor;

pub use blocking_port_future::BlockingPortFuture;

pub(crate) use dispatcher_lookup::dispatcher_of;
pub(crate) use serial_task_executor::SerialTaskExecutor;
