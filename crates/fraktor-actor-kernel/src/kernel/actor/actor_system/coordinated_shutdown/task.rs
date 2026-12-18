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

//! The tasks a coordinated shutdown runs phase by phase: each registered task,
//! the registry that holds them by phase, and the watcher that actor
//! termination tasks wait on.

mod registry;
mod shutdown_task;
mod termination_watcher;

pub(crate) use registry::TaskRegistry;
pub(crate) use shutdown_task::{TaskFactory, TaskFuture};
pub(crate) use termination_watcher::TerminationWatcher;
