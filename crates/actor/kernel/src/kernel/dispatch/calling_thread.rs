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

//! The dispatcher an actor's caller drives by hand: the manual executor, its
//! task queue, and the per-actor `ctdLock` with the run it guards.

mod lock;
mod manual_executor;
mod manual_task;
mod runner;

pub(crate) use lock::CallingThreadLock;
pub(crate) use manual_executor::{ManualExecutor, ReadyTask, TicketMaker, UserTurn};
pub(crate) use manual_task::ManualTask;
pub(crate) use runner::CallingThreadRunner;
