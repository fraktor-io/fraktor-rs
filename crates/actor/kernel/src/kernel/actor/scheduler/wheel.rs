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

//! Parts of the timer wheel of [`LightArrayRevolverScheduler`](super::LightArrayRevolverScheduler).

mod hand_drive;
mod scheduler_clock;
mod taken_tasks;
mod tick_context;
mod tick_driver;
mod wheel_due;

pub(crate) use scheduler_clock::SchedulerClock;
pub(crate) use taken_tasks::TakenTasks;
pub(crate) use tick_context::TickContext;
pub(crate) use tick_driver::TickDriver;
pub(crate) use wheel_due::WheelDue;
