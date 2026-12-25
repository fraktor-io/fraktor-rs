// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The timers of the remote kernel on the scheduler of an actor system (`TimerGraphStageLogic`,
//! `GraphStage.scala:1952-2104`).

mod remote_timer_signal;
mod scheduler_remote_timer;

pub use remote_timer_signal::RemoteTimerSignal;
pub use scheduler_remote_timer::SchedulerRemoteTimer;
