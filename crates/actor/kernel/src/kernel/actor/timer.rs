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

//! Actor-local timers: the [`TimerScheduler`] contract, its implementation,
//! and the envelopes that carry timer messages to the owning actor.
//!
//! Mirrors `org.apache.pekko.actor.TimerScheduler` and
//! `org.apache.pekko.actor.TimerSchedulerImpl`.

mod entry;
mod influence_receive_timeout_timer_msg;
mod intercept_outcome;
mod mode;
mod msg_header;
mod not_influence_receive_timeout_timer_msg;
mod owner_id;
mod scheduler_impl;
mod timer_scheduler;

pub(crate) use entry::TimerEntry;
pub(crate) use influence_receive_timeout_timer_msg::InfluenceReceiveTimeoutTimerMsg;
pub(crate) use intercept_outcome::TimerInterceptOutcome;
pub(crate) use mode::TimerMode;
pub(crate) use msg_header::TimerMsgHeader;
pub(crate) use not_influence_receive_timeout_timer_msg::NotInfluenceReceiveTimeoutTimerMsg;
pub(crate) use owner_id::TimerOwnerId;
pub(crate) use scheduler_impl::TimerSchedulerImpl;
pub use timer_scheduler::TimerScheduler;
