// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor context the behavior test kit runs a behavior in, and the stubs
//! it hands the behavior instead of a running actor system.
//!
//! Mirrors `org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala`.

mod active_timer;
mod active_timers;
mod cancellable;
mod child;
mod logger;
mod pipe;
mod pipe_dispatcher;
mod pipe_handle;
mod stubbed_actor_context;
mod timer_map;
mod timer_scheduler;
mod unhandled_messages;

pub(crate) use active_timer::ActiveTimer;
pub(crate) use active_timers::ActiveTimers;
pub(crate) use cancellable::StubbedCancellable;
pub(crate) use child::StubbedChild;
pub(crate) use logger::StubbedLogger;
pub(crate) use pipe::StubbedPipe;
pub(crate) use pipe_dispatcher::StubbedPipeDispatcher;
pub(crate) use pipe_handle::StubbedPipeHandle;
pub use stubbed_actor_context::StubbedActorContext;
pub(crate) use timer_map::TimerMap;
pub(crate) use timer_scheduler::StubbedTimerScheduler;
pub(crate) use unhandled_messages::UnhandledMessages;
