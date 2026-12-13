// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal actor context SPI and erased views for typed actors.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.ActorContextImpl`.

mod erased_actor_context;
mod erased_context_view;
mod erased_timer_scheduler_view;
mod hand_over_mark;
mod pipe_poller;
mod poll_in_progress;
mod typed_schedule_once_payload;

pub use erased_actor_context::ErasedActorContext;
pub(crate) use erased_context_view::ErasedContextView;
#[doc(hidden)]
pub use erased_context_view::RewrapBehaviorFn;
pub(crate) use erased_timer_scheduler_view::ErasedTimerSchedulerView;
pub(crate) use hand_over_mark::HandOverMark;
pub(crate) use pipe_poller::PipePoller;
pub(crate) use poll_in_progress::PollInProgress;
pub(crate) use typed_schedule_once_payload::TypedScheduleOncePayload;
