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

mod caller_executor;
mod caller_interceptor;
mod context_queues;
mod counted_task;
mod handed;
mod lock;
mod manual_executor;
mod manual_queue;
mod manual_task;
mod per_thread_queue;
mod queue_visit;
mod queued;
mod runner;
mod turn;
mod work_share;

pub(crate) use caller_executor::CallerExecutor;
pub(crate) use caller_interceptor::CallerInterceptor;
pub(crate) use context_queues::ContextQueues;
pub(crate) use counted_task::CountedTask;
pub(crate) use handed::Handed;
pub(crate) use lock::CallingThreadLock;
pub(crate) use manual_executor::{ManualExecutor, ReadyTask};
pub(crate) use manual_task::ManualTask;
pub(crate) use per_thread_queue::{CallingThreadQueue, ContextKeyFn};
pub(crate) use queue_visit::QueueVisit;
pub(crate) use queued::Queued;
pub(crate) use runner::CallingThreadRunner;
pub(crate) use turn::{Turn, TurnOf};
pub(crate) use work_share::WorkShare;
