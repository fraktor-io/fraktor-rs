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

//! The pool of dispatcher executors, lazy thread-pool lifecycles, and mailbox
//! pool attachments.

mod dispatcher_executor_registration;
mod dispatcher_pool;
mod execution_context_executor;
mod executor_link;
mod hand_over_failure;
mod lazy_dispatcher_executor;
mod lazy_dispatcher_prerequisites;
mod pool_attachment;
mod refusal;
mod refused_task;
mod second_refusal;
mod slot_runner;

pub(crate) use dispatcher_executor_registration::DispatcherExecutorRegistration;
pub(crate) use dispatcher_pool::DispatcherPool;
pub(crate) use execution_context_executor::ExecutionContextExecutor;
pub(crate) use executor_link::ExecutorLink;
pub(crate) use hand_over_failure::HandOverFailure;
pub(crate) use lazy_dispatcher_executor::LazyDispatcherExecutor;
pub(crate) use lazy_dispatcher_prerequisites::LazyDispatcherPrerequisites;
pub(crate) use pool_attachment::PoolAttachment;
pub(crate) use refusal::Refusal;
pub(crate) use second_refusal::SecondRefusal;
pub(crate) use slot_runner::SlotRunner;
