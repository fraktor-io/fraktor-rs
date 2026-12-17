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

//! The ports through which the actor kernel talks to its environment.
//!
//! Each port is a trait, with the small types its contract names. The kernel
//! calls them and never names an implementation; the adaptors implement them
//! and never name the kernel. This crate depends on neither, so the compiler
//! keeps both directions.

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod async_wake_signal;
mod boundary;
mod completion_signal;
mod condition_ticket;
mod dead_letter;
mod deadline;
mod dispatch;
mod dispatcher_executor;
mod dispatcher_executor_factory;
pub mod dns;
mod executor_kind;
mod executor_settings;
mod host;
pub mod id;
mod process_exit;
mod queue_condition;
mod queue_condition_factory;
mod rejected_execution;
pub mod scheduler;
pub mod shutdown_hook;
pub mod supervision;
pub mod sync;
mod task_spawner;
mod thread_factory;
mod time;
mod wake_signal_factory;

pub use async_wake_signal::AsyncWakeSignal;
pub use boundary::Transport;
pub use completion_signal::CompletionSignal;
pub use condition_ticket::ConditionTicket;
pub use dead_letter::{DeadLetterJob, DeadLetterTrampoline};
pub use deadline::{deadline_timer, DeadlineDecision, DeadlineJob, DeadlineTimer};
pub use dispatch::WakeSignal;
pub use dispatcher_executor::DispatcherExecutor;
pub use dispatcher_executor_factory::DispatcherExecutorFactory;
pub use executor_kind::ExecutorKind;
pub use executor_settings::ExecutorSettings;
pub use host::{execution_context_id, execution_host, ExecutionHost, PanicPayload};
pub use process_exit::ProcessExit;
pub use queue_condition::QueueCondition;
pub use queue_condition_factory::QueueConditionFactory;
pub use rejected_execution::RejectedExecution;
pub use task_spawner::TaskSpawner;
pub use thread_factory::ThreadFactory;
pub use time::Clock;
pub use wake_signal_factory::WakeSignalFactory;
