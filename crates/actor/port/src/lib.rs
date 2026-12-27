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
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod async_wake_signal;
mod clock;
mod completion_signal;
mod condition_ticket;
mod dead_letter_trampoline;
mod dispatcher_executor;
mod dispatcher_executor_factory;
pub mod dns;
mod execution_failure;
mod execution_host;
pub mod executor;
pub mod id;
mod process_exit;
mod queue_condition;
mod queue_condition_factory;
mod rejected_execution;
mod runnable;
mod runnable_v_table;
pub mod scheduler;
pub mod shutdown_hook;
pub mod supervision;
pub mod sync;
mod task_spawner;
pub mod thread;
pub mod timed_wait;
mod transport;
mod wake_signal;
mod wake_signal_factory;

pub use async_wake_signal::AsyncWakeSignal;
pub use clock::Clock;
pub use completion_signal::CompletionSignal;
pub use condition_ticket::ConditionTicket;
pub use dead_letter_trampoline::{DeadLetterJob, DeadLetterTrampoline};
pub use dispatcher_executor::DispatcherExecutor;
pub use dispatcher_executor_factory::DispatcherExecutorFactory;
pub use execution_failure::ExecutionFailure;
pub use execution_host::{execution_context_id, execution_host, ExecutionHost, PanicPayload};
pub use process_exit::ProcessExit;
pub use queue_condition::QueueCondition;
pub use queue_condition_factory::QueueConditionFactory;
pub use rejected_execution::RejectedExecution;
pub use runnable::Runnable;
pub use runnable_v_table::RunnableVTable;
pub use task_spawner::TaskSpawner;
pub use transport::Transport;
pub use wake_signal::WakeSignal;
pub use wake_signal_factory::WakeSignalFactory;
