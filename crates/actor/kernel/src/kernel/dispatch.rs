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

//! Dispatcher definitions and the registry that verifies against them, and
//! mailboxes and what runs them.
//!
//! Every actor of a system has a mailbox, which the dispatcher its caller
//! drives by hand runs.

pub(crate) mod balancing_dispatcher;
pub(crate) mod calling_thread;
mod cause_message;
mod cause_origin;
mod dispatch_failure_reporting;
mod dispatcher_config;
mod dispatcher_kind;
mod dispatcher_prerequisites;
mod dispatchers;
mod failure;
mod initialization_wrapper;
pub(crate) mod mailbox;
mod message_dispatcher;
mod message_dispatcher_interceptor;
pub mod message_queue;
pub(crate) mod pool;
mod restart_cause;
mod run_limits;
mod system_message;
pub mod thread_pool_builder;
mod throughput;
mod throughput_deadline;

pub(crate) use cause_message::CauseMessage;
pub(crate) use cause_origin::CauseOrigin;
pub use dispatch_failure_reporting::DispatchFailureReporting;
pub use dispatcher_config::DispatcherConfig;
pub use dispatcher_kind::DispatcherKind;
pub use dispatcher_prerequisites::DispatcherPrerequisites;
pub use dispatchers::{
  Dispatchers, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, DEFAULT_SHUTDOWN_TIMEOUT,
  INTERNAL_DISPATCHER_ID,
};
pub use failure::Failure;
pub(crate) use initialization_wrapper::InitializationWrapper;
pub use message_dispatcher::MessageDispatcher;
pub use message_dispatcher_interceptor::MessageDispatcherInterceptor;
pub use restart_cause::RestartCause;
pub use run_limits::RunLimits;
pub use system_message::SystemMessage;
pub use throughput::Throughput;
pub use throughput_deadline::ThroughputDeadline;
