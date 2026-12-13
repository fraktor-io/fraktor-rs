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

mod acquire_cell;
mod blocking_bounded_queue;
mod bounded_control_aware_queue;
mod bounded_priority_queue;
mod bounded_queue;
mod calling_thread_lock;
mod calling_thread_runner;
mod cause_origin;
mod cell_slot;
mod classified_envelope;
mod close_drain;
mod control_aware_queue;
mod control_message;
mod dispatch_failure_reporting;
mod dispatcher_config;
mod dispatcher_executor_registration;
mod dispatcher_kind;
mod dispatcher_observer;
mod dispatcher_pool;
mod dispatcher_prerequisites;
mod dispatchers;
mod execution_context_executor;
mod initialization_wrapper;
mod lazy_dispatcher_executor;
mod logger_queue;
mod mailbox;
mod mailbox_cell;
mod mailbox_gate;
mod mailbox_run;
mod mailbox_status;
mod manual_executor;
mod manual_task;
mod message_dispatcher;
mod message_dispatcher_interceptor;
mod message_priority;
mod message_queue;
mod message_queue_factory;
mod next;
mod offer;
mod pool_attachment;
mod priority_queue;
mod push_wait_decision;
mod reservation_tracker;
mod run_limits;
mod run_outcome;
mod run_report;
mod sender_admissions;
mod system_batch;
mod system_message;
mod throughput;
mod throughput_deadline;
mod unbounded_queue;
mod unstarted_queue;

pub(crate) use acquire_cell::AcquireCell;
pub use blocking_bounded_queue::BlockingBoundedQueue;
pub use bounded_control_aware_queue::BoundedControlAwareQueue;
pub use bounded_priority_queue::BoundedPriorityQueue;
pub use bounded_queue::BoundedQueue;
pub(crate) use calling_thread_lock::CallingThreadLock;
pub(crate) use calling_thread_runner::CallingThreadRunner;
pub(crate) use cause_origin::CauseOrigin;
pub(crate) use cell_slot::CellSlot;
pub use classified_envelope::ClassifiedEnvelope;
pub(crate) use close_drain::CloseDrain;
pub use control_aware_queue::ControlAwareQueue;
pub use control_message::ControlMessage;
pub use dispatch_failure_reporting::DispatchFailureReporting;
pub use dispatcher_config::DispatcherConfig;
pub(crate) use dispatcher_executor_registration::DispatcherExecutorRegistration;
pub use dispatcher_kind::DispatcherKind;
pub(crate) use dispatcher_observer::DispatcherObserver;
pub(crate) use dispatcher_pool::{DispatcherPool, Ticket};
pub use dispatcher_prerequisites::DispatcherPrerequisites;
pub use dispatchers::{Dispatchers, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
pub(crate) use execution_context_executor::ExecutionContextExecutor;
pub(crate) use initialization_wrapper::InitializationWrapper;
pub(crate) use lazy_dispatcher_executor::LazyDispatcherExecutor;
pub use lazy_dispatcher_executor::DEFAULT_SHUTDOWN_TIMEOUT;
pub use logger_queue::LoggerQueue;
pub(crate) use mailbox::Mailbox;
pub(crate) use mailbox_cell::MailboxCell;
pub(crate) use mailbox_gate::MailboxGate;
pub(crate) use mailbox_run::MailboxRun;
pub(crate) use mailbox_status::MailboxStatus;
pub(crate) use manual_executor::{ManualExecutor, ReadyTask, UserTurn};
pub(crate) use manual_task::ManualTask;
pub use message_dispatcher::MessageDispatcher;
pub use message_dispatcher_interceptor::MessageDispatcherInterceptor;
pub use message_priority::MessagePriority;
pub use message_queue::MessageQueue;
pub use message_queue_factory::MessageQueueFactory;
pub(crate) use next::Next;
pub(crate) use offer::Offer;
pub(crate) use pool_attachment::PoolAttachment;
pub use priority_queue::PriorityQueue;
pub(crate) use push_wait_decision::PushWaitDecision;
pub(crate) use reservation_tracker::ReservationTracker;
pub use run_limits::RunLimits;
pub(crate) use run_outcome::RunOutcome;
pub(crate) use run_report::RunReport;
pub(crate) use sender_admissions::SenderAdmissions;
pub(crate) use system_batch::SystemBatch;
pub(crate) use system_message::{ActorInitializationException, Failure, RestartCause, SystemMessage};
pub use throughput::Throughput;
pub use throughput_deadline::ThroughputDeadline;
pub use unbounded_queue::UnboundedQueue;
pub(crate) use unstarted_queue::UnstartedQueue;
