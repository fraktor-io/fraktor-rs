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

//! Ask, future delivery and retry patterns for actors.
//!
//! Mirrors `org.apache.pekko.pattern.AskSupport`, `StatusReply`,
//! `org.apache.pekko.pattern.PipeToSupport` and
//! `org.apache.pekko.pattern.RetrySupport` for Rust futures. The ask family
//! waits on the execution host and keeps its deadlines on the linked deadline
//! timer, so it is built with `blocking-api` only (#931 S10, A2).

mod after;
#[cfg(feature = "blocking-api")]
mod ask_error;
#[cfg(feature = "blocking-api")]
mod ask_future;
#[cfg(feature = "blocking-api")]
mod ask_message_part;
#[cfg(feature = "blocking-api")]
mod ask_protocol;
mod ask_start;
mod backoff_core;
mod backoff_on_failure_options;
mod backoff_on_restart_supervisor;
mod backoff_on_stop_options;
mod backoff_on_stop_supervisor;
mod backoff_options;
mod backoff_opts;
mod backoff_reset_policy;
mod backoff_reset_restart_count;
mod backoff_restart_bridge;
mod backoff_start_child;
mod backoff_supervisor;
pub mod circuit_breaker;
mod current_child;
mod error_message;
#[cfg(feature = "blocking-api")]
mod explicit_ask;
mod get_current_child;
mod get_restart_count;
#[cfg(feature = "blocking-api")]
mod graceful_stop;
#[cfg(feature = "blocking-api")]
mod graceful_stop_future;
mod handling_while_stopped;
#[cfg(feature = "blocking-api")]
mod non_positive_ask_timeout_error;
mod pipe;
mod reply_outcome;
mod reply_sink;
mod reset;
mod restart_count;
mod retry;
#[cfg(feature = "blocking-api")]
mod status_ask_error;
#[cfg(feature = "blocking-api")]
mod status_ask_future;
#[cfg(feature = "blocking-api")]
mod status_reply;
mod status_reply_ack;
#[cfg(feature = "blocking-api")]
mod stop_on_unwind;
mod temporary_reply;
mod timeout;

pub use after::after;
#[cfg(feature = "blocking-api")]
pub use ask_error::AskError;
#[cfg(feature = "blocking-api")]
pub use ask_future::AskFuture;
#[cfg(feature = "blocking-api")]
pub(crate) use ask_message_part::AskMessagePart;
#[cfg(feature = "blocking-api")]
pub(crate) use ask_protocol::{AskDeadline, AskFailure, AskHandle, AskTimer};
pub use ask_start::AskStart;
pub(crate) use backoff_core::BackoffCore;
pub use backoff_on_failure_options::BackoffOnFailureOptions;
pub(crate) use backoff_on_restart_supervisor::BackoffOnRestartSupervisor;
pub use backoff_on_stop_options::BackoffOnStopOptions;
pub(crate) use backoff_on_stop_supervisor::{BackoffOnStopSupervisor, FinalStopPredicate};
pub use backoff_options::BackoffOptions;
pub use backoff_opts::BackoffOpts;
pub(crate) use backoff_reset_policy::BackoffResetPolicy;
pub(crate) use backoff_reset_restart_count::ResetRestartCount;
pub(crate) use backoff_restart_bridge::BackoffRestartBridge;
pub(crate) use backoff_start_child::StartChild;
pub use backoff_supervisor::BackoffSupervisor;
pub use current_child::CurrentChild;
pub use error_message::ErrorMessage;
pub use get_current_child::GetCurrentChild;
pub use get_restart_count::GetRestartCount;
#[cfg(feature = "blocking-api")]
pub use graceful_stop::{graceful_stop, graceful_stop_with};
#[cfg(feature = "blocking-api")]
pub use graceful_stop_future::GracefulStopFuture;
pub(crate) use handling_while_stopped::HandlingWhileStopped;
#[cfg(feature = "blocking-api")]
pub use non_positive_ask_timeout_error::NonPositiveAskTimeoutError;
pub use pipe::{pipe_to, pipe_to_selection};
pub(crate) use reply_outcome::ReplyOutcome;
pub(crate) use reply_sink::ReplySink;
pub use reset::Reset;
pub use restart_count::RestartCount;
pub use retry::{calculate_delay, retry, retry_with, seed_calculate_delay};
#[cfg(feature = "blocking-api")]
pub use status_ask_error::StatusAskError;
#[cfg(feature = "blocking-api")]
pub use status_ask_future::StatusAskFuture;
#[cfg(feature = "blocking-api")]
pub use status_reply::StatusReply;
pub use status_reply_ack::StatusReplyAck;
#[cfg(feature = "blocking-api")]
pub(crate) use stop_on_unwind::StopOnUnwind;
pub(crate) use temporary_reply::{ReplyWatchers, TemporaryReply};
pub use timeout::timeout;
