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
//! `org.apache.pekko.pattern.RetrySupport` for Rust futures. Each ask reserves
//! its deadline on the asked system's scheduler (`AskSupport.scala:725-728`),
//! so the non-blocking ask API is available in all builds (#2475), while
//! synchronous blocking waits remain under `blocking-api`.

mod after;
mod ask_error;
mod ask_future;
mod ask_message_part;
mod ask_protocol;
mod ask_start;
pub mod backoff;
pub mod circuit_breaker;
pub mod detached;
mod error_message;
mod explicit_ask;
mod graceful_stop;
mod graceful_stop_future;
mod non_positive_ask_timeout_error;
mod pipe;
mod pipeable_future;
pub mod promise_ref;
mod retry;
mod shared_outcome;
mod status_ask_error;
mod status_ask_future;
mod status_reply;
mod status_reply_ack;
pub(crate) mod temporary_reply;
mod timeout;
mod unsupported_recipient_error;

pub use after::after;
pub use ask_error::AskError;
pub use ask_future::AskFuture;
pub(crate) use ask_message_part::AskMessagePart;
pub(crate) use ask_protocol::{AskDeadline, AskFailure, AskHandle};
pub use ask_start::AskStart;
pub use error_message::ErrorMessage;
pub(crate) use explicit_ask::UNBUILT_QUESTION_TYPE;
pub use graceful_stop::{graceful_stop, graceful_stop_with};
pub use graceful_stop_future::GracefulStopFuture;
pub use non_positive_ask_timeout_error::NonPositiveAskTimeoutError;
pub use pipe::{pipe, pipe_to, pipe_to_selection};
pub use pipeable_future::PipeableFuture;
pub use retry::{calculate_delay, retry, retry_with, seed_calculate_delay};
pub use status_ask_error::StatusAskError;
pub use status_ask_future::StatusAskFuture;
pub use status_reply::StatusReply;
pub use status_reply_ack::StatusReplyAck;
pub use timeout::timeout;
pub use unsupported_recipient_error::UnsupportedRecipientError;
