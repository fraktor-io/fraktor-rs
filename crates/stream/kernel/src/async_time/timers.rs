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

//! The timeout and delay operators of `Timers.scala`: initial, completion, idle and
//! backpressure timeouts, the initial delay, the keep-alive injection, and the error they fail
//! the stream with (`StreamTimeoutException`). The time windows `TakeWithin` and `DropWithin` of
//! `Ops.scala` are here too.

mod backpressure_timeout_stage;
mod coarsest_duration;
mod completion_timeout_stage;
mod drop_within_stage;
mod idle_timeout_bidi_stage;
mod idle_timeout_stage;
mod initial_delay_stage;
mod initial_timeout_stage;
mod keep_alive_stage;
mod stream_timeout_error;
mod stream_timeout_kind;
mod take_within_stage;

pub use backpressure_timeout_stage::BackpressureTimeoutStage;
use coarsest_duration::coarsest_duration;
pub use completion_timeout_stage::CompletionTimeoutStage;
pub(crate) use drop_within_stage::DropWithinStage;
pub(crate) use idle_timeout_bidi_stage::IdleTimeoutBidiStage;
pub use idle_timeout_stage::IdleTimeoutStage;
pub use initial_delay_stage::InitialDelayStage;
pub use initial_timeout_stage::InitialTimeoutStage;
pub use keep_alive_stage::KeepAliveStage;
pub use stream_timeout_error::StreamTimeoutError;
pub use stream_timeout_kind::StreamTimeoutKind;
pub(crate) use take_within_stage::TakeWithinStage;
