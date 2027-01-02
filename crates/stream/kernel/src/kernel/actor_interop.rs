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

//! Operators that connect streams and actors: `Source.actorRef`, `Source.actorRefWithBackpressure`,
//! `Sink.actorRef`, `Sink.actorRefWithBackpressure` (#1898), `Flow.ask`, and `Flow.watch` (#255).

mod actor_interop_error;
mod actor_ref_backpressure_sink;
mod actor_ref_backpressure_source;
mod actor_ref_sink;
mod actor_ref_source;
#[cfg(feature = "blocking-api")]
mod ask_stage;
mod backpressure_sink_core;
mod backpressure_sink_messages;
mod backpressure_source_core;
mod completion_matcher;
mod completion_strategy;
mod failure_matcher;
mod numeric_ack;
mod plain_sink_core;
mod plain_sink_signal;
mod source_core;
mod source_element;
mod stage_message;
mod stage_target;
mod watch_stage;

pub use actor_interop_error::ActorInteropError;
pub use actor_ref_backpressure_sink::ActorRefBackpressureSink;
pub use actor_ref_backpressure_source::ActorRefBackpressureSource;
pub use actor_ref_sink::ActorRefSink;
pub use actor_ref_source::ActorRefSource;
#[cfg(feature = "blocking-api")]
pub use ask_stage::AskStage;
use backpressure_sink_core::BackpressureSinkCore;
use backpressure_sink_messages::BackpressureSinkMessages;
use backpressure_source_core::BackpressureSourceCore;
pub use completion_matcher::CompletionMatcher;
pub use completion_strategy::CompletionStrategy;
pub use failure_matcher::FailureMatcher;
use plain_sink_core::{PlainSinkCore, SinkDelivery};
use plain_sink_signal::PlainSinkSignal;
use source_core::SourceCore;
use source_element::SourceElement;
pub use stage_message::StageMessage;
pub use stage_target::StageTarget;
pub use watch_stage::WatchStage;
