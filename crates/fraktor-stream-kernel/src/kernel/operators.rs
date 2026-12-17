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

//! Linear operators and sinks of stream stage 4 (`impl/fusing/Ops.scala`, `DoOnCancel.scala`,
//! `DoOnFirst.scala`, `Sink.scala`).

mod accumulate_stage;
mod batch_stage;
mod buffer_stage;
mod completion_callback;
mod do_on_cancel_stage;
mod do_on_first_stage;
mod expand_stage;
mod expander;
mod extrapolation_expander;
mod flatten_stage;
mod flow_stage;
mod foreach_sink;
mod head_option_sink;
mod head_sink;
mod iterator_expander;
mod log_stage;
mod log_with_marker_stage;
mod map_error_stage;
mod map_stage;
mod maybe_promise;
mod maybe_source;
mod never_sink;
mod on_complete_sink;
mod on_error_complete_stage;
mod overflow_strategy;
mod pull_upstream_out_handler;
mod recover_source;
mod recover_stage;
mod recover_with_stage;
mod shared_core;
mod shared_core_guard;
mod sink_completion;
mod sink_stage;
mod sink_value;
mod source_stage;
mod take_last_sink;
mod typed_flow_stage;
mod wire_tap_stage;

pub use accumulate_stage::AccumulateStage;
pub use batch_stage::BatchStage;
pub use buffer_stage::BufferStage;
pub use do_on_cancel_stage::DoOnCancelStage;
pub use do_on_first_stage::DoOnFirstStage;
pub use expand_stage::ExpandStage;
use expander::Expander;
use extrapolation_expander::ExtrapolationExpander;
pub use flatten_stage::FlattenStage;
pub use flow_stage::FlowStage;
pub use foreach_sink::ForeachSink;
pub use head_option_sink::HeadOptionSink;
pub use head_sink::HeadSink;
use iterator_expander::{ExpandIter, IteratorExpander};
pub use log_stage::LogStage;
pub use log_with_marker_stage::LogWithMarkerStage;
pub use map_error_stage::MapErrorStage;
pub use map_stage::MapStage;
pub use maybe_promise::MaybePromise;
pub use maybe_source::MaybeSource;
pub use never_sink::NeverSink;
pub use on_complete_sink::OnCompleteSink;
pub use on_error_complete_stage::OnErrorCompleteStage;
pub use overflow_strategy::OverflowStrategy;
pub(crate) use pull_upstream_out_handler::PullUpstreamOutHandler;
pub use recover_source::RecoverSource;
pub use recover_stage::RecoverStage;
pub use recover_with_stage::RecoverWithStage;
pub(crate) use shared_core::SharedCore;
pub use sink_completion::SinkCompletion;
pub use sink_stage::SinkStage;
pub use sink_value::SinkValue;
pub use source_stage::SourceStage;
pub use take_last_sink::TakeLastSink;
pub use typed_flow_stage::TypedFlowStage;
pub use wire_tap_stage::WireTapStage;
