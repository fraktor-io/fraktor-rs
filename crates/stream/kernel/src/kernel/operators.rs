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
pub mod basic_sources_sinks;
mod batch_stage;
mod buffer_stage;
pub(crate) mod collect;
pub(crate) mod concat;
mod do_on_cancel_stage;
mod do_on_first_stage;
pub mod expand;
pub mod filter;
pub mod flatten;
mod flow_stage;
pub mod lazy_future_unfold;
mod log_stage;
mod log_with_marker_stage;
mod map_error_stage;
mod map_stage;
mod on_error_complete_stage;
pub(crate) mod ops;
mod overflow_strategy;
mod pull_upstream_out_handler;
pub mod recover;
mod shared_core;
mod shared_core_guard;
pub mod sink;
mod sink_stage;
mod source_stage;
pub mod stateful_map_concat;
pub mod switch_map;
mod take_while_stage;
mod typed_flow_stage;
pub mod value_presented;
pub mod windowing;
mod wire_tap_stage;
pub(crate) mod zip_with_index;

pub use accumulate_stage::AccumulateStage;
pub use batch_stage::BatchStage;
pub use buffer_stage::BufferStage;
pub use do_on_cancel_stage::DoOnCancelStage;
pub use do_on_first_stage::DoOnFirstStage;
pub use flow_stage::FlowStage;
pub use log_stage::LogStage;
pub use log_with_marker_stage::LogWithMarkerStage;
pub use map_error_stage::MapErrorStage;
pub use map_stage::MapStage;
pub use on_error_complete_stage::OnErrorCompleteStage;
pub use overflow_strategy::OverflowStrategy;
pub(crate) use pull_upstream_out_handler::PullUpstreamOutHandler;
pub(crate) use shared_core::SharedCore;
pub use sink_stage::SinkStage;
pub use source_stage::SourceStage;
pub use take_while_stage::TakeWhileStage;
pub use typed_flow_stage::TypedFlowStage;
pub use wire_tap_stage::WireTapStage;
