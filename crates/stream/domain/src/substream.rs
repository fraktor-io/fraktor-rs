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

//! Pure state of the substream stages (`StreamOfStreams.scala`, `FlatMapPrefix.scala`,
//! `SourceSink.scala`).

mod flat_map_prefix_cancel;
mod flat_map_prefix_downstream_action;
mod inner_source_turn;
mod nested_cancel_policy;
mod source_sink_end;
mod source_sink_pull;
mod source_sink_state;
mod split_failure;
mod split_handover;
mod timeout_length;
mod timeout_unit;
mod timer_numbers;

#[cfg(test)]
#[path = "substream_test.rs"]
mod tests;

pub use flat_map_prefix_cancel::FlatMapPrefixCancel;
pub use flat_map_prefix_downstream_action::FlatMapPrefixDownstreamAction;
pub use inner_source_turn::InnerSourceTurn;
pub use nested_cancel_policy::NestedCancelPolicy;
pub use source_sink_end::SourceSinkEnd;
pub use source_sink_pull::SourceSinkPull;
pub use source_sink_state::SourceSinkState;
pub use split_failure::SplitFailure;
pub use split_handover::SplitHandover;
pub use timeout_length::TimeoutLength;
pub use timeout_unit::TimeoutUnit;
pub use timer_numbers::TimerNumbers;
