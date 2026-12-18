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

//! Substream primitives and fan-out stages (`StreamOfStreams.scala:385-977`).

mod group_by_stage;
pub mod prefix_and_tail;
pub mod sink;
pub mod source;
mod split_decision;
mod split_stage;
mod substream_event;
mod substream_handle;
mod substream_materialized_twice_error;
mod substream_outlet;
mod too_many_substreams_open_error;

#[cfg(test)]
mod substream_groupby_split_test;
#[cfg(test)]
mod substream_lifecycle_test;
#[cfg(test)]
mod substream_prefix_tail_test;

pub use group_by_stage::GroupByStage;
pub use split_decision::SplitDecision;
pub use split_stage::SplitStage;
pub use substream_event::SubstreamEvent;
pub use substream_handle::SubstreamHandle;
pub use substream_materialized_twice_error::SubstreamMaterializedTwiceError;
pub(crate) use substream_outlet::{SubstreamControl, SubstreamOutlet};
pub use too_many_substreams_open_error::TooManySubstreamsOpenError;
