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

//! Operators that cut the element sequence into groups or windows, limit it, or interleave separators
//! (`Ops.scala:757-946`, `GroupedAdjacentByWeighted.scala:35-191`).

mod grouped_adjacent_by_weighted_stage;
mod grouped_weighted_stage;
mod intersperse_stage;
mod limit_weighted_stage;
mod sliding_stage;

pub use grouped_adjacent_by_weighted_stage::GroupedAdjacentByWeightedStage;
pub use grouped_weighted_stage::GroupedWeightedStage;
pub use intersperse_stage::IntersperseStage;
pub use limit_weighted_stage::LimitWeightedStage;
pub use sliding_stage::SlidingStage;
