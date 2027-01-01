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

//! `FlattenMerge`, `FlattenConcat` and `MapConcat` (`StreamOfStreams.scala`, `FlattenConcat.scala`,
//! `MapConcat.scala`).

mod flatten_input;
mod flatten_stage;
mod inner_arrival;
mod inner_source;
mod map_concat_stage;
mod presented_inner;

pub use flatten_input::{FlattenInput, FlattenSubSource};
pub use flatten_stage::FlattenStage;
pub use map_concat_stage::MapConcatStage;
pub use presented_inner::PresentedInner;
