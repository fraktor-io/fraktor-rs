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

//! `expand` and `extrapolate` (`Expand`, `Ops.scala:1219-1319`): the stage and the iterators it
//! replays while upstream is slower.

mod expand_stage;
mod expander;
mod extrapolation_expander;
mod iterator_expander;

pub use expand_stage::ExpandStage;
use expander::Expander;
use extrapolation_expander::ExtrapolationExpander;
use iterator_expander::{ExpandIter, IteratorExpander};
