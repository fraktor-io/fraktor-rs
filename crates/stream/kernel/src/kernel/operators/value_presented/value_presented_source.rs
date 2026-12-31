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

//! What `TraversalBuilder.getValuePresentedSource` finds.

use super::{EmptySource, FailedSource, IterableSource, SingleSource};
use crate::kernel::graph_ops::StageRef;

/// The stage of a source that shows its elements, so that an operator can take them without running the source
/// (`TraversalBuilder.scala:391-433`).
pub enum ValuePresentedSource<T> {
  /// The stage of [`Source::empty`](crate::kernel::dsl::Source::empty).
  Empty(StageRef<EmptySource<T>>),
  /// The stage of [`Source::single`](crate::kernel::dsl::Source::single).
  Single(StageRef<SingleSource<T>>),
  /// The stage of [`Source::from_vec`](crate::kernel::dsl::Source::from_vec) with several elements.
  Iterable(StageRef<IterableSource<T>>),
  /// The stage of [`Source::failed`](crate::kernel::dsl::Source::failed).
  Failed(StageRef<FailedSource<T>>),
}
