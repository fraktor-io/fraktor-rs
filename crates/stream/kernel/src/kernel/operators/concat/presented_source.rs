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

//! What a source shows of itself without being run (`GraphStages.ValuePresentedSource`,
//! `GraphStages.scala:64`).

use alloc::boxed::Box;

use crate::kernel::{error::StreamError, sync::Arc};

/// Gives the one element of a source to each run.
pub(crate) type ElementFactory<T> = Arc<dyn Fn() -> T + Send + Sync>;

/// The elements of a source in one run.
pub(crate) type ElementIter<T> = Box<dyn Iterator<Item = T> + Send>;

/// Gives the elements of a source to each run.
pub(crate) type ElementIterFactory<T> = Arc<dyn Fn() -> ElementIter<T> + Send + Sync>;

/// A source for which `internalConcat` has a stage (`Flow.scala:3743-3758`), as far as there are such
/// sources here: there is no `Source.repeat`, `Source.future` or `Source.fromJavaStream` yet.
pub(crate) enum PresentedSource<T> {
  /// `SingleSource`.
  Single(ElementFactory<T>),
  /// `IterableSource`, or `IteratorSource`.
  Iterable(ElementIterFactory<T>),
  /// `FailedSource`.
  Failed(StreamError),
}
