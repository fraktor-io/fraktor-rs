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

//! The iterator that `expand` replays while upstream is slower (`Ops.scala:1219-1319`).

use crate::kernel::error::StreamError;

/// Produces and advances the current extrapolation of `expand`.
pub(crate) trait Expander<In, Out>: Send {
  /// Replaces the current iterator with the extrapolation of `elem` (`extrapolate(elem)`).
  ///
  /// On `Err` the current iterator is kept.
  fn expand(&mut self, elem: In) -> Result<(), StreamError>;

  /// Advances the current iterator: `None` once it is exhausted, `Some(Err)` when it fails.
  fn next(&mut self) -> Option<Result<Out, StreamError>>;

  /// Drops the current iterator (`iterator = Iterator.empty`).
  fn clear(&mut self);
}
