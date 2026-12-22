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

//! `ByteStringParser.ParseResult` (`ByteStringParser.scala:152`).

use crate::kernel::io::NextParseStep;

/// The outcome of one successful parse step.
pub struct ParseResult<T> {
  /// The element to push, or `None` to parse again at once.
  pub result: Option<T>,
  /// The step to run next.
  pub next_step: NextParseStep<T>,
  /// `true` when the stream may end after this step without truncation.
  pub accept_upstream_finish: bool,
}

impl<T> ParseResult<T> {
  /// A result that accepts upstream completion afterwards (the original's default).
  #[must_use]
  pub const fn new(result: Option<T>, next_step: NextParseStep<T>) -> Self {
    Self { result, next_step, accept_upstream_finish: true }
  }

  /// A result that sets whether upstream completion is accepted afterwards.
  #[must_use]
  pub const fn with_accept_upstream_finish(result: Option<T>, next_step: NextParseStep<T>, accept: bool) -> Self {
    Self { result, next_step, accept_upstream_finish: accept }
  }
}
