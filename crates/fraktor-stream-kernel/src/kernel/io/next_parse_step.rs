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

//! The step a parse result continues with (`ParseResult.nextStep`).

use alloc::boxed::Box;

use crate::kernel::io::ParseStep;

/// What runs after a parse step.
pub enum NextParseStep<T> {
  /// The same step again (`ParseResult(..., this)`).
  Same,
  /// Another step.
  Step(Box<dyn ParseStep<T>>),
  /// Parsing is done; the stage completes (`FinishedParser`).
  Finished,
}
