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

//! An element is `null` (`ReactiveStreamsCompliance.elementMustNotBeNullException`,
//! `ReactiveStreamsCompliance.scala:42,58-59`).

use core::{error::Error, fmt};

/// The failure of a stage whose user function answers `None`, which stands for Pekko's `null`.
///
/// Pekko throws a `NullPointerException` here. A supervision decider, or a consumer of the failed
/// stream, recognizes it with [`StreamError::downcast_ref`](super::StreamError::downcast_ref).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NullElementError;

impl fmt::Display for NullElementError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Element must not be null, rule 2.13")
  }
}

impl Error for NullElementError {}
