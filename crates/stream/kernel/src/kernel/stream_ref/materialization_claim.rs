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

//! The single-use claim of a `SourceRef` or `SinkRef` (`SourceRefImpl.scala:33-38`,
//! `SinkRefImpl.scala:34-39`).

use portable_atomic::{AtomicBool, Ordering};

/// Lets one materialization of a stream reference through.
///
/// Mirrors `tryClaimMaterialization`: one compare-and-set, so two racing
/// materializations never both see the reference unclaimed.
#[derive(Debug, Default)]
pub struct MaterializationClaim {
  claimed: AtomicBool,
}

impl MaterializationClaim {
  /// Returns an unclaimed reference.
  #[must_use]
  pub const fn new() -> Self {
    Self { claimed: AtomicBool::new(false) }
  }

  /// Claims the reference, returning `false` when an earlier materialization
  /// already did; the caller then fails with Pekko's single-use
  /// `IllegalStateException` (`SourceRefImpl.scala:139-142`).
  #[must_use]
  pub fn try_claim(&self) -> bool {
    self.claimed.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
  }
}
