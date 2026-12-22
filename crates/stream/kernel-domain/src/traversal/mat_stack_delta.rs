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

//! Pure stack-depth transition for materialized-value instructions
//! (`PhasedFusingActorMaterializer.scala:532-566`).

use super::MatOpKind;

/// Pure stack-depth evaluator for `matValueStack` operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MatStackDelta;

impl MatStackDelta {
  /// Applies a single `MatOpKind` to `depth`, returning `None` on stack underflow or overflow.
  #[must_use]
  pub const fn apply_delta(depth: u32, op: MatOpKind) -> Option<u32> {
    match op {
      | MatOpKind::MaterializeAtomic | MatOpKind::PushNotUsed => depth.checked_add(1),
      | MatOpKind::Pop => {
        if depth > 0 {
          Some(depth - 1)
        } else {
          None
        }
      },
      | MatOpKind::Transform => {
        if depth > 0 {
          Some(depth)
        } else {
          None
        }
      },
      | MatOpKind::Compose => {
        if depth >= 2 {
          Some(depth - 1)
        } else {
          None
        }
      },
    }
  }
}
