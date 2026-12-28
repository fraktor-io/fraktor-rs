// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Short-circuit of the identity flow in `atopMat` (`BidiFlow.scala:71-113`).

use super::{BidiAtopStrategy, KeepKind};

/// Decides whether stacking two bidirectional flows needs the stages of both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BidiAtopIdentity;

impl BidiAtopIdentity {
  /// Selects how to stack the flows. `keep` is `None` for a function that is not one of `Keep`.
  ///
  /// The left flow is tested first, so two identities reuse the right one.
  #[must_use]
  pub const fn decide(left_is_identity: bool, right_is_identity: bool, keep: Option<KeepKind>) -> BidiAtopStrategy {
    if left_is_identity {
      match keep {
        | Some(KeepKind::Right) => BidiAtopStrategy::ReturnRight,
        | Some(KeepKind::Left | KeepKind::None) => BidiAtopStrategy::MapRightToNotUsed,
        | Some(KeepKind::Both) | None => BidiAtopStrategy::MapRightWithCombine,
      }
    } else if right_is_identity {
      match keep {
        | Some(KeepKind::Left) => BidiAtopStrategy::ReturnLeft,
        | Some(KeepKind::Right | KeepKind::None) => BidiAtopStrategy::MapLeftToNotUsed,
        | Some(KeepKind::Both) | None => BidiAtopStrategy::MapLeftWithCombine,
      }
    } else {
      BidiAtopStrategy::ComposeBoth
    }
  }
}
