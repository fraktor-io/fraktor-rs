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

//! Short-circuit of the identity flow in `viaMat` and `toMat` (`Source.scala:70-88`, `Flow.scala:85-115`,
//! `Flow.scala:157-164`).

use super::{KeepKind, ViaStrategy};

/// Decides whether appending to or behind the identity flow needs the stages of both sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViaIdentity;

impl ViaIdentity {
  /// Selects how `Source.viaMat` appends a flow. `keep` is `None` for a function that is not one of `Keep`.
  #[must_use]
  pub const fn source(flow_is_identity: bool, keep: Option<KeepKind>) -> ViaStrategy {
    if flow_is_identity {
      match keep {
        | Some(KeepKind::Left) => ViaStrategy::ReturnLeft,
        | Some(KeepKind::Right | KeepKind::None) => ViaStrategy::MapLeft,
        | Some(KeepKind::Both) | None => ViaStrategy::Compose,
      }
    } else {
      ViaStrategy::Compose
    }
  }

  /// Selects how `Flow.viaMat` appends a flow. `keep` is `None` for a function that is not one of `Keep`.
  ///
  /// The left flow is tested first, so two identities reuse the right one. `Flow.toMat` is the case in
  /// which the right side is a sink and never the identity.
  #[must_use]
  pub const fn flow(left_is_identity: bool, right_is_identity: bool, keep: Option<KeepKind>) -> ViaStrategy {
    if left_is_identity {
      match keep {
        | Some(KeepKind::Right) => ViaStrategy::ReturnRight,
        | Some(KeepKind::Left | KeepKind::Both | KeepKind::None) | None => ViaStrategy::MapRight,
      }
    } else if right_is_identity {
      match keep {
        | Some(KeepKind::Left) => ViaStrategy::ReturnLeft,
        | Some(KeepKind::Right | KeepKind::Both | KeepKind::None) | None => ViaStrategy::MapLeft,
      }
    } else {
      ViaStrategy::Compose
    }
  }
}
