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

//! Pure stack-depth effect of `Keep` composition (`TraversalBuilder.scala:739-748`).

use super::{KeepKind, MatOpKind, MatStackDelta};

/// Evaluates the net `matValueStack` depth change of a linear `Keep` composition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeepPlan;

impl KeepPlan {
  /// Computes the resulting stack depth after combining two top values with `kind`.
  ///
  /// All four `KeepKind` variants require at least 2 values on the stack and leave
  /// `depth - 1` values (reducing 2 values to 1).
  #[must_use]
  pub const fn linear_stack_effect(depth: u32, kind: KeepKind) -> Option<u32> {
    if depth < 2 {
      return None;
    }
    match kind {
      | KeepKind::Left => MatStackDelta::apply_delta(depth, MatOpKind::Pop),
      | KeepKind::Right | KeepKind::Both => MatStackDelta::apply_delta(depth, MatOpKind::Compose),
      | KeepKind::None => match MatStackDelta::apply_delta(depth, MatOpKind::Pop) {
        | Some(after_first) => match MatStackDelta::apply_delta(after_first, MatOpKind::Pop) {
          | Some(after_second) => MatStackDelta::apply_delta(after_second, MatOpKind::PushNotUsed),
          | None => None,
        },
        | None => None,
      },
    }
  }
}
