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

//! What a remote pool takes its unset values from.

/// How a remote pool is layered over another router (`RemoteRouterConfig.scala:87-93`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouterFallbackVerdict {
  /// Refused: the other router is a remote pool around a remote pool.
  RefuseNested,
  /// The local pool is layered over the local pool of the other remote pool.
  LayerOverItsLocal,
  /// The local pool is layered over the other router itself.
  LayerOverIt,
}

impl RouterFallbackVerdict {
  /// Judges the other router. `wraps_remote` says that the pool inside it is a remote one, which counts only
  /// when the router `is_remote` itself.
  #[must_use]
  pub const fn of(is_remote: bool, wraps_remote: bool) -> Self {
    if !is_remote {
      Self::LayerOverIt
    } else if wraps_remote {
      Self::RefuseNested
    } else {
      Self::LayerOverItsLocal
    }
  }
}
