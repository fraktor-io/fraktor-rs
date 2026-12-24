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

//! Sequential actor name generator for materialized flows (`FlowNames` / `SeqActorName`,
//! `ActorMaterializerImpl.scala:185-190`, `PhasedFusingActorMaterializer.scala:452-454,507`).

use alloc::{format, string::String};

use fraktor_actor_kernel::kernel::sync::SharedU64;
use portable_atomic::Ordering;

use crate::kernel::sync::Arc;

/// Generates sequential flow name prefixes (`"flow-0"`, `"flow-1"`, ...) sharing a monotonic
/// counter across derived prefix copies (`SeqActorNameImpl.copy`).
#[derive(Clone, Debug)]
pub(crate) struct FlowNames {
  prefix: String,
  counter: Arc<SharedU64>,
}

impl FlowNames {
  /// Default flow name prefix (`MaterializerGuardian.scala:56`).
  pub(crate) const DEFAULT_PREFIX: &'static str = "flow";

  /// Creates a new generator starting at 0 with `prefix`.
  #[must_use]
  pub(crate) fn new(prefix: impl Into<String>) -> Self {
    Self { prefix: prefix.into(), counter: Arc::new(SharedU64::new(0)) }
  }

  /// Creates a new generator with the default `"flow"` prefix.
  #[must_use]
  pub(crate) fn defaults() -> Self {
    Self::new(Self::DEFAULT_PREFIX)
  }

  /// Returns a derived generator with `prefix` sharing the same atomic counter
  /// (`PhasedFusingActorMaterializer.scala:452`).
  #[must_use]
  pub(crate) fn with_prefix(&self, prefix: impl Into<String>) -> Self {
    Self { prefix: prefix.into(), counter: self.counter.clone() }
  }

  /// Returns a generator preserving the current prefix while sharing `counter`
  /// (`ActorMaterializerImpl.scala:185-190`, `PhasedFusingActorMaterializer.scala:132`).
  #[must_use]
  pub(crate) fn with_shared_counter(&self, counter: Arc<SharedU64>) -> Self {
    Self { prefix: self.prefix.clone(), counter }
  }

  /// Returns the next sequential flow name (`"{prefix}-{n}"`).
  #[must_use]
  pub(crate) fn next_name(&self) -> String {
    let seq = self.counter.fetch_add(1, Ordering::Relaxed);
    format!("{}-{seq}", self.prefix)
  }
}
