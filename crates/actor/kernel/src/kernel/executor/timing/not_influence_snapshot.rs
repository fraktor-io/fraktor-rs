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

use alloc::collections::BTreeSet;
use core::any::TypeId;

use crate::kernel::sync::Arc;

/// One reader's copy of the `NotInfluenceReceiveTimeout` types of one
/// generation of the registry.
pub(in super::super) struct NotInfluenceSnapshot {
  generation: usize,
  types: Option<Arc<BTreeSet<TypeId>>>,
}

impl NotInfluenceSnapshot {
  /// The generation of a registry that nothing has been registered in.
  pub(in super::super) const EMPTY_GENERATION: usize = 0;

  /// A snapshot of the empty registry.
  pub(in super::super) const fn empty() -> Self {
    Self { generation: Self::EMPTY_GENERATION, types: None }
  }

  pub(in super::super) fn new(generation: usize, types: Arc<BTreeSet<TypeId>>) -> Self {
    Self { generation, types: Some(types) }
  }

  pub(in super::super) fn is_at(&self, generation: usize) -> bool {
    self.generation == generation
  }

  pub(in super::super) fn contains(&self, id: TypeId) -> bool {
    self.types.as_ref().is_some_and(|types| types.contains(&id))
  }
}
