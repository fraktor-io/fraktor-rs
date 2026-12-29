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

//! The identifiers one live subscription has delivered.

use alloc::collections::BTreeSet;

use fraktor_stream_kernel::kernel::sync::Arc;

use crate::{resume::Resume, PersistenceId};

/// Grows by one name per delivery. The set is what tells a new name below `last`
/// from an old one. A read borrows it by reference count and copies no name.
#[derive(Clone, Default)]
pub(crate) struct DeliveredIds {
  pub(crate) last: Option<PersistenceId>,
  pub(crate) seen: Arc<BTreeSet<PersistenceId>>,
}

impl Resume for DeliveredIds {
  type Token = PersistenceId;

  fn commit(&mut self, id: PersistenceId) {
    // The read that produced `id` has ended, so its handle is gone and nothing is copied.
    Arc::make_mut(&mut self.seen).insert(id.clone());
    self.last = Some(id);
  }
}
