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

//! What the actors of the extension share.

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::{
  io::{tcp::TcpSettings, BufferPool},
  sync::Arc,
};

/// What the actors of the extension share.
pub(in super::super) struct Shared {
  pub(super) settings: TcpSettings,
  pub(super) buffers: BufferPool,
  pub(super) locks: Arc<dyn LockFactory>,
}

impl Shared {
  pub(in super::super) fn new(settings: TcpSettings, locks: Arc<dyn LockFactory>) -> Self {
    let size = usize::try_from(settings.direct_buffer_size).unwrap_or(usize::MAX);
    let buffers = BufferPool::new(size, settings.direct_buffer_pool_limit, &*locks);
    Self { settings, buffers, locks }
  }
}
