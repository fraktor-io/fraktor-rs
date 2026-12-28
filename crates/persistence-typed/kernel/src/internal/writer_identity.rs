// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Per-incarnation writer identity (`EventSourcedBehaviorImpl.scala:68-78`).

use alloc::format;
use core::sync::atomic::{AtomicI32, Ordering};

use fraktor_actor_kernel::kernel::sync::Arc as KernelArc;

static INSTANCE_ID_COUNTER: AtomicI32 = AtomicI32::new(1);

/// Identifies one incarnation of a persistent actor so stale journal responses from a prior
/// incarnation are ignored (`EventSourcedBehaviorImpl.WriterIdentity`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WriterIdentity {
  pub(crate) instance_id: i32,
  pub(crate) writer_uuid: KernelArc<str>,
}

impl WriterIdentity {
  /// Allocates a fresh incarnation id and globally unique writer UUID using the configured prefix,
  /// random system UID, and actor UID.
  pub(crate) fn new(writer_prefix: &str, system_uid: i64, actor_uid: i32) -> Self {
    let instance_id = INSTANCE_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let writer_uuid = KernelArc::from(format!("{writer_prefix}/{system_uid:016x}/{actor_uid}/{instance_id}"));
    Self { instance_id, writer_uuid }
  }
}
