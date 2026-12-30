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

//! One event of a replay with metadata.

use fraktor_actor_kernel::kernel::message::Message;

use crate::adapter::PersistentRepr;

/// Goes to who asked with [`ReplayWithMeta`](super::ReplayWithMeta), once for each event
/// (`InmemJournal.scala:61-62`).
#[derive(Clone)]
pub struct MessageWithMeta {
  /// The event as it was stored.
  pub persistent: PersistentRepr,
  /// The metadata of the event. The journal stores none (`InmemJournal.scala:174-176`).
  pub meta: Option<Message>,
}
