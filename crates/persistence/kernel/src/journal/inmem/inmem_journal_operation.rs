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

//! What the in-memory journal tells about its work (`InmemJournal.scala:49-52`).

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{message::Message, sync::Arc};

/// Published to the event stream of the system by [`InmemJournal`](super::InmemJournal), once for each
/// event that it has stored and for each deletion. A test subscribes to this type to see them.
#[derive(Clone, Debug)]
pub enum InmemJournalOperation {
  /// The journal has stored an event.
  Write {
    /// The event as an event adapter has written it.
    event: Message,
    /// The tags that an event adapter has given it. In Pekko they are part of the event (`Tagged`).
    tags: Vec<String>,
    /// The persistent actor that the event belongs to.
    persistence_id: Arc<str>,
    /// The number of the event.
    sequence_nr: u64,
  },
  /// The journal has deleted events.
  Delete {
    /// The persistent actor that the events belong to.
    persistence_id: Arc<str>,
    /// The number of the last deleted event. It is not above the highest number of the persistent
    /// actor, also when the request named a higher one.
    to_sequence_nr: u64,
  },
}
