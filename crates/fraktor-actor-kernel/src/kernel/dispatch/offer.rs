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

//! What one offer of a normal message to a mailbox came to.

use crate::kernel::message::Envelope;

/// What one offer of a normal message came to.
pub(crate) enum Offer {
  /// The queue took the envelope.
  Accepted,
  /// The mailbox is closed; the envelope goes to dead letters.
  Closed(Envelope),
  /// The queue is full; the sender may wait for room and offer again.
  Full(Envelope),
  /// An attached actor's real queue took over after the envelope was classified.
  Repointed(Envelope),
}
