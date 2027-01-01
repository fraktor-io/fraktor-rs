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

//! Result of offering an envelope to an [`UnstartedQueue`].

use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::message::Envelope;

/// What an offer to an unstarted actor's queue came to.
pub(crate) enum UnstartedOffer {
  /// The envelope was buffered until the real queue takes over.
  Accepted,
  /// The queue is closed; route to dead letters.
  Closed(Envelope),
  /// The unstarted push timeout elapsed while the start held the queue, which has not seen the
  /// envelope; warn and route to dead letters (`RepointableActorRef.scala:281-288`).
  TimedOut(Envelope),
  /// The real queue took over after this envelope was classified by the temporary
  /// buffer; re-classify with the real queue and offer again.
  Repointed(Envelope),
  /// The real queue is already settled and classified this envelope; forward it
  /// through the settled mailbox path.
  Settled(ClassifiedEnvelope),
}
