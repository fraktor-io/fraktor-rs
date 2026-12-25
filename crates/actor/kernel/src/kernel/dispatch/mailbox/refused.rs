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

//! Envelopes turned away by a mailbox, to be routed to dead letters.

use alloc::vec::Vec;

use crate::kernel::message::Envelope;

/// One or more envelopes turned away by a mailbox: either the sender's own
/// envelope, or every envelope that reached a non-closing queue after its
/// close drained it.
pub(crate) enum Refused {
  /// A single envelope turned away without allocating a vector.
  One(Envelope),
  /// Envelopes drained from a non-closing queue after `close()` completed,
  /// preserving logger-queue flushing semantics (#2885).
  Late(Vec<Envelope>),
}

impl Refused {
  /// Visits every refused envelope in order without allocating for a single one.
  pub(crate) fn for_each(self, mut visit: impl FnMut(Envelope)) {
    match self {
      | Self::One(envelope) => visit(envelope),
      | Self::Late(envelopes) => {
        for envelope in envelopes {
          visit(envelope);
        }
      },
    }
  }
}
