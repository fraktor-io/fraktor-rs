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

//! Outcome of taking one entry from the control queue of `SystemMessageDelivery`.

use fraktor_remote_kernel_domain::system_message::SeqNo;

use crate::kernel::system_message::SystemMessageEnvelope;

/// Result of [`super::SystemMessageDelivery::take_next`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TakeOutcome<T> {
  /// Envelope was allocated, retained, and emitted immediately onto the wire.
  Sent(SystemMessageEnvelope<T>),
  /// Envelope was allocated and retained, but deferred until transport resumes or resends finish.
  Buffered(SeqNo),
  /// Buffer was at `system-message-buffer-size`; peer was quarantined and payload went to dead letters.
  OverflowQuarantined,
  /// Unacknowledged messages exceeded the give-up deadline; stage stopped and requested quarantine.
  Expired,
  /// A clear notice was handled. It cleared the stage if it named an incarnation that the stage knew.
  ClearHandled {
    /// Whether the unacknowledged messages and the numbering were dropped.
    cleared: bool,
  },
}
