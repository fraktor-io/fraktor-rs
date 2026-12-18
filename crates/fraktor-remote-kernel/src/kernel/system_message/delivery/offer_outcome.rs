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

//! Outcome of offering a new system message to `SystemMessageDelivery`.

use fraktor_remote_kernel_domain::system_message::SeqNo;

use crate::kernel::system_message::SystemMessageEnvelope;

/// Result of offering a system message to [`super::SystemMessageDelivery::offer`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum OfferOutcome<T> {
  /// Envelope was allocated, retained, and emitted immediately onto the wire.
  Sent(SystemMessageEnvelope<T>),
  /// Envelope was allocated and retained, but deferred until transport resumes or resends finish.
  Buffered(SeqNo),
  /// Buffer was at `system-message-buffer-size`; peer was quarantined and payload went to dead letters.
  OverflowQuarantined,
  /// Unacknowledged messages exceeded the give-up deadline; stage stopped and requested quarantine.
  Expired,
  /// Stage was not accepting offers (draining, stopped, in callback, or sequence exhausted).
  Rejected,
}
