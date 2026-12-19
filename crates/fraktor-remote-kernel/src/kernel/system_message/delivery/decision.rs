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

//! Last observable delivery decision recorded by `SystemMessageDelivery`.

use fraktor_remote_kernel_domain::system_message::SeqNo;

/// Last terminal or reply-application decision recorded by `SystemMessageDelivery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeliveryDecision {
  /// No decision recorded since initialization or last queue clear / incarnation change.
  None,
  /// A reply was applied against the window snapshot `(before, highest)`.
  AppliedReply {
    /// Cumulative `acked` sequence number prior to applying the reply.
    before: SeqNo,
    /// Highest allocated sequence number when the reply was applied.
    highest: SeqNo,
    /// Sequence number carried by the applied reply.
    seq: SeqNo,
  },
  /// Unacknowledged messages exceeded the give-up deadline and ended delivery.
  Expired,
}
