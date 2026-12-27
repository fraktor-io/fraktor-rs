// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages without a sequence number (SystemMessageDelivery.scala:274-291).

/// What the delivery stage does with a message that needs no acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsequencedRoute {
  /// Push it to the outlet now.
  Push,
  /// Append it to the resend queue, which keeps it behind the messages already waiting there.
  Queue,
  /// Drop it. The handshake stage injects its request again.
  Discard,
}
