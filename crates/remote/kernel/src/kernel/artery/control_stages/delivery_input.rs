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

//! What the control queue of an association feeds to the delivery stage
//! (SystemMessageDelivery.scala:243-293).

/// An element behind the handshake stage of the control lane, which adds its own requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryInput<M> {
  /// A message that needs an acknowledgement (`SystemMessage`, `AckedDeliveryMessage`).
  System(M),
  /// `ClearSystemMessageDelivery(incarnation)`. The stage consumes it.
  Clear(u32),
  /// Any other message, such as `ActorSystemTerminating`. It passes without a sequence number.
  Other(M),
}
