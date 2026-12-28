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

use super::UnsequencedRoute;

/// Routes a message that needs no acknowledgement. A handshake request overtakes the resend queue but is
/// never kept. Every other message waits its turn.
#[must_use]
pub const fn route_unsequenced(handshake: bool, outlet_available: bool, resending: bool) -> UnsequencedRoute {
  if handshake {
    if outlet_available {
      UnsequencedRoute::Push
    } else {
      UnsequencedRoute::Discard
    }
  } else if outlet_available && !resending {
    UnsequencedRoute::Push
  } else {
    UnsequencedRoute::Queue
  }
}
