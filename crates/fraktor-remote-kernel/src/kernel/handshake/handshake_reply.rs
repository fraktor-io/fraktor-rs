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

//! The `HandshakeRsp` an inbound `HandshakeReq` is answered with (`Handshake.scala:278-285`).

use crate::kernel::control::HandshakeRsp;

/// A reply that must go out on the control stream (`inboundContext.sendControl`). Only a
/// [`super::ControlSender`] takes it, so it cannot be written to a lane of another stream.
#[must_use = "the reply goes out through a ControlSender"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeReply {
  response: HandshakeRsp,
}

impl HandshakeReply {
  pub(crate) const fn new(response: HandshakeRsp) -> Self {
    Self { response }
  }

  /// The response to write.
  #[must_use]
  pub fn into_response(self) -> HandshakeRsp {
    self.response
  }
}
