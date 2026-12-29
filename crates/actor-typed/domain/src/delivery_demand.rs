// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a producer controller sent, and what it may still ask its producer for.

/// Sequences sent, requested and confirmed, and whether a request to the
/// producer is open. One message answers one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryDemand {
  /// Last sequence that was sent.
  pub sent: u64,
  /// Highest sequence that any consumer requested.
  pub through: u64,
  /// Highest sequence that any consumer confirmed.
  pub confirmed: u64,
  /// The producer was asked for a message that has not arrived yet.
  pub requested: bool,
}

impl DeliveryDemand {
  /// Accepts the message that answers the open request, and asks for another
  /// one while the limit allows it. Returns nothing when no request is open.
  #[must_use]
  pub const fn send(self) -> Option<Self> {
    if self.requested && self.sent < self.through {
      let sent = self.sent + 1;
      Some(Self { sent, requested: sent < self.through, ..self })
    } else {
      None
    }
  }

  /// Sends one chunk of a message. The request to the producer stays open until
  /// the `last` chunk is sent, and that one asks for another message while the
  /// limit allows it (`ProducerControllerImpl.scala:426-437`). Returns nothing
  /// when no request is open or the limit is reached.
  #[must_use]
  pub const fn send_chunk(self, last: bool) -> Option<Self> {
    match self.send() {
      | Some(next) => Some(Self { requested: next.requested || !last, ..next }),
      | None => None,
    }
  }

  /// Goes back to the message with sequence `first`, whose chunks a durable queue
  /// has to store again (`ProducerControllerImpl.scala:632-637`). The request to
  /// the producer stays as it is.
  #[must_use]
  pub const fn rewind(self, first: u64) -> Self {
    Self { sent: first.saturating_sub(1), ..self }
  }

  /// Applies a consumer request. A higher limit opens a request to the
  /// producer only when it leaves room for more than the next message.
  #[must_use]
  pub const fn request(self, confirmed: u64, through: u64) -> Self {
    let acknowledged = self.acknowledge(confirmed);
    if through > self.through {
      let requested = self.requested || (through > self.sent && through - self.sent > 1);
      Self { through, requested, ..acknowledged }
    } else {
      acknowledged
    }
  }

  /// Applies a confirmation, which never changes the demand. A late one never
  /// lowers the highest confirmation.
  #[must_use]
  pub const fn acknowledge(self, confirmed: u64) -> Self {
    if confirmed > self.confirmed {
      Self { confirmed, ..self }
    } else {
      self
    }
  }

  /// The limit of a consumer request that does not support resending. When the
  /// request leaves no room after the next message, every message since
  /// `confirmed` was probably lost, and the window starts at the next message
  /// instead (`ProducerControllerImpl.scala:486-491`).
  #[must_use]
  pub const fn limit_without_resend(self, confirmed: u64, through: u64) -> u64 {
    let next = self.sent.saturating_add(1);
    if through <= next {
      next.saturating_add(through.saturating_sub(confirmed))
    } else {
      through
    }
  }
}
