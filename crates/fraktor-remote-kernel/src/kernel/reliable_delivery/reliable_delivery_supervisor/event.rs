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

//! Inbound events handled by `ReliableDeliverySupervisor`.

use super::DeliverySend;
use crate::kernel::reliable_delivery::acked_delivery::DeliveryAck;

/// Inbound event driving a `ReliableDeliverySupervisor` transition (`Endpoint.scala:236-532`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryEvent {
  /// Outbound user or system message send.
  Send(DeliverySend),
  /// Tagged acknowledgement from an `EndpointReader` with `(reader_uid, ack)`.
  AckFromReader(i32, DeliveryAck),
  /// Untagged acknowledgement (ignored per Pekko `Endpoint.scala:386`).
  UntaggedAck(DeliveryAck),
  /// Remote incarnation confirmation from the handshake (`GotUid`).
  GotIncarnation(i32),
  /// Periodic or scheduled system-message redelivery trigger.
  AttemptSysMsgRedelivery,
  /// Non-fatal writer failure observed by the supervisor at `now_ms`.
  WriterFailed(u64),
  /// `Terminated` signal from the watched `EndpointWriter`.
  WriterTerminated,
  /// `Ungate` signal at `now_ms`.
  Ungate(u64),
  /// `Reconnect` request preserving buffered system messages.
  Reconnect,
  /// `EndpointWriter.ResumeReading` signal.
  ResumeReading,
  /// `EndpointWriter.StopReading` request with requester ID.
  StopReading(u64),
  /// `IsIdle` liveness probe.
  IsIdle,
  /// `TooLongIdle` silence quarantine trigger.
  TooLongIdle,
  /// `FlushAndStop` graceful shutdown request.
  FlushAndStop,
  /// `postStop` cleanup draining remaining buffered system messages to dead letters.
  PostStop,
}
