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

//! Sans-IO effects emitted by `ReliableDeliverySupervisor`.

use super::DeliverySend;

/// Outbound effect emitted by a `ReliableDeliverySupervisor` state transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryEffect {
  /// Spawns a new `EndpointWriter` with `(writer_id, has_handle)`.
  CreateWriter(u64, bool),
  /// Stops the specified `EndpointWriter`.
  StopWriter(u64),
  /// Forwards an outbound send envelope `(writer_id, send)` to the active writer.
  ForwardToWriter(u64, DeliverySend),
  /// Forwards `ResumeReading` to the current writer.
  ForwardResumeReading(u64),
  /// Forwards `StopReading` `(writer_id, reply_to)` to the active writer.
  ForwardStopReading(u64, u64),
  /// Forwards `FlushAndStop` to the active writer.
  ForwardFlushAndStop(u64),
  /// Notifies the parent `EndpointManager` that a remote incarnation was confirmed.
  NotifyParentGotIncarnation(i32),
  /// Notifies the parent `EndpointManager` that reading stopped.
  NotifyParentStoppedReading,
  /// Replies `StoppedReading` to the requester while gated or idle.
  ReplyStoppedReading(u64),
  /// Replies `Idle` to an `IsIdle` probe.
  ReplyIdle,
  /// Delivers a dropped message to dead letters.
  SendToDeadLetters(DeliverySend),
  /// Schedules an `Ungate` signal after `delay_ms` milliseconds (`0` means immediate).
  ScheduleUngate(u64),
  /// Schedules a one-shot `AttemptSysMsgRedelivery` after `delay_ms` milliseconds.
  ScheduleSysMsgRedelivery(u64),
  /// Schedules the idle silence quarantine timer after `delay_ms` milliseconds.
  ScheduleTooLongIdle(u64),
  /// Cancels any active idle silence quarantine timer.
  CancelTooLongIdle,
  /// Requests that the supervisor stop itself.
  SelfStop,
}
