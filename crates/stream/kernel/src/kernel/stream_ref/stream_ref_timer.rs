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

//! The deadline timers of the termination exchange.

/// A deadline a stream reference stage schedules while it waits for its
/// partner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamRefTimer {
  /// `SubscriptionTimeoutTimerKey`: no partner connected in time.
  SubscriptionTimeout,
  /// `DemandRedeliveryTimerKey`: the `SourceRef` side resends its cumulative
  /// demand in case the last one was lost.
  DemandRedelivery,
  /// `CancellationDeadlineTimerKey`: the `SourceRef` side gives up waiting
  /// for the `Ack` of its cancellation.
  CancellationDeadline,
  /// `TerminationDeadlineTimerKey`: the partner terminated and its final
  /// signal may still be in flight.
  TerminationDeadline,
}
