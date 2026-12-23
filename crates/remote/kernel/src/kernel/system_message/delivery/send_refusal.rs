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

//! Reason why the control queue did not take a system message.

/// Why [`super::SystemMessageDelivery::send`] did not queue a message (`Association.scala:392-476`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SendRefusal {
  /// The peer is quarantined. Pekko drops the message with a debug log only.
  Quarantined,
  /// The control queue is full. The peer is quarantined because of it if its UID is known. The caller
  /// publishes the message as `Dropped` and sends it to the dead letters.
  QueueFull,
  /// The control stream of this stage has ended. The caller starts a new one with
  /// [`super::SystemMessageDelivery::restart`] once the stage has stopped, and sends the message again.
  Ended,
}
