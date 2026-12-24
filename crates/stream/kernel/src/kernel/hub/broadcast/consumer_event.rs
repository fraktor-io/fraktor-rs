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

//! What a hub tells a consumer (`Hub.scala:868-873`).

use crate::kernel::error::StreamError;

pub(super) enum ConsumerEvent {
  /// There is an element at the position where the consumer waits.
  Wakeup,
  /// The hub has ended, with its failure if any.
  HubCompleted(Option<StreamError>),
  /// The consumer reads from this offset on.
  Initialize(u32),
}
