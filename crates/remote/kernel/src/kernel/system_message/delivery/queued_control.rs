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

//! Entry of the control queue in front of `SystemMessageDelivery`.

/// What waits in the control queue of an association (`Association.scala:395-470`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum QueuedControl<T> {
  /// A system message without a sequence number.
  System(T),
  /// `ClearSystemMessageDelivery(incarnation)`.
  Clear(u32),
}
