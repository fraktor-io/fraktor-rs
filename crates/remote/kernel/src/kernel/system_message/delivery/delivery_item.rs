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

//! What `SystemMessageDelivery` puts on the control stream (`SystemMessageDelivery.scala:243-293`).

use crate::kernel::system_message::SystemMessageEnvelope;

/// A message between the delivery stage of one system and the acker of the other.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DeliveryItem<T> {
  /// A system message, which the receiver acknowledges.
  Sequenced(SystemMessageEnvelope<T>),
  /// Any other message. It has no sequence number and gets no reply.
  Unsequenced(T),
}
