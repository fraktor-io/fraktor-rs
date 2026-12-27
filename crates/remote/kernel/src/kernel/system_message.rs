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

//! Artery reliable system-message delivery and acknowledgement state machines
//! (`SystemMessageDelivery.scala:51-326,351-412`, `Association.scala:584-606,709-735`).

pub mod acker;
pub mod delivery;
mod system_delivery_message;
mod system_message_envelope;
mod system_message_reply;

pub use system_delivery_message::SystemDeliveryMessage;
pub use system_message_envelope::SystemMessageEnvelope;
pub use system_message_reply::SystemMessageReply;
