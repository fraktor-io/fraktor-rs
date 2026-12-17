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

mod admitted_reply;
mod delivery_callback;
mod delivery_decision;
mod offer_outcome;
mod system_message_acker;
mod system_message_delivery;
mod system_message_envelope;
mod system_message_receipt;
mod system_message_reply;

pub use admitted_reply::AdmittedReply;
pub use delivery_callback::DeliveryCallback;
pub use delivery_decision::DeliveryDecision;
pub use offer_outcome::OfferOutcome;
pub use system_message_acker::SystemMessageAcker;
pub use system_message_delivery::SystemMessageDelivery;
pub use system_message_envelope::SystemMessageEnvelope;
pub use system_message_receipt::SystemMessageReceipt;
pub use system_message_reply::SystemMessageReply;
