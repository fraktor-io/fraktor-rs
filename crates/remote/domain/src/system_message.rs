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

//! Pure value objects and judgments for reliable Artery system-message delivery
//! (`SystemMessageDelivery.scala:51-76,96-326,351-412`, `Association.scala:584-606`).

mod delivery_phase;
mod delivery_window;
mod receipt_decision;
mod reply_kind;
mod seq_no;

#[cfg(test)]
#[path = "system_message_test.rs"]
mod tests;

pub use delivery_phase::DeliveryPhase;
pub use delivery_window::DeliveryWindow;
pub use receipt_decision::ReceiptDecision;
pub use reply_kind::ReplyKind;
pub use seq_no::SeqNo;
