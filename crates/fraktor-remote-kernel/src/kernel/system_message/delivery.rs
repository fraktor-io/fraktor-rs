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

//! Sans-IO outbound reliable system-message delivery stage and its offer, callback, and decision state (`SystemMessageDelivery.scala:51-326`).

mod admitted_reply;
mod callback;
mod decision;
mod delivery_value;
mod offer_outcome;

pub use admitted_reply::AdmittedReply;
pub use callback::DeliveryCallback;
pub use decision::DeliveryDecision;
pub use delivery_value::SystemMessageDelivery;
pub use offer_outcome::OfferOutcome;
