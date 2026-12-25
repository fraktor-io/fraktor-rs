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

//! Pure association incarnation, UID registration, and inbound delivery judgments
//! (`ArteryTransport.scala:107-221,775-800`, `Association.scala:289-330,1184-1204`,
//! `InboundQuarantineCheck.scala:31-55`).

mod association_incarnation;
mod inbound_delivery_decision;
mod incarnation_transition;
mod outbound_message_kind;
mod outbound_send_decision;
mod remote_uid_state;
mod uid_quarantine_status;
mod uid_registration_decision;

#[cfg(test)]
#[path = "association_state_test.rs"]
mod tests;

pub use association_incarnation::AssociationIncarnation;
pub use inbound_delivery_decision::InboundDeliveryDecision;
pub use incarnation_transition::IncarnationTransition;
pub use outbound_message_kind::OutboundMessageKind;
pub use outbound_send_decision::OutboundSendDecision;
pub use remote_uid_state::RemoteUidState;
pub use uid_quarantine_status::UidQuarantineStatus;
pub use uid_registration_decision::UidRegistrationDecision;
