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

//! Artery quarantine state machine, UID quarantine registry, inbound quarantine check, and
//! inbound `Quarantined` control message handler
//! (`ArteryTransport.scala:108-229,591-599,961-991`,
//! `Association.scala:289-341,399-411,549-678,1210-1263`, `InboundQuarantineCheck.scala:43-83`).

pub mod association;
pub mod inbound_quarantine_check;
mod inbound_quarantined_handler;
mod quarantined;
mod this_actor_system_quarantined_event;

pub use inbound_quarantined_handler::InboundQuarantinedHandler;
pub use quarantined::Quarantined;
pub use this_actor_system_quarantined_event::ThisActorSystemQuarantinedEvent;
