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

//! The handshake of one association: the outbound control lane, the inbound handshake, and the
//! association's peer UID (`Handshake.scala:81-335`, `Association.scala:289-328`).

mod artery_association;
mod association_state;
mod control_sender;
mod message;
mod outbound_item;
mod outlet;
mod reply;
mod settings;
mod transport_settings;

pub use artery_association::ArteryAssociation;
pub use association_state::AssociationState;
pub use control_sender::ControlSender;
pub use message::HandshakeMessage;
pub use outbound_item::OutboundItem;
pub use outlet::HandshakeOutlet;
pub use reply::HandshakeReply;
pub use settings::HandshakeSettings;
pub use transport_settings::HandshakeTransportSettings;
