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

//! Sans-IO association registry, handshake lifecycle, and inbound `HandshakeReq`
//! duplication stage (`ArteryTransport.scala`, `Association.scala`, `DuplicateHandshakeReq.scala`).

mod association_registry;
mod duplicate_handshake_stage;
mod handshake_completion;
mod handshake_inbound_outcome;
mod outbound_dispatch;
mod remote_association;
mod routed_handshake_item;
mod routed_send;
mod routed_send_outcome;
mod tick_outcome;

pub use association_registry::AssociationRegistry;
pub use duplicate_handshake_stage::DuplicateHandshakeStage;
pub use handshake_completion::HandshakeCompletion;
pub use handshake_inbound_outcome::HandshakeInboundOutcome;
pub use outbound_dispatch::OutboundDispatch;
pub use remote_association::RemoteAssociation;
pub use routed_handshake_item::RoutedHandshakeItem;
pub use routed_send::RoutedSend;
pub use routed_send_outcome::RoutedSendOutcome;
pub use tick_outcome::TickOutcome;
