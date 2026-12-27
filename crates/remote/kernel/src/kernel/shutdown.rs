// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Artery outbound idle stream shutdown and coordinated transport shutdown
//! (`Association.scala:640-760`, `ArteryTransport.scala:643-705`), and the actor that orders the
//! shutdown of remoting within the actor system (`RemoteActorRefProvider.scala:67-108`).

mod artery_transport_shutdown;
mod idle_shutdown_settings;
mod outbound_idle_association;
mod outbound_stream_state;
mod remote_shutdown_handle;
mod remoting_terminator;
mod remoting_terminator_internals;
mod transport_shutdown_phase;

pub use artery_transport_shutdown::ArteryTransportShutdown;
pub use idle_shutdown_settings::IdleShutdownSettings;
pub use outbound_idle_association::OutboundIdleAssociation;
pub use outbound_stream_state::OutboundStreamState;
pub use remote_shutdown_handle::RemoteShutdownHandle;
pub use remoting_terminator::RemotingTerminator;
pub use remoting_terminator_internals::RemotingTerminatorInternals;
pub use transport_shutdown_phase::TransportShutdownPhase;
