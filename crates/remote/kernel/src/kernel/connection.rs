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

//! The minimal Artery TCP connection: the outbound bytes an association writes and the inbound
//! bytes that reach it (`ArteryTcpTransport.scala:184-192,329-360`).

mod connection_error;
mod control_connection;
mod decoded_message;
mod encode_failure;
mod envelope_encoder;
mod inbound_connection;
mod inbound_event;
mod inbound_message;
mod outbound_connection;
mod own_control_lane;
mod reply_route;

pub use connection_error::ConnectionError;
pub use control_connection::ControlConnection;
pub(crate) use encode_failure::EncodeFailure;
pub(crate) use envelope_encoder::EnvelopeEncoder;
pub use inbound_connection::InboundConnection;
pub use inbound_event::InboundEvent;
pub use inbound_message::InboundMessage;
pub use outbound_connection::OutboundConnection;
pub use own_control_lane::OwnControlLane;
pub use reply_route::ReplyRoute;
