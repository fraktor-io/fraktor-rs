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

//! Sans-IO reliable delivery supervisor state machine and resend buffer
//! (`Endpoint.scala:236-585`, `AckedDelivery.scala:82-156`).

mod acked_send_buffer;
mod delivery_ack;
mod delivery_effect;
mod delivery_event;
mod delivery_phase;
mod delivery_send;
mod hopeless_association_error;
mod reliable_delivery_supervisor;
mod supervisor_config;

pub use acked_send_buffer::AckedSendBuffer;
pub use delivery_ack::DeliveryAck;
pub use delivery_effect::DeliveryEffect;
pub use delivery_event::DeliveryEvent;
pub use delivery_phase::DeliveryPhase;
pub use delivery_send::DeliverySend;
pub use hopeless_association_error::HopelessAssociationError;
pub use reliable_delivery_supervisor::ReliableDeliverySupervisor;
pub use supervisor_config::SupervisorConfig;
