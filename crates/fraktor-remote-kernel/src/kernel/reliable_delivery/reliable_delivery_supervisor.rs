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

//! Sans-IO `ReliableDeliverySupervisor` state machine, its configuration, events, effects, and terminal errors (`Endpoint.scala`).

mod config;
mod effect;
mod event;
mod hopeless_association_error;
mod phase;
mod reliable_delivery_supervisor_value;
mod send;

pub use config::SupervisorConfig;
pub use effect::DeliveryEffect;
pub use event::DeliveryEvent;
pub use hopeless_association_error::HopelessAssociationError;
pub use phase::DeliveryPhase;
pub use reliable_delivery_supervisor_value::ReliableDeliverySupervisor;
pub use send::DeliverySend;
