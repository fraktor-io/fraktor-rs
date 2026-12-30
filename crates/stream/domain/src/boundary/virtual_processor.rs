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

//! The state machine that joins the two sides of `Source.asSubscriber` (`VirtualProcessor`,
//! `StreamLayout.scala:52-453`), without the objects that its states hold.

mod demand_gate;
mod element_arrival;
mod end_arrival;
mod establishment;
mod subscriber_arrival;
mod subscription_arrival;
mod virtual_processor_phase;

#[cfg(test)]
#[path = "virtual_processor_test.rs"]
mod tests;

pub use demand_gate::DemandGate;
pub use element_arrival::ElementArrival;
pub use end_arrival::EndArrival;
pub use establishment::Establishment;
pub use subscriber_arrival::SubscriberArrival;
pub use subscription_arrival::SubscriptionArrival;
pub use virtual_processor_phase::VirtualProcessorPhase;
