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

//! Delivery ids, the unconfirmed cap, the refused destinations, and redelivery timing of
//! at-least-once delivery (`AtLeastOnceDelivery.scala:263-346`).

mod delivery_window;
mod redelivery_policy;
mod wildcard_selection;

#[cfg(test)]
#[path = "at_least_once_delivery_test.rs"]
mod tests;

pub use delivery_window::DeliveryWindow;
pub use redelivery_policy::RedeliveryPolicy;
pub use wildcard_selection::is_wildcard_selection;
