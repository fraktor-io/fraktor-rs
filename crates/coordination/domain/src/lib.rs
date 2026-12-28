// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Side-effect-free judgments of a lease (#884).
//!
//! This crate depends on no other crate. `fraktor-coordination` reads the settings and applies what
//! this crate decides.

#![no_std]

mod heartbeat_rule;
mod lease_holder;
mod lease_ownership;

pub use heartbeat_rule::heartbeat_interval;
pub use lease_holder::LeaseHolder;
pub use lease_ownership::{can_acquire, holds_lease};
