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

//! What an actor system knows about its leases before it starts.

mod coordination_setup;
mod heartbeat_interval;
mod implementation;
mod lease_config;

pub use coordination_setup::CoordinationSetup;
pub use heartbeat_interval::HeartbeatInterval;
pub(super) use implementation::Implementation;
pub use lease_config::LeaseConfig;
