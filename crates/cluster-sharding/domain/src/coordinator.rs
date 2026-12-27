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

//! The state of the shard coordinator (`ShardCoordinator.scala:479-561`).

mod coordinator_domain_event;
mod coordinator_state;
mod coordinator_state_error;
mod region_shards;

pub use coordinator_domain_event::CoordinatorDomainEvent;
pub use coordinator_state::CoordinatorState;
pub use coordinator_state_error::CoordinatorStateError;
pub use region_shards::RegionShards;
