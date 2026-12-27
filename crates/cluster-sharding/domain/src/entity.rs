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

//! The states of an entity in a shard (`Shard.scala:141-287`).

mod ack_targets;
mod entity_state;
mod invalid_entity_transition_error;

pub use ack_targets::AckTargets;
pub use entity_state::EntityState;
pub use invalid_entity_transition_error::InvalidEntityTransitionError;
