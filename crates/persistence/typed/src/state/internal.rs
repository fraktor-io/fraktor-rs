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

//! What runs a [`StateSourcedEffector`](super::StateSourcedEffector).

mod ephemeral_states;
mod ephemeral_states_id;
mod pending_write;
mod signal_delivery;
mod state_cell;
mod state_host;
mod state_reply;
mod state_store;
mod store_call;
mod store_failure;
mod store_interactions;

pub(super) use pending_write::PendingWrite;
pub(super) use state_cell::StateCell;
pub(super) use state_host::StateHost;
pub(super) use store_interactions::{begin_write, request_recovery_permit};
