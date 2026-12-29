// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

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
