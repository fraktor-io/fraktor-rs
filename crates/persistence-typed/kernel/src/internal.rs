// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Internal four-phase host behavior and runtime plumbing for `EventSourcedEffector`.

mod behavior_setup;
mod continuation_behavior;
mod dropped_command;
mod effector_cell;
mod effector_host;
mod effector_phase_state;
mod event_sourced_settings;
mod external_interactions;
mod incarnation_reply;
mod incarnation_reply_forwarder;
mod input;
mod no_op_snapshot_adapter;
mod predicate_state;
mod recovery_tick_event;
mod shared_stash;
mod signal_delivery;
mod signal_guard;
mod snapshot_after_persist;
mod stash_overflow;
mod writer_identity;

pub(crate) use behavior_setup::BehaviorSetup;
pub(crate) use continuation_behavior::{ContinuationBehavior, StoredContinuation};
pub(crate) use dropped_command::DroppedCommand;
pub(crate) use effector_cell::{AdmitOutcome, EffectorCell};
pub(crate) use effector_host::EffectorHost;
pub(crate) use effector_phase_state::{EffectorPhaseState, PersistContinuation};
pub(crate) use event_sourced_settings::EventSourcedSettings;
pub(crate) use external_interactions::{
  ack_replay_batch, apply_and_build_reprs, cancel_replay, delete_events, delete_snapshots, from_snapshot_selection,
  load_snapshot, recovery_bounds, replay_events, request_recovery_permit, return_recovery_permit, save_snapshot,
  start_recovery_timer, try_return_recovery_permit,
};
pub(crate) use incarnation_reply::IncarnationReply;
pub(crate) use incarnation_reply_forwarder::IncarnationReplyForwarder;
pub(crate) use input::Input;
pub(crate) use no_op_snapshot_adapter::NoOpSnapshotAdapter;
pub(crate) use predicate_state::PredicateState;
pub(crate) use recovery_tick_event::RecoveryTickEvent;
pub(crate) use shared_stash::SharedStash;
pub(crate) use signal_delivery::{deliver_config_signal, deliver_config_signal_logged, deliver_failed_write_signal};
pub(crate) use signal_guard::SignalGuard;
pub(crate) use snapshot_after_persist::SnapshotAfterPersist;
pub(crate) use stash_overflow::{drop_input, handle_typed_stash_overflow, DEFAULT_STASH_CAPACITY};
pub(crate) use writer_identity::WriterIdentity;
