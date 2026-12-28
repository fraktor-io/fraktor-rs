// SPDX-License-Identifier: Apache-2.0
//! Replays the contracts of `crates/cluster/domain/specs/interface` and
//! `crates/distributed-data/domain/specs/interface` on the crates.

mod app_version_mbt;
mod divergence;
mod lww_register_mbt;
mod majority_size_mbt;
mod member_status_mbt;
mod pruning_state_mbt;
mod values;
mod version_vector_mbt;
