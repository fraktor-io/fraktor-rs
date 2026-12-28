// SPDX-License-Identifier: Apache-2.0
//! Replays the contracts of `crates/cluster/kernel-domain/specs/interface`,
//! `crates/cluster-sharding/kernel-domain/specs/interface` and
//! `crates/distributed-data/kernel-domain/specs/interface` on the crates.

mod app_version_mbt;
mod coordinator_state_mbt;
mod divergence;
mod entity_state_table_mbt;
mod lww_register_mbt;
mod majority_size_mbt;
mod member_status_mbt;
mod pruning_state_mbt;
mod shard_allocation_mbt;
mod values;
mod version_vector_mbt;
