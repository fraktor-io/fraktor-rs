// SPDX-License-Identifier: Apache-2.0
//! Replays the contracts of domain crates that may not have dependencies of their own.

mod app_version_mbt;
mod coordinator_state_mbt;
mod divergence;
mod entity_state_table_mbt;
mod lww_register_mbt;
mod majority_size_mbt;
mod member_status_mbt;
mod persistence_effector_host_mbt;
mod pruning_state_mbt;
mod shard_allocation_mbt;
mod typed_event_subclass_links_mbt;
mod values;
mod version_vector_mbt;
