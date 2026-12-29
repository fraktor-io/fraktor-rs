// SPDX-License-Identifier: Apache-2.0

//! Quint MBT replay suite for `fraktor-config-kernel` (#1013, #1018, #1020, #3101, #3631,
//! #3632, #3636, #3649, #3668) and `fraktor-config-domain` (#1017, #1019).

mod config_copied_object_mbt_test;
mod config_force_overrides_mbt_test;
mod config_include_cycle_mbt_test;
mod config_include_mbt_test;
mod config_inert_include_mbt_test;
mod config_resolution_mbt_test;
mod config_whole_concat_mbt_test;
mod copied_reading_mbt_test;
mod covered_object_mbt_test;
mod include_budget_mbt_test;
mod list_index_probe_mbt_test;
mod mbt_support_test;
