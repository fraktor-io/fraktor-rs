// SPDX-License-Identifier: Apache-2.0
//! End-to-end integration tests for `xtask goal-complete-gate` (#2150).

#[path = "goal_complete_gate/discovery.rs"]
mod discovery;
#[path = "goal_complete_gate/lineage.rs"]
mod lineage;
#[path = "goal_complete_gate/markdown_and_check_docs.rs"]
mod markdown_and_check_docs;
#[path = "goal_complete_gate/status_and_not_built.rs"]
mod status_and_not_built;
#[path = "goal_complete_gate/support.rs"]
mod support;
