// SPDX-License-Identifier: Apache-2.0

//! Shared graphs of the dynamic stream control example (Pekko `docs/stream/KillSwitchDocSpec.scala`
//! and `docs/stream/HubsDocSpec.scala`).

mod broadcast_hub_graph;
mod merge_hub_graph;
mod publish_subscribe_graph;
mod shared_kill_switch_graph;
mod unique_kill_switch_graph;

pub use broadcast_hub_graph::broadcast_hub_graph;
pub use merge_hub_graph::merge_hub_graph;
pub use publish_subscribe_graph::publish_subscribe_graph;
pub use shared_kill_switch_graph::shared_kill_switch_graph;
pub use unique_kill_switch_graph::unique_kill_switch_graph;
