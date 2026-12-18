//! Pure values and rules. Nothing here reads files, runs processes or parses text.
mod change_facts;
mod empty_shards;
mod shard_balance;
mod shard_plan;

pub use change_facts::ChangeFacts;
pub use empty_shards::empty_shards;
pub use shard_balance::{
  balanced_share, effective_shards, is_outlier, max_weight, outlier_count, over_sharded, total_weight, wall_floor,
};
pub use shard_plan::agrees;
