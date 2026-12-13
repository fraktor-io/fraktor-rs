//! Pure values and rules. Nothing here reads files, runs processes or parses text.
mod change_facts;
mod empty_shards;
mod shard_plan;

pub use change_facts::ChangeFacts;
pub use empty_shards::empty_shards;
pub use shard_plan::agrees;
