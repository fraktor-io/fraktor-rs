// The lock record below `ShardBoundary` asks the linked host.
use fraktor_actor_port::execution_context_id;

impl OwnerRecord {
  pub(crate) fn caller() -> Option<usize> {
    Self::named(execution_context_id())
  }
}
