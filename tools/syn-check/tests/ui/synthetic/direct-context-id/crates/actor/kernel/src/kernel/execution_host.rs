// The helper above the locks. Line 4 takes the name from the lock record, and line 6 asks the host itself.

pub(crate) fn effective_context_id(boundary: Option<&dyn ShardBoundary>) -> Option<usize> {
  OwnerRecord::caller().or_else(|| OwnerRecord::named(boundary.and_then(|boundary| boundary.reentry_context_id())))
}
fn a_second_way() -> Option<usize> { fraktor_actor_port::execution_context_id() }
