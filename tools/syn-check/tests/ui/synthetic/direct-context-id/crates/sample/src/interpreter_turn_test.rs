//! Reduced from `actor_graph_interpreter.rs` before the fix of #3966.
use fraktor_actor_port::execution_context_id;
use portable_atomic::{AtomicUsize, Ordering};

struct ActorShared {
  active_context_id: AtomicUsize,
}

impl ActorShared {
  fn is_same_actor_turn(&self) -> bool {
    let active = self.active_context_id.load(Ordering::Acquire);
    active != 0 && execution_context_id().is_some_and(|id| id.wrapping_add(1) == active)
  }

  fn enter_turn(&self) {
    let encoded = execution_context_id().map_or(0, |id| id.wrapping_add(1));
    self.active_context_id.store(encoded, Ordering::Release);
  }
}
