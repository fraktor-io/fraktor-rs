//! Reduced from `actor_graph_interpreter.rs` after #4064. The fix of #3966 still asked the host first.
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use portable_atomic::{AtomicUsize, Ordering};

struct ActorShared {
  active_context_id: AtomicUsize,
  system: WeakActorSystem,
}

impl ActorShared {
  fn is_same_actor_turn(&self) -> bool {
    let active = self.active_context_id.load(Ordering::Acquire);
    active != 0 && self.system.caller_context_id().is_some_and(|id| id.wrapping_add(1) == active)
  }

  fn enter_turn(&self) {
    let encoded = self.system.caller_context_id().map_or(0, |id| id.wrapping_add(1));
    self.active_context_id.store(encoded, Ordering::Release);
  }
}
