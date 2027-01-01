//! Reduced from `cell/activity.rs` before the fix of #3952.
use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::execution_host;

struct CellActivity {
  runner_context: AtomicUsize,
}

impl CellActivity {
  fn enter_frame(&self) -> usize {
    let encoded = execution_host::context_id().map_or(0, |id| id.saturating_add(1));
    let previous = self.runner_context.load(Ordering::Relaxed);
    self.runner_context.store(encoded, Ordering::Release);
    previous
  }

  fn runs_on(&self, context: Option<usize>) -> bool {
    context.is_none_or(|id| self.runner_context.load(Ordering::Acquire) == id.saturating_add(1))
  }
}
