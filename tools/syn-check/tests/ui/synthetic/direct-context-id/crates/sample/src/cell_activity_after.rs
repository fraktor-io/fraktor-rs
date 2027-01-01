//! Reduced from `cell/activity.rs` and its caller after the fix of #3952.
use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::execution_host::effective_context_id;
use crate::kernel::executor::ShardBoundary;

struct CellActivity {
  runner_context: AtomicUsize,
}

impl CellActivity {
  fn enter_frame(&self, context: Option<usize>) -> usize {
    let encoded = context.map_or(0, |id| id.saturating_add(1));
    let previous = self.runner_context.load(Ordering::Relaxed);
    self.runner_context.store(encoded, Ordering::Release);
    previous
  }

  fn runs_on(&self, context: Option<usize>) -> bool {
    context.is_none_or(|id| self.runner_context.load(Ordering::Acquire) == id.saturating_add(1))
  }
}

fn receive(activity: &CellActivity, boundary: &dyn ShardBoundary) -> bool {
  activity.enter_frame(effective_context_id(Some(boundary)));
  activity.runs_on(effective_context_id(Some(boundary)))
}
