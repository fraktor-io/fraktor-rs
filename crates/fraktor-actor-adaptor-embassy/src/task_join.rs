// SPDX-License-Identifier: Apache-2.0

//! Join handle returned by [`EmbassyTaskSpawner`](crate::EmbassyTaskSpawner).

use alloc::boxed::Box;
use core::{
  convert::Infallible,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

/// Join future produced by [`EmbassyTaskSpawner`](crate::EmbassyTaskSpawner).
pub enum EmbassyTaskJoin<T> {
  /// Synchronous work that already completed and yields once to the executor.
  Done {
    /// Output produced by the completed closure, taken on readiness.
    output: Option<T>,
    /// Whether this join has already yielded once to the cooperative executor.
    yielded: bool,
  },
  /// Spawned asynchronous task driven inline while this join is polled.
  Task(Pin<Box<dyn Future<Output = T> + Send>>),
}

impl<T> Unpin for EmbassyTaskJoin<T> {}

impl<T> Future for EmbassyTaskJoin<T> {
  type Output = Result<T, Infallible>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    match self.get_mut() {
      | Self::Task(task) => task.as_mut().poll(context).map(Ok),
      | Self::Done { yielded, .. } if !*yielded => {
        *yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
      },
      | Self::Done { output, .. } => Poll::Ready(Ok(output.take().expect("an EmbassyTaskJoin completes once"))),
    }
  }
}
