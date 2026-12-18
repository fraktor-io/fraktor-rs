// SPDX-License-Identifier: Apache-2.0
//! The task spawner of the single host thread.

use std::{
  convert::Infallible,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_actor_port::TaskSpawner;

/// Runs blocking work in place: the host thread has no workers to keep free.
///
/// Its join yields to the host once before it completes, so a driver awaiting
/// it returns control to the host's event loop after every turn.
pub struct HostTaskSpawner;

/// The join of [`HostTaskSpawner`].
pub enum HostTaskJoin<T> {
  /// Work that already ran; `yielded` records the one yield to the host.
  Done { output: Option<T>, yielded: bool },
  /// A spawned task. It runs while its join is polled, so whoever polls the
  /// join (the [`Driver`](crate::Driver)) drives it.
  Task(Pin<Box<dyn Future<Output = T> + Send>>),
}

impl<T> Unpin for HostTaskJoin<T> {}

impl<T> Future for HostTaskJoin<T> {
  type Output = Result<T, Infallible>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    match self.get_mut() {
      | Self::Task(task) => task.as_mut().poll(context).map(Ok),
      | Self::Done { yielded, .. } if !*yielded => {
        *yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
      },
      | Self::Done { output, .. } => Poll::Ready(Ok(output.take().expect("a join completes once"))),
    }
  }
}

impl TaskSpawner for HostTaskSpawner {
  type Error = Infallible;
  type Join<T: Send + 'static> = HostTaskJoin<T>;

  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> Self::Join<T> {
    HostTaskJoin::Task(Box::pin(task))
  }

  fn spawn_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Self::Join<T> {
    HostTaskJoin::Done { output: Some(work()), yielded: false }
  }

  fn detached_dropper<T: Send + 'static>(&self) -> impl FnOnce(T) + Send + 'static + use<T> {
    drop
  }
}
