// SPDX-License-Identifier: Apache-2.0

//! Cooperative single-executor task spawner for Embassy targets.

use alloc::boxed::Box;
use core::{convert::Infallible, future::Future};

use fraktor_actor_port::TaskSpawner;

use crate::EmbassyTaskJoin;

/// Runs each cooperative actor turn in place and yields once so the Embassy
/// executor regains control between actor turns.
///
/// Bare-metal `no_std` single-executor targets have no OS thread pool for
/// offloading blocking work or drops, matching `fraktor-actor-adaptor-wasm`'s
/// `HostTaskSpawner`: `spawn_blocking` executes one bounded `drive_turn` and
/// yields via [`EmbassyTaskJoin::Done`], and `detached_dropper` drops inline.
pub struct EmbassyTaskSpawner;

impl TaskSpawner for EmbassyTaskSpawner {
  type Error = Infallible;
  type Join<T: Send + 'static> = EmbassyTaskJoin<T>;

  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> Self::Join<T> {
    EmbassyTaskJoin::Task(Box::pin(task))
  }

  fn spawn_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Self::Join<T> {
    EmbassyTaskJoin::Done { output: Some(work()), yielded: false }
  }

  fn detached_dropper<T: Send + 'static>(&self) -> impl FnOnce(T) + Send + 'static + use<T> {
    drop
  }
}
