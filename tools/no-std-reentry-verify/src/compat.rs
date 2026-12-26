// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Code written before `ShardBoundary::reentry_context_id` existed, kept as
//! it was, still builds: an implementation that does not know the method,
//! one with an inherent method of the same name and another signature, a
//! user's own trait with a method of that name, and calls through
//! `dyn ShardBoundary`. CI checks it for the host and for
//! `thumbv7em-none-eabihf`.
//!
//! The one shape a new method with a default can break is not here, as it
//! does not build: a type without an inherent method of the name that
//! implements both `ShardBoundary` and another trait with a method of the
//! name, called with method syntax while both traits are in scope, is
//! ambiguous (E0034). A fully qualified call, `Tracing::reentry_context_id(&value)`,
//! avoids it.

use alloc::sync::Arc;
use core::time::Duration;

use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, executor::ShardBoundary, message::Envelope};

/// An implementation from before the method, with an inherent method of the
/// same name and another signature.
pub struct OldBoundary;

impl OldBoundary {
  /// The boundary's own meaning of the name, unrelated to the trait.
  pub fn reentry_context_id(&self) -> &'static str {
    "the boundary's own meaning"
  }
}

impl ShardBoundary for OldBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }
}

/// A user's own trait with a method of the same name, implemented for the
/// same type.
pub trait Tracing {
  /// The user's own meaning of the name.
  fn reentry_context_id(&self) -> u32;
}

impl Tracing for OldBoundary {
  fn reentry_context_id(&self) -> u32 {
    42
  }
}

/// Calls through the concrete type, the user's trait and
/// `dyn ShardBoundary` keep their meaning: on the concrete type the
/// inherent method wins, and through `dyn ShardBoundary` the default names
/// no context.
pub fn uses() -> (&'static str, u32, Option<usize>, ActorSystem) {
  let boundary = OldBoundary;
  let own = boundary.reentry_context_id();
  let traced = Tracing::reentry_context_id(&boundary);
  let shared: Arc<dyn ShardBoundary> = Arc::new(OldBoundary);
  let declared = shared.reentry_context_id();
  (own, traced, declared, ActorSystem::new("Compat", shared))
}
