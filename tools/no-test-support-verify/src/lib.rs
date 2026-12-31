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

//! Standalone verification crate for issue #440.
//!
//! Built outside the root workspace so `fraktor-actor` is verified without
//! `test-support` feature unification from `fraktor-testkit`.

#![cfg_attr(not(feature = "std"), no_std)]

// The library names nothing of the bundle, whose features and dependency tree this crate verifies.
extern crate fraktor_actor as _;

use fraktor_actor_kernel::kernel::{
  actor::ActorContext, actor::actor_path::ActorPath, actor::actor_ref::ActorRef, actor::actor_system::WeakActorSystem,
};

/// R1: Verifies that `ActorContext::system`, `WeakActorSystem::dead_letters`,
/// and `WeakActorSystem::resolve_actor_ref` are unconditionally public without
/// the `test-support` feature, including under `--no-default-features` (`no_std`).
pub fn exercise_public_system_api(
  context: &ActorContext<'_>,
  path: &ActorPath,
) -> (WeakActorSystem, ActorRef, ActorRef) {
  let system = context.system();
  let dead_letters = system.dead_letters();
  let resolved = system.resolve_actor_ref(path);
  (system, dead_letters, resolved)
}

/// Without `std`, the blocking wait for the end of a system is not offered,
/// as before #931 S7 (#947, #730): not its error,
///
/// ```compile_fail,E0432
/// use fraktor_actor_kernel::kernel::actor::actor_system::blocking::TerminationWaitError;
/// ```
///
/// and not `ActorSystem::close`.
///
/// ```compile_fail,E0599
/// fn close(system: &mut fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem) {
///   let _ = system.close();
/// }
/// ```
///
/// With `std`, this item and its doc tests are not built;
/// `tests/termination_wait_paths.rs` uses both.
#[cfg(not(feature = "std"))]
pub fn blocking_wait_is_absent_without_std() {}
