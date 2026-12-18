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

//! The error of a blocking wait for the end of a system is the kernel's (#931
//! S7, #947). With `std`, `ActorSystem::close` answers with it. Without `std`,
//! neither the error nor `close` is offered; the doc tests in `src/lib.rs`
//! check that.

#![cfg(feature = "std")]

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, blocking::TerminationWaitError};

#[test]
fn the_kernel_s_error_names_the_wait_limit() {
  let error = TerminationWaitError::WaitTimedOut;

  assert_eq!(error.to_string(), "the actor system did not terminate within the wait limit");
}

#[test]
fn close_ends_the_system_and_answers_with_the_kernel_s_error_type() {
  let mut system = ActorSystem::new("TerminationWaitPaths", Arc::new(ChannelBoundary::new()));

  let closed: Result<(), TerminationWaitError> = system.close();

  assert_eq!(closed, Ok(()));
  assert!(system.when_terminated().is_completed());
}
