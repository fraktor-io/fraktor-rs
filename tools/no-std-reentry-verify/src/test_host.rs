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

//! The execution host the verification links.
//!
//! The bundle fraktor-actor defines the host of a product build, but its
//! stand-in for a build without std has no source of randomness, which an
//! actor system draws its uid from (#1238). This crate defines the host
//! itself instead: without `std` one that does what the stand-in does (catches
//! nothing, names no execution context) and gives each draw of randomness a
//! distinct value from a counter, since the tests need distinct system uids,
//! not unpredictable ones; with `std` the std adaptor's host, as the bundle
//! links it. A test that compares hosts lets the first one name contexts, too
//! (`name_contexts_with`).

#[cfg(feature = "std")]
use fraktor_actor_port::define_execution_host;

/// Names the execution context of its caller, or none.
#[cfg(not(feature = "std"))]
pub type ContextProbe = fn() -> Option<usize>;

/// Lets the host without `std` ask `probe` for the name of the caller's execution context, on
/// every thread of the process. Until then it names none.
#[cfg(not(feature = "std"))]
pub fn name_contexts_with(probe: ContextProbe) {
  *without_std::PROBE.lock() = Some(probe);
}

#[cfg(not(feature = "std"))]
mod without_std {
  use alloc::boxed::Box;
  use core::any::Any;
  use core::sync::atomic::{AtomicU32, Ordering};

  use fraktor_actor_port::{define_execution_host, ExecutionHost};

  static NEXT_DRAW: AtomicU32 = AtomicU32::new(1);

  pub(super) static PROBE: spin::Mutex<Option<super::ContextProbe>> = spin::Mutex::new(None);

  /// The verification's execution host without the standard library.
  pub(super) struct TestExecutionHost;

  impl ExecutionHost for TestExecutionHost {
    fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn Any + Send>> {
      body();
      Ok(())
    }

    fn resume(&self, _payload: Box<dyn Any + Send>) -> ! {
      panic!("a termination callback panicked")
    }

    fn context_id(&self) -> Option<usize> {
      let probe = *PROBE.lock();
      probe.and_then(|probe| probe())
    }

    fn random_u64(&self) -> u64 {
      let draw = u64::from(NEXT_DRAW.fetch_add(1, Ordering::Relaxed));
      draw.wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }
  }

  define_execution_host!(TestExecutionHost);
}

#[cfg(feature = "std")]
define_execution_host!(fraktor_actor_adaptor_std::StdExecutionHost);
