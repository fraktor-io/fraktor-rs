// SPDX-License-Identifier: Apache-2.0

//! Defines a host of its own beside the one the bundle links: the binary
//! must not link.

#[path = "../observe.rs"]
mod observe;

// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use fraktor_actor_kernel::ActorSystem;
use fraktor_actor_port::{ExecutionHost, PanicPayload};

use fraktor_actor_port::define_execution_host;
use std::panic;
struct OwnHost;

impl ExecutionHost for OwnHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(7)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

define_execution_host!(OwnHost);

fn main() {
  observe::observe("own_host", &ActorSystem::new(observe::OwnBoundary));
}
