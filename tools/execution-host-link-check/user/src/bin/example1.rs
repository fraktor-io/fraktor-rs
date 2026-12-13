// SPDX-License-Identifier: Apache-2.0

//! Example 1: a system on a boundary of its own. The binary names neither
//! adaptor-std nor the port.

#[path = "../observe.rs"]
mod observe;

// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use fraktor_actor_kernel::ActorSystem;

fn main() {
  observe::observe("own", &ActorSystem::new(observe::OwnBoundary));
}
