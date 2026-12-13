// SPDX-License-Identifier: Apache-2.0

//! Uses both bundles, so that neither is an unused dependency.

extern crate fraktor_actor as _;
extern crate fraktor_actor_next as _;

use fraktor_actor_kernel::ActorSystem;

use fraktor_actor_kernel::ShardBoundary;
struct Own;

impl ShardBoundary for Own {}

fn main() {
  let _ = ActorSystem::new(Own).with_permit(|_| {});
}
