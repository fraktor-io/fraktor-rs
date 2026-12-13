// SPDX-License-Identifier: Apache-2.0

//! Example 2: a system on a boundary of its own first, then one on the
//! standard boundary, then the first again.

#[path = "../observe.rs"]
mod observe;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::ActorSystem;

fn main() {
  let own = ActorSystem::new(observe::OwnBoundary);
  observe::observe("own_first", &own);
  observe::observe("standard_second", &ActorSystem::new(ChannelBoundary::new()));
  observe::observe("own_again", &own);
}
