// SPDX-License-Identifier: Apache-2.0

//! Actor that spawns a child and reports both actor paths (tutorial 1).

use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};

use crate::typed_iot_tutorial::record_event;

/// Actor that spawns `second-actor` on `printit` and records its path.
pub struct PrintMyActorRefActor;

impl PrintMyActorRefActor {
  /// Returns the behavior, appending each line Pekko prints to `log`.
  #[must_use]
  pub fn behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<String> {
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, msg: String| {
      if msg == "printit" {
        let second_ref = ctx.spawn(Behaviors::empty::<String>(), "second-actor");
        record_event(&log, format!("Second: {}", second_ref.path()));
        return Behaviors::same();
      }
      Behaviors::unhandled()
    })
  }
}
