// SPDX-License-Identifier: Apache-2.0

//! Parent actor of the start/stop lifecycle experiment (tutorial 1).

use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};

use super::StartStopActor2;
use crate::typed_iot_tutorial::record_event;

/// Actor that spawns [`StartStopActor2`] as `second` and stops on `stop`.
pub struct StartStopActor1;

impl StartStopActor1 {
  /// Returns the behavior, appending each line Pekko prints to `log`.
  #[must_use]
  pub fn behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<String> {
    Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
      record_event(&log, "first started");
      let _child = ctx.spawn(StartStopActor2::behavior(Arc::clone(&log)), "second");
      let on_stop = Arc::clone(&log);
      Behaviors::receive_with_signal(
        |_ctx: &mut dyn ActorContext<String>, msg: String| {
          if msg == "stop" {
            Behaviors::stopped()
          } else {
            Behaviors::unhandled()
          }
        },
        move |_ctx: &mut dyn ActorContext<String>, signal: &Signal| {
          if matches!(signal, Signal::PostStop) {
            record_event(&on_stop, "first stopped");
          }
          Behaviors::same()
        },
      )
    })
  }
}
