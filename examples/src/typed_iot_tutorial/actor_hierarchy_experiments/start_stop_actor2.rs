// SPDX-License-Identifier: Apache-2.0

//! Child actor of the start/stop lifecycle experiment (tutorial 1).

use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};

use crate::typed_iot_tutorial::record_event;

/// Child actor that records its start and its `PostStop`.
pub struct StartStopActor2;

impl StartStopActor2 {
  /// Returns the behavior, appending each line Pekko prints to `log`.
  #[must_use]
  pub fn behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<String> {
    Behaviors::setup(move |_ctx: &mut dyn ActorContext<String>| {
      record_event(&log, "second started");
      let on_stop = Arc::clone(&log);
      Behaviors::receive_with_signal(
        |_ctx: &mut dyn ActorContext<String>, _msg: String| Behaviors::unhandled(),
        move |_ctx: &mut dyn ActorContext<String>, signal: &Signal| {
          if matches!(signal, Signal::PostStop) {
            record_event(&on_stop, "second stopped");
          }
          Behaviors::same()
        },
      )
    })
  }
}
