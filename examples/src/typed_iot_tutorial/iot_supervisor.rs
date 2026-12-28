// SPDX-License-Identifier: Apache-2.0

//! Top-level supervisor of the IoT application (tutorial 2).

use std::{
  convert::Infallible,
  sync::{Arc, Mutex},
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};

use super::record_event;

/// Supervisor that logs the start and stop of the IoT application.
pub struct IotSupervisor;

impl IotSupervisor {
  /// Returns the supervisor behavior, appending each line it logs to `log`.
  #[must_use]
  pub fn behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<Infallible> {
    Behaviors::setup(move |ctx: &mut dyn ActorContext<Infallible>| {
      ctx.log().info("IoT Application started");
      record_event(&log, "IoT Application started");
      let on_stop = Arc::clone(&log);
      Behaviors::receive_signal(move |ctx: &mut dyn ActorContext<Infallible>, signal: &Signal| {
        if matches!(signal, Signal::PostStop) {
          ctx.log().info("IoT Application stopped");
          record_event(&on_stop, "IoT Application stopped");
        }
        Behaviors::same()
      })
    })
  }
}
