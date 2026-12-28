// SPDX-License-Identifier: Apache-2.0

//! Shared behavior and protocol for the typed receive-timeout example.

mod timeout_command;
mod timeout_event;

use std::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

pub use timeout_command::TimeoutCommand;
pub use timeout_event::TimeoutEvent;

/// Typed actor that sets an initial receive timeout in `Behaviors::setup`, updates it on
/// [`TimeoutCommand::Hello`], resets it on [`TimeoutCommand::Ping`], and cancels it on
/// [`TimeoutCommand::Cancel`] or [`TimeoutCommand::IdleTimeout`].
pub fn timeout_actor(
  observer: ActorRef<TimeoutEvent>,
  initial_timeout: Duration,
  updated_timeout: Duration,
) -> Behavior<TimeoutCommand> {
  Behaviors::setup(move |ctx| {
    ctx.set_receive_timeout(initial_timeout, TimeoutCommand::IdleTimeout);
    observer.tell(TimeoutEvent::Setup(initial_timeout));
    let observer = observer.clone();
    Behaviors::receive(move |ctx, command| {
      match command {
        | TimeoutCommand::Hello => {
          ctx.set_receive_timeout(updated_timeout, TimeoutCommand::IdleTimeout);
          observer.tell(TimeoutEvent::ReceivedHello(updated_timeout));
        },
        | TimeoutCommand::Ping => {
          observer.tell(TimeoutEvent::ReceivedPing);
        },
        | TimeoutCommand::Cancel => {
          ctx.cancel_receive_timeout();
          observer.tell(TimeoutEvent::TimeoutCancelled);
        },
        | TimeoutCommand::IdleTimeout => {
          ctx.cancel_receive_timeout();
          observer.tell(TimeoutEvent::IdleTimeoutFired);
        },
      }
      Behaviors::same()
    })
  })
}
