// SPDX-License-Identifier: Apache-2.0

//! Grants one permit per fixed-delay refill and queues up to two waiters.

mod command;
mod permit;
mod request;

use std::{collections::VecDeque, time::Duration};

use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

pub use command::Command;
pub use permit::Permit;
pub use request::Request;

const MAX_WAITING: usize = 2;

/// Starts a refill timer on the first request and releases waiters in arrival order.
pub fn rate_limiter(refill_every: Duration) -> Behavior<Command> {
  Behaviors::with_timers(move |timers| {
    Behaviors::try_receive_message(move |command| {
      let Command::Acquire(request) = command else {
        return Ok(Behaviors::unhandled());
      };
      timers.start_timer_with_fixed_delay("refill", Command::Refill, refill_every)?;
      grant(request);
      Ok(depleted(VecDeque::new()))
    })
  })
}

fn grant(request: Request) {
  request.reply_to.tell(Permit::Granted(request.id));
}

fn available() -> Behavior<Command> {
  Behaviors::receive_message(|command| match command {
    | Command::Acquire(request) => {
      grant(request);
      depleted(VecDeque::new())
    },
    | Command::Refill => Behaviors::same(),
  })
}

fn depleted(waiting: VecDeque<Request>) -> Behavior<Command> {
  Behaviors::receive_message(move |command| match command {
    | Command::Acquire(request) if waiting.len() == MAX_WAITING => {
      request.reply_to.tell(Permit::QueueFull(request.id));
      Behaviors::same()
    },
    | Command::Acquire(request) => {
      let mut next = waiting.clone();
      next.push_back(request);
      depleted(next)
    },
    | Command::Refill => {
      let mut next = waiting.clone();
      let Some(request) = next.pop_front() else {
        return available();
      };
      grant(request);
      depleted(next)
    },
  })
}
