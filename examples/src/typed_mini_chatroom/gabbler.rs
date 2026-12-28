// SPDX-License-Identifier: Apache-2.0

//! Client that posts one message and stops after seeing it published.

use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

use super::{SessionCommand, SessionEvent};

/// Client that posts `Hello World!` once granted a session and stops after the message is posted.
pub struct Gabbler;

impl Gabbler {
  /// Returns the gabbler behavior, appending each line it would log to `log`.
  #[must_use]
  pub fn behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<SessionEvent> {
    Behaviors::receive_message(move |event| match event {
      | SessionEvent::SessionDenied { reason } => {
        record_line(&log, format!("cannot start chat room session: {reason}"));
        Behaviors::stopped()
      },
      | SessionEvent::SessionGranted { handle } => {
        handle.tell(SessionCommand::PostMessage { message: String::from("Hello World!") });
        Behaviors::same()
      },
      | SessionEvent::MessagePosted { screen_name, message } => {
        record_line(&log, format!("message has been posted by '{screen_name}': {message}"));
        Behaviors::stopped()
      },
    })
  }
}

fn record_line(log: &Arc<Mutex<Vec<String>>>, line: String) {
  if let Ok(mut lines) = log.lock() {
    lines.push(line);
  }
}
