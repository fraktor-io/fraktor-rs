// SPDX-License-Identifier: Apache-2.0

//! Shared typed guardian behavior reused across the `std` and `tokio` adaptor examples.

mod typed_greeter_command;
mod typed_greeter_reply;

use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
pub use typed_greeter_command::TypedGreeterCommand;
pub use typed_greeter_reply::TypedGreeterReply;

/// Creates the typed guardian behavior reused unchanged across the `std` and `tokio` adaptor examples.
///
/// The guardian records greetings received via [`TypedGreeterCommand::RecordHello`], replies to
/// [`TypedGreeterCommand::AskGreeting`], and returns [`Behaviors::stopped`] so the actor system
/// terminates cleanly once the greeting reply has been sent.
#[must_use]
pub fn typed_adaptor_greeter() -> Behavior<TypedGreeterCommand> {
  greeter(0, String::new())
}

fn greeter(hello_count: usize, last_hello: String) -> Behavior<TypedGreeterCommand> {
  Behaviors::receive_message(move |command| match command {
    | TypedGreeterCommand::RecordHello(name) => greeter(hello_count + 1, format!("hello, {name}")),
    | TypedGreeterCommand::AskGreeting { name, reply_to } => {
      reply_to.tell(TypedGreeterReply {
        last_hello: last_hello.clone(),
        greeting: format!("hello, {name} (seen={hello_count})"),
      });
      Behaviors::stopped()
    },
  })
}
