// SPDX-License-Identifier: Apache-2.0

//! Classic actor shared unchanged between the `std` and `tokio` adaptor examples.

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

use super::{GreeterCommand, GreeterReply};

/// Classic actor shared unchanged between the `std` and `tokio` adaptor examples.
#[derive(Default)]
pub struct AdaptorGreeterActor {
  hello_count: usize,
  last_hello: String,
}

impl AdaptorGreeterActor {
  /// Creates [`Props`] for spawning a new [`AdaptorGreeterActor`].
  pub fn props() -> Props {
    Props::new(Self::default)
  }
}

impl Actor for AdaptorGreeterActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(command) = message.downcast_ref::<GreeterCommand>() else {
      return Ok(());
    };
    match command {
      | GreeterCommand::RecordHello(name) => {
        self.hello_count += 1;
        self.last_hello = format!("hello, {name}");
      },
      | GreeterCommand::AskGreeting(name) => {
        let sender = ctx.sender();
        let reply = GreeterReply {
          last_hello: self.last_hello.clone(),
          greeting: format!("hello, {name} (seen={})", self.hello_count),
        };
        ctx.tell(&sender, reply);
      },
    }
    Ok(())
  }
}
