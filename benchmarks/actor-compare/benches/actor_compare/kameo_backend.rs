// SPDX-License-Identifier: Apache-2.0

use std::{convert::Infallible, sync::Arc};

use kameo::{
  actor::{Actor, ActorRef, Spawn},
  mailbox::unbounded,
  message::{Context, Message},
};

use super::protocol::{ActorInit, Address, Backend, Work, Worker};

impl Actor for Worker {
  type Args = ActorInit;
  type Error = Infallible;

  async fn on_start(init: ActorInit, _actor: ActorRef<Self>) -> Result<Self, Infallible> {
    Ok(Self::new(init))
  }
}

impl Message<Work> for Worker {
  type Reply = ();

  async fn handle(&mut self, work: Work, context: &mut Context<Self, ()>) {
    if self.receive(&work) {
      context.stop();
    }
  }
}

pub(super) struct Kameo;

impl Backend for Kameo {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    actors
      .into_iter()
      .map(|init| {
        let actor = Worker::spawn_with_mailbox(init, unbounded());
        Arc::new(move |work| actor.tell(work).try_send().expect("Kameo rejected a message")) as Address
      })
      .collect()
  }
}
