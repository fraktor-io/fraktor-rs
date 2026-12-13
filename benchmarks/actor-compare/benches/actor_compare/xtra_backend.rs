// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use futures::FutureExt;
use xtra::{spawn_tokio, Actor, Context, Handler, Mailbox};

use super::protocol::{ActorInit, Address, Backend, Work, Worker};

impl Actor for Worker {
  type Stop = ();

  async fn stopped(self) {}
}

impl Handler<Work> for Worker {
  type Return = ();

  async fn handle(&mut self, work: Work, context: &mut Context<Self>) {
    if self.receive(&work) {
      context.stop_all();
    }
  }
}

pub(super) struct Xtra;

impl Backend for Xtra {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    actors
      .into_iter()
      .map(|init| {
        let actor = spawn_tokio(Worker::new(init), Mailbox::unbounded());
        Arc::new(move |work| {
          drop(
            actor
              .send(work)
              .detach()
              .now_or_never()
              .expect("unbounded Xtra send must be ready")
              .expect("Xtra rejected a message"),
          );
        }) as Address
      })
      .collect()
  }
}
