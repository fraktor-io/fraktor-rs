// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::runtime::Handle;

use super::protocol::{ActorInit, Address, Backend, Work, Worker};

struct RactorWorker;

impl Actor for RactorWorker {
  type Arguments = ActorInit;
  type Msg = Work;
  type State = Worker;

  async fn pre_start(&self, _actor: ActorRef<Work>, init: ActorInit) -> Result<Worker, ActorProcessingErr> {
    Ok(Worker::new(init))
  }

  async fn handle(&self, actor: ActorRef<Work>, work: Work, worker: &mut Worker) -> Result<(), ActorProcessingErr> {
    if worker.receive(&work) {
      actor.stop(None);
    }
    Ok(())
  }
}

pub(super) struct Ractor(pub Handle);

impl Backend for Ractor {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    self.0.block_on(async {
      let mut addresses = Vec::with_capacity(actors.len());
      for init in actors {
        let (actor, _task) = Actor::spawn(None, RactorWorker, init).await.expect("spawn Ractor actor");
        addresses.push(Arc::new(move |work| actor.cast(work).expect("Ractor rejected a message")) as Address);
      }
      addresses
    })
  }
}
