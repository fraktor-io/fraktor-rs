// SPDX-License-Identifier: Apache-2.0

use std::{
  iter::once,
  num::NonZeroUsize,
  sync::{mpsc::channel, Arc},
  thread::{Builder, JoinHandle},
};

use actix::{Actor, ActorContext, Arbiter, ArbiterHandle, Context, Handler, Message, System};

use super::protocol::{await_reply, ActorInit, Address, Backend, Work, Worker};

impl Message for Work {
  type Result = ();
}

impl Actor for Worker {
  type Context = Context<Self>;
}

impl Handler<Work> for Worker {
  type Result = ();

  fn handle(&mut self, work: Work, context: &mut Self::Context) {
    if self.receive(&work) {
      context.stop();
    }
  }
}

/// An Actix system whose actors are dealt round-robin to its arbiters. Each
/// arbiter is one thread with its own event loop, and an actor stays on the
/// arbiter that started it; the first arbiter is the system's own.
pub(super) struct Actix {
  system:   System,
  arbiters: Vec<ArbiterHandle>,
  thread:   JoinHandle<()>,
}

impl Actix {
  pub fn new(arbiters: NonZeroUsize) -> Self {
    let (ready, started) = channel();
    let thread = Builder::new()
      .name("compare-actix".to_owned())
      .spawn(move || {
        let runner = System::new();
        let extra: Vec<Arbiter> = (1..arbiters.get()).map(|_| Arbiter::new()).collect();
        let system = System::current();
        let handles = once(system.arbiter().clone()).chain(extra.iter().map(Arbiter::handle)).collect();
        ready.send((system, handles)).expect("publish Actix system");
        runner.run().expect("run Actix system");
        for arbiter in extra {
          arbiter.join().expect("join Actix arbiter");
        }
      })
      .expect("start Actix thread");
    let (system, arbiters) = await_reply(&started, "Actix setup");
    Self { system, arbiters, thread }
  }
}

impl Backend for Actix {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    let count = actors.len();
    let mut shares: Vec<Vec<(usize, ActorInit)>> = self.arbiters.iter().map(|_| Vec::new()).collect();
    for (index, init) in actors.into_iter().enumerate() {
      shares[index % self.arbiters.len()].push((index, init));
    }
    let (reply, received) = channel();
    for (arbiter, share) in self.arbiters.iter().zip(shares) {
      let reply = reply.clone();
      assert!(arbiter.spawn(async move {
        let addresses: Vec<(usize, Address)> = share
          .into_iter()
          .map(|(index, init)| {
            let mut context = Context::new();
            context.set_mailbox_capacity(usize::from(init.mailbox_capacity()));
            let actor = context.run(Worker::new(init));
            (index, Arc::new(move |work| actor.try_send(work).expect("Actix rejected a message")) as Address)
          })
          .collect();
        reply.send(addresses).ok().expect("publish Actix actors");
      }));
    }
    let mut addresses: Vec<(usize, Address)> =
      self.arbiters.iter().flat_map(|_| await_reply(&received, "Actix spawn")).collect();
    addresses.sort_unstable_by_key(|(index, _)| *index);
    assert_eq!(addresses.len(), count);
    addresses.into_iter().map(|(_, address)| address).collect()
  }

  fn shutdown(self: Box<Self>) {
    self.system.stop();
    self.thread.join().expect("join Actix thread");
  }
}
