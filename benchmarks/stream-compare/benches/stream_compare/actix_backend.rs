// SPDX-License-Identifier: Apache-2.0

use std::{
  sync::mpsc::{channel, Sender},
  thread::{Builder, JoinHandle},
};

use actix::{Actor, ActorContext, ArbiterHandle, Context, StreamHandler, System};
use futures_util::{Stream, StreamExt};
use tokio::sync::mpsc::channel as bounded_channel;
use tokio_stream::wrappers::ReceiverStream;

use super::{
  pipelines::{start, Consumer},
  protocol::{await_reply, Absorb, Backend, Inlet, Tally, Workload, BUFFER},
};

/// An actor that folds the stream it handles and stops with it.
struct Folder<T> {
  tally:  Tally,
  absorb: Absorb<T>,
  done:   Sender<Tally>,
}

impl<T: 'static> Actor for Folder<T> {
  type Context = Context<Self>;
}

impl<T: 'static> StreamHandler<T> for Folder<T> {
  fn handle(&mut self, item: T, _context: &mut Self::Context) {
    self.tally = (self.absorb)(self.tally, item);
  }

  fn finished(&mut self, context: &mut Self::Context) {
    self.done.send(self.tally).expect("tally receiver disappeared");
    context.stop();
  }
}

/// Starts one actor per stream on the arbiter of the calling thread.
struct ActorPerStream(Sender<Tally>);

impl Consumer for ActorPerStream {
  fn consume<T: Send + 'static>(self, stream: impl Stream<Item = T> + Send + 'static, absorb: Absorb<T>) {
    Folder::create(|context| {
      Folder::add_stream(stream, context);
      Folder { tally: Tally::default(), absorb, done: self.0 }
    });
  }
}

/// An Actix system with one arbiter, which runs the actors and the tasks that feed them.
pub(super) struct Actix {
  system:  System,
  arbiter: ArbiterHandle,
  thread:  JoinHandle<()>,
}

impl Actix {
  pub fn new() -> Self {
    let (ready, started) = channel();
    let thread = Builder::new()
      .name("compare-actix".to_owned())
      .spawn(move || {
        let runner = System::new();
        let system = System::current();
        ready.send((system.arbiter().clone(), system)).expect("publish Actix system");
        runner.run().expect("run Actix system");
      })
      .expect("start Actix thread");
    let (arbiter, system) = await_reply(&started, "Actix setup");
    Self { system, arbiter, thread }
  }
}

impl Backend for Actix {
  fn prepare(&mut self, workload: Workload, done: Sender<Tally>) -> Box<dyn Fn()> {
    let arbiter = self.arbiter.clone();
    Box::new(move || {
      let consumer = ActorPerStream(done.clone());
      assert!(arbiter.spawn(async move { start(workload, consumer) }), "the Actix arbiter has stopped");
    })
  }

  fn open(&mut self, count: usize, seen: Sender<u64>, done: Sender<Tally>) -> Vec<Box<dyn Inlet>> {
    let (inlets, streams): (Vec<_>, Vec<_>) = (0..count).map(|_| bounded_channel(BUFFER.into())).unzip();
    let started = self.arbiter.spawn(async move {
      for received in streams {
        let seen = seen.clone();
        let stream = ReceiverStream::new(received).inspect(move |value| {
          seen.send(*value).expect("element receiver disappeared");
        });
        ActorPerStream(done.clone()).consume(stream, Tally::append);
      }
    });
    assert!(started, "the Actix arbiter has stopped");
    inlets.into_iter().map(|inlet| Box::new(inlet) as Box<dyn Inlet>).collect()
  }

  fn shutdown(self: Box<Self>) {
    self.system.stop();
    self.thread.join().expect("join Actix thread");
  }
}
