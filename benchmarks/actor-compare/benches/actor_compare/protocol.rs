// SPDX-License-Identifier: Apache-2.0

use std::{
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    mpsc::{Receiver, Sender},
    Arc, Weak,
  },
  time::{Duration, Instant},
};

use criterion::black_box;

pub(super) const TIMEOUT: Duration = Duration::from_secs(30);

type SendWork = dyn Fn(Work) + Send + Sync;
pub(super) type Address = Arc<SendWork>;

pub(super) trait Backend {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address>;

  fn shutdown(self: Box<Self>) {}
}

#[derive(Clone, Debug)]
pub(super) struct ActorInit {
  pub id:      usize,
  pub stopped: Sender<Receipt>,
  pub batch:   Option<Batch>,
}

impl ActorInit {
  pub fn mailbox_capacity(&self) -> u16 {
    if self.batch.is_some() {
      16_384
    } else {
      16
    }
  }
}

#[derive(Clone, Debug)]
pub(super) struct Batch {
  pub size:     usize,
  pub complete: Sender<Tally>,
}

#[derive(Clone, Debug)]
pub(super) enum Work {
  Tell(usize),
  Snapshot(Sender<Tally>),
  Probe(usize, Sender<Receipt>),
  /// Keeps its thread busy for the duration, then replies.
  Busy(Duration, Sender<Receipt>),
  Ping(Rally),
  Pong(Rally),
  Stop,
}

#[derive(Clone, Debug)]
pub(super) struct Rally {
  sequence:  usize,
  rounds:    usize,
  responder: Weak<SendWork>,
  initiator: Weak<SendWork>,
  complete:  Sender<Tally>,
}

impl Rally {
  pub fn start(initiator: &Address, responder: &Address, rounds: usize, complete: Sender<Tally>) {
    responder(Work::Ping(Self {
      sequence: 0,
      rounds,
      responder: Arc::downgrade(responder),
      initiator: Arc::downgrade(initiator),
      complete,
    }));
  }

  fn bounce(&self) {
    let initiator = self.initiator.upgrade().expect("ping initiator disappeared");
    initiator(Work::Pong(self.clone()));
  }

  fn advance(&self, worker: &Worker) {
    if self.sequence + 1 == self.rounds {
      self.complete.send(worker.snapshot()).expect("ping completion receiver disappeared");
    } else {
      let responder = self.responder.upgrade().expect("ping responder disappeared");
      let mut next = self.clone();
      next.sequence += 1;
      responder(Work::Ping(next));
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Tally {
  pub count:    usize,
  pub checksum: usize,
}

#[derive(Debug)]
pub(super) struct Receipt {
  pub id:    usize,
  pub tally: Tally,
}

pub(super) struct Worker {
  init:     ActorInit,
  count:    AtomicUsize,
  checksum: AtomicUsize,
  stopping: AtomicBool,
}

impl Worker {
  pub fn new(init: ActorInit) -> Self {
    Self { init, count: AtomicUsize::new(0), checksum: AtomicUsize::new(0), stopping: AtomicBool::new(false) }
  }

  fn snapshot(&self) -> Tally {
    Tally { count: self.count.swap(0, Relaxed), checksum: self.checksum.swap(0, Relaxed) }
  }

  fn record(&self, value: usize) -> usize {
    let count = self.count.load(Relaxed) + 1;
    self.count.store(count, Relaxed);
    self.checksum.store(self.checksum.load(Relaxed) + value, Relaxed);
    count
  }

  fn receipt(&self) -> Receipt {
    let tally = Tally { count: self.count.load(Relaxed), checksum: self.checksum.load(Relaxed) };
    Receipt { id: self.init.id, tally }
  }

  pub fn receive(&self, work: &Work) -> bool {
    match work {
      | Work::Tell(value) => {
        let count = self.record(*value);
        if let Some(batch) = &self.init.batch {
          if count == batch.size {
            batch.complete.send(self.snapshot()).expect("delivery completion receiver disappeared");
          }
        }
      },
      | Work::Snapshot(reply) => reply.send(self.snapshot()).expect("snapshot receiver disappeared"),
      | Work::Probe(value, reply) => {
        self.record(*value);
        reply.send(self.receipt()).expect("probe receiver disappeared");
      },
      | Work::Busy(duration, reply) => {
        keep_busy(*duration);
        self.record(self.init.id);
        let receipt = Receipt { id: self.init.id, tally: self.snapshot() };
        reply.send(receipt).expect("busy receiver disappeared");
      },
      | Work::Ping(rally) => {
        self.record(rally.sequence);
        rally.bounce();
      },
      | Work::Pong(rally) => {
        self.record(rally.sequence);
        rally.advance(self);
      },
      | Work::Stop => {
        self.stopping.store(true, Relaxed);
        return true;
      },
    }
    false
  }
}

impl Drop for Worker {
  fn drop(&mut self) {
    if *self.stopping.get_mut() {
      drop(self.init.stopped.send(self.receipt()));
    }
  }
}

fn keep_busy(duration: Duration) {
  if duration.is_zero() {
    return;
  }
  let start = Instant::now();
  while start.elapsed() < duration {
    black_box(());
  }
}

pub(super) fn await_reply<T>(receiver: &Receiver<T>, operation: &str) -> T {
  receiver.recv_timeout(TIMEOUT).unwrap_or_else(|error| panic!("{operation}: {error}"))
}
