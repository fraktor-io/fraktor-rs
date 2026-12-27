// SPDX-License-Identifier: Apache-2.0

use std::{future::ready, sync::mpsc::Sender};

use futures_util::{Stream, StreamExt};
use tokio::{runtime::Handle, spawn, sync::mpsc::channel};
use tokio_stream::wrappers::ReceiverStream;

use super::{
  pipelines::{start, Consumer},
  protocol::{Absorb, Backend, Inlet, Tally, Workload, BUFFER},
};

/// Folds a stream in one Tokio task.
struct Task(Sender<Tally>);

impl Consumer for Task {
  fn consume<T: Send + 'static>(self, stream: impl Stream<Item = T> + Send + 'static, absorb: Absorb<T>) {
    spawn(async move {
      let tally = stream.fold(Tally::default(), |tally, item| ready(absorb(tally, item))).await;
      self.0.send(tally).expect("tally receiver disappeared");
    });
  }
}

/// `futures-util` combinators, `tokio-stream` and bounded Tokio channels.
pub(super) struct TokioStreamFutures(pub Handle);

impl Backend for TokioStreamFutures {
  fn prepare(&mut self, workload: Workload, done: Sender<Tally>) -> Box<dyn Fn()> {
    let runtime = self.0.clone();
    Box::new(move || {
      let _entered = runtime.enter();
      start(workload, Task(done.clone()));
    })
  }

  fn open(&mut self, count: usize, seen: Sender<u64>, done: Sender<Tally>) -> Vec<Box<dyn Inlet>> {
    let _entered = self.0.enter();
    (0..count)
      .map(|_| {
        let (elements, received) = channel(BUFFER.into());
        let seen = seen.clone();
        let stream = ReceiverStream::new(received).inspect(move |value| {
          seen.send(*value).expect("element receiver disappeared");
        });
        Task(done.clone()).consume(stream, Tally::append);
        Box::new(elements) as Box<dyn Inlet>
      })
      .collect()
  }
}
