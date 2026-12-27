// SPDX-License-Identifier: Apache-2.0
//! The workloads as `futures` streams over bounded Tokio channels. The Tokio baseline folds them
//! in a task and the Actix baseline in an actor.

use std::future::ready;

use futures_util::{
  stream::{iter, Stream},
  StreamExt,
};
use tokio::{
  select, spawn,
  sync::mpsc::{channel, Sender},
};
use tokio_stream::wrappers::ReceiverStream;

use super::protocol::{
  keep, scale, transform, Absorb, Inlet, Tally, Workload, AGGREGATE_BUFFER, BATCH_MAX, BUFFER, ELEMENTS, PARALLELISM,
};

/// What folds a stream and reports the tally.
pub(super) trait Consumer {
  fn consume<T: Send + 'static>(self, stream: impl Stream<Item = T> + Send + 'static, absorb: Absorb<T>);
}

/// Runs `workload` once. Its tasks run on the Tokio runtime the caller has entered.
pub(super) fn start(workload: Workload, consumer: impl Consumer) {
  let source = iter(0..ELEMENTS);
  match workload {
    | Workload::LinearPipeline => {
      consumer.consume(source.map(scale).filter(|value| ready(keep(value))), Tally::append);
    },
    | Workload::BoundedBackpressure => consumer.consume(behind_boundary(source), Tally::append_slowly),
    | Workload::MapAsync => consumer.consume(source.map(transform).buffered(PARALLELISM.into()), Tally::append),
    | Workload::MapAsyncUnordered => {
      consumer.consume(source.map(transform).buffer_unordered(PARALLELISM.into()), Tally::add);
    },
    | Workload::Batch => consumer.consume(aggregated(source, BATCH_MAX.into()), Tally::merge_slowly),
    | Workload::Conflate => consumer.consume(aggregated(source, u64::MAX), Tally::merge_slowly),
  }
}

/// Runs `upstream` in a task of its own, which waits while `BUFFER` elements are in the channel.
fn behind_boundary<T: Send + 'static>(upstream: impl Stream<Item = T> + Send + 'static) -> ReceiverStream<T> {
  let (elements, received) = channel(BUFFER.into());
  spawn(async move {
    let mut upstream = Box::pin(upstream);
    while let Some(element) = upstream.next().await {
      if elements.send(element).await.is_err() {
        return;
      }
    }
  });
  ReceiverStream::new(received)
}

/// Neither `futures` nor `tokio-stream` has `batch` or `conflate`. This task sends an aggregate as
/// soon as the consumer has room and otherwise adds elements to it, up to `max`.
fn aggregated(upstream: impl Stream<Item = u64> + Send + 'static, max: u64) -> ReceiverStream<Tally> {
  let mut upstream = behind_boundary(upstream);
  let (aggregates, received) = channel(AGGREGATE_BUFFER.into());
  spawn(async move {
    let mut aggregate = Tally::default();
    loop {
      select! {
        biased;
        room = aggregates.reserve(), if aggregate.elements > 0 => {
          let Ok(room) = room else { return };
          room.send(aggregate);
          aggregate = Tally::default();
        },
        element = upstream.next(), if aggregate.elements < max => match element {
          | Some(value) => aggregate = aggregate.add(value),
          | None => break,
        },
      }
    }
    if aggregate.elements > 0 {
      aggregates.send(aggregate).await.expect("the consumer waits for the last aggregate");
    }
  });
  ReceiverStream::new(received)
}

impl Inlet for Sender<u64> {
  fn push(&self, value: u64) {
    self.try_send(value).expect("an idle stream has room for an element");
  }
}
