// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sinks that send a stream to an actor, and the stateful actors that receive it.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`
//!   (`#actor-sink-ref` 135-152, `#actor-sink-ref-with-backpressure` 161-187)
//! - `stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala`
//!   (`actorRef` 43-44, `actorRefWithBackpressure` 66-79)
//! - `stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:53-111`

mod accepted;
mod audit_event;
mod row_batch;
mod row_event;

pub use accepted::Accepted;
pub use audit_event::AuditEvent;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink},
  graph_ops::GraphFragment,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_typed_kernel::actor_sink::ActorSink;
use row_batch::RowBatch;
pub use row_event::RowEvent;

use crate::stream_support::StageSink;

/// Sends each element to `auditor` as fast as the stream runs, and then the end of the stream.
///
/// Nothing slows the stream down, so the elements pile up in the mailbox of a slow actor.
#[must_use]
pub fn audit_sink(auditor: ActorRef<AuditEvent>) -> Sink<String, NotUsed> {
  let events = ActorSink::actor_ref(auditor, AuditEvent::Completed, AuditEvent::Failed);
  let sink = Sink::from_graph(GraphFragment::from_stage(StageSink::new(events)));
  Flow::from_function(AuditEvent::Entry).to_mat(sink, Keep::right)
}

/// Sends a row to `writer` only after `writer` answered the previous message with [`Accepted`].
#[must_use]
pub fn row_sink(writer: ActorRef<RowEvent>) -> Sink<String, NotUsed> {
  let events = ActorSink::actor_ref_with_backpressure(
    writer,
    RowEvent::Row,
    RowEvent::Opened,
    Some(Accepted),
    RowEvent::Completed,
    RowEvent::Failed,
  );
  Sink::from_graph(GraphFragment::from_stage(StageSink::new(events)))
}

/// Counts the entries of one stream, reports them to `output`, and stops at the end of the stream.
#[must_use]
pub fn auditor(output: ActorRef<String>) -> Behavior<AuditEvent> {
  Behaviors::setup(move |_ctx| {
    let output = output.clone();
    Behaviors::receive_mut_message(0_usize, move |entries, event| {
      match event {
        | AuditEvent::Entry(text) => {
          *entries += 1;
          output.tell(format!("entry {entries}: {text}"));
          return Behaviors::same();
        },
        | AuditEvent::Completed => output.tell(format!("completed after entry {entries}")),
        | AuditEvent::Failed(error) => output.tell(format!("failed after entry {entries}: {error}")),
      }
      Behaviors::stopped()
    })
  })
}

/// Collects rows into batches of `size` and holds the acknowledgement of a full batch back until
/// [`RowEvent::Stored`] arrives, so that a slow disk stops the stream.
///
/// The stream sends [`RowEvent::Completed`] without waiting for the last acknowledgement, so the writer
/// finishes only when the disk is done as well.
#[must_use]
pub fn row_writer(size: usize, output: ActorRef<String>) -> Behavior<RowEvent> {
  Behaviors::setup(move |_ctx| {
    let output = output.clone();
    Behaviors::receive_mut_message(RowBatch::default(), move |batch, event| write_row(batch, event, size, &output))
  })
}

fn write_row(batch: &mut RowBatch, event: RowEvent, size: usize, output: &ActorRef<String>) -> Behavior<RowEvent> {
  match event {
    | RowEvent::Opened(ack_to) => {
      output.tell("opened".to_owned());
      ack_to.tell(Accepted);
    },
    | RowEvent::Row(ack_to, row) => {
      output.tell(format!("row {row}"));
      if batch.add(ack_to, size) {
        output.tell("batch is full, waiting for the disk".to_owned());
      }
    },
    | RowEvent::Stored => output.tell(format!("{} rows are stored", batch.store())),
    | RowEvent::Completed => batch.complete(),
    | RowEvent::Failed(error) => {
      let (stored, dropped) = batch.counts();
      output.tell(format!("failed with {stored} rows stored and {dropped} dropped: {error}"));
      return Behaviors::stopped();
    },
  }
  if batch.is_finished() {
    output.tell(format!("completed with {} rows stored", batch.store()));
    return Behaviors::stopped();
  }
  Behaviors::same()
}
