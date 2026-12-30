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

//! Sending a stream to typed actors with `ActorSink`.
//!
//! Teaches:
//! - `ActorSink::actor_ref` sends the elements and then one message for the completion or the failure
//! - `ActorSink::actor_ref_with_backpressure` opens with a message of its own and sends the next element
//!   only after an acknowledgement
//! - A stateful actor stops the whole stream by holding an acknowledgement back
//! - The completion does not wait for the last acknowledgement, so the actor must finish its own work
//! - A failure overtakes the elements that the sink still buffers
//!
//! The actors and sinks live in `fraktor_examples::stream_typed_actor_sink_ack`, so this example and its
//! tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`
//! (`#actor-sink-ref` 135-152, `#actor-sink-ref-with-backpressure` 161-187)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_typed_actor_sink_ack`

use std::{
  io::{self, Write},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_examples::{
  run_example,
  stream_support::TypedActorRunner,
  stream_typed_actor_sink_ack::{audit_sink, auditor, row_sink, row_writer, RowEvent},
};
use fraktor_stream_kernel::kernel::{dsl::Source, error::StreamError, materializer::StreamMaterializer};
use fraktor_stream_typed::StreamTypedBundle;

/// The writer waits for the disk after this many rows.
const BATCH: usize = 2;

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn numbered(name: &str, count: u32) -> Vec<String> {
  (1..=count).map(|number| format!("{name}-{number}")).collect()
}

/// `#actor-sink-ref`
fn audit(runner: &mut TypedActorRunner, streams: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let target = runner.spawn(auditor(runner.output()), "auditor")?;
  let entries = Source::from_vec(vec!["login".to_owned(), "logout".to_owned()]);
  entries.run_with(&audit_sink(target), streams).map_err(stream_error)?;
  runner.print(out, "actor-ref")?;

  let target = runner.spawn(auditor(runner.output()), "failing-auditor")?;
  let entries = Source::from_vec_then_fail(vec!["login".to_owned()], StreamError::from_message("connection lost"));
  entries.run_with(&audit_sink(target), streams).map_err(stream_error)?;
  runner.print(out, "actor-ref")
}

/// `#actor-sink-ref-with-backpressure`
fn write_rows(runner: &mut TypedActorRunner, streams: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let section = "with-backpressure";
  let writer = runner.spawn(row_writer(BATCH, runner.output()), "row-writer")?;
  Source::from_vec(numbered("row", 5)).run_with(&row_sink(writer.clone()), streams).map_err(stream_error)?;
  runner.print(out, section)?;
  for _ in 0..2 {
    writeln!(out, "[{section}] the disk is ready")?;
    writer.tell(RowEvent::Stored);
    runner.print(out, section)?;
  }
  Ok(())
}

/// The stream ends while the writer still holds the acknowledgement of the last row back.
fn complete_early(runner: &mut TypedActorRunner, streams: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let section = "completion";
  let writer = runner.spawn(row_writer(BATCH, runner.output()), "completing-row-writer")?;
  Source::from_vec(numbered("row", 2)).run_with(&row_sink(writer.clone()), streams).map_err(stream_error)?;
  runner.print(out, section)?;
  writeln!(out, "[{section}] the disk is ready")?;
  writer.tell(RowEvent::Stored);
  runner.print(out, section)
}

/// The failure overtakes the rows that the sink still buffers, and the writer never sees them.
fn fail_rows(runner: &mut TypedActorRunner, streams: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let writer = runner.spawn(row_writer(BATCH, runner.output()), "failing-row-writer")?;
  let rows = Source::from_vec_then_fail(numbered("row", 3), StreamError::from_message("connection lost"));
  rows.run_with(&row_sink(writer), streams).map_err(stream_error)?;
  runner.print(out, "failure")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut runner = TypedActorRunner::start("ActorSinkAck", Arc::new(ChannelBoundary::new()))?;
  let materializer = StreamTypedBundle::system_materializer(runner.system()).map_err(io::Error::other)?;
  audit(&mut runner, materializer.stream_materializer(), out)?;
  write_rows(&mut runner, materializer.stream_materializer(), out)?;
  complete_early(&mut runner, materializer.stream_materializer(), out)?;
  fail_rows(&mut runner, materializer.stream_materializer(), out)?;
  materializer.shutdown();
  runner.close()
}

fn main() -> io::Result<()> {
  run_example(run)
}
