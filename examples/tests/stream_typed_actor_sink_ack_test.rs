// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the sinks and the actors of the `stream_typed_actor_sink_ack` example.

use fraktor_examples::{
  stream_typed_actor_sink_ack::{audit_sink, auditor, row_sink, row_writer, Accepted, AuditEvent, RowEvent},
  stream_typed_actor_source_backpressure::{every_reading, SensorEvent},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::{AbruptStageTerminationError, StreamError},
};

use crate::typed_stream_kit::{settle, texts, with_streams, LIMIT};

#[test]
fn the_auditor_receives_the_entries_and_the_completion() {
  with_streams("AuditCompletes", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let target = kit.spawn(auditor(output.actor_ref().clone()));
    let entries = Source::from_vec(texts(&["login", "logout"]));
    entries.run_with(&audit_sink(target.clone()), materializer.stream_materializer()).expect("the stream runs");

    let lines = texts(&["entry: login", "entry: logout", "completed"]);
    assert_eq!(output.receive_messages_within(3, LIMIT), lines);
    output.expect_terminated_within(&target, LIMIT);
  });
}

#[test]
fn the_auditor_receives_the_failure() {
  with_streams("AuditFails", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let target = kit.spawn(auditor(output.actor_ref().clone()));
    let entries = Source::from_vec_then_fail(texts(&["login"]), StreamError::from_message("connection lost"));
    entries.run_with(&audit_sink(target), materializer.stream_materializer()).expect("the stream runs");

    let lines = texts(&["entry: login", "failed: connection lost"]);
    assert_eq!(output.receive_messages_within(2, LIMIT), lines);
  });
}

#[test]
fn a_materializer_that_shuts_down_fails_both_sinks() {
  with_streams("SinkAbrupt", |kit, materializer| {
    let audits = kit.create_test_probe::<AuditEvent>();
    let rows = kit.create_test_probe::<RowEvent>();
    let streams = materializer.stream_materializer();
    Source::maybe().run_with(&audit_sink(audits.actor_ref().clone()), streams).expect("the stream runs");
    Source::maybe().run_with(&row_sink(rows.actor_ref().clone()), streams).expect("the stream runs");
    assert!(matches!(rows.receive_message_within(LIMIT), RowEvent::Opened(_)));

    materializer.shutdown();

    let AuditEvent::Failed(error) = audits.receive_message_within(LIMIT) else {
      panic!("the auditor learns about the end");
    };
    assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error:?}");
    let RowEvent::Failed(error) = rows.receive_message_within(LIMIT) else {
      panic!("the writer learns about the end");
    };
    assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error:?}");
  });
}

#[test]
fn a_row_follows_only_after_the_acknowledgement() {
  with_streams("RowAck", |kit, materializer| {
    let writer = kit.create_test_probe::<RowEvent>();
    let rows = Source::from_vec(texts(&["a", "b"]));
    rows.run_with(&row_sink(writer.actor_ref().clone()), materializer.stream_materializer()).expect("the stream runs");

    let RowEvent::Opened(mut ack_to) = writer.receive_message_within(LIMIT) else {
      panic!("the stream opens first");
    };
    for expected in ["a", "b"] {
      writer.expect_no_message();
      ack_to.tell(Accepted);
      let RowEvent::Row(next, row) = writer.receive_message_within(LIMIT) else {
        panic!("a row follows the acknowledgement");
      };
      assert_eq!(row, expected);
      ack_to = next;
    }
    ack_to.tell(Accepted);
    assert!(matches!(writer.receive_message_within(LIMIT), RowEvent::Completed));
  });
}

#[test]
fn the_writer_stops_the_stream_until_the_disk_is_ready() {
  for (count, size) in [(1_usize, 1_usize), (4, 2), (5, 2), (7, 3), (2, 3)] {
    with_streams("RowBatches", |kit, materializer| {
      let output = kit.create_test_probe::<String>();
      let writer = kit.spawn(row_writer(size, output.actor_ref().clone()));
      let rows = Source::from_vec((1..=count).map(|number| number.to_string()).collect());
      rows.run_with(&row_sink(writer.clone()), materializer.stream_materializer()).expect("the stream runs");
      assert_eq!(output.receive_message_within(LIMIT), "opened");

      for number in 1..=count {
        assert_eq!(output.receive_message_within(LIMIT), format!("row {number}"));
        if number % size == 0 {
          assert_eq!(output.receive_message_within(LIMIT), "batch is full, waiting for the disk");
          output.expect_no_message();
          writer.tell(RowEvent::Stored);
          assert_eq!(output.receive_message_within(LIMIT), format!("{number} rows are stored"));
        }
      }

      assert_eq!(output.receive_message_within(LIMIT), format!("completed with {count} rows stored"));
      output.expect_terminated_within(&writer, LIMIT);
    });
  }
}

#[test]
fn a_failure_drops_the_rows_that_are_not_stored() {
  with_streams("RowFailure", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let writer = kit.spawn(row_writer(2, output.actor_ref().clone()));
    let rows = Flow::from_function(|number: i32| number.to_string());
    let source = every_reading(8).via(rows).to(row_sink(writer.clone()));
    let sensor = source.run(materializer.stream_materializer()).expect("the stream runs");
    (1..=3).for_each(|number| sensor.tell(SensorEvent::Reading(number)));
    settle(materializer);
    writer.tell(RowEvent::Stored);
    settle(materializer);

    sensor.tell(SensorEvent::Broken(StreamError::from_message("connection lost")));

    let lines = output.receive_messages_within(7, LIMIT);
    assert_eq!(
      lines[4..],
      texts(&["2 rows are stored", "row 3", "failed with 2 rows stored and 1 dropped: connection lost"])
    );
  });
}

#[test]
fn a_writer_that_stops_cancels_the_stream() {
  with_streams("RowWriterStops", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let writer = kit.spawn(row_writer(2, output.actor_ref().clone()));
    let rows = Flow::from_function(|number: i32| number.to_string());
    let source = every_reading(8).via(rows).to(row_sink(writer.clone()));
    let sensor = source.run(materializer.stream_materializer()).expect("the stream runs");
    assert_eq!(output.receive_message_within(LIMIT), "opened");

    kit.stop(&writer);

    output.expect_terminated_within(&sensor, LIMIT);
  });
}
