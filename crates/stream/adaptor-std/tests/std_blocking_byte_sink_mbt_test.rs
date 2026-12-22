// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the standard byte sink contract through the public stream port.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use fraktor_stream_adaptor_std::StdBlockingByteSink;
use fraktor_stream_port::BlockingByteSinkPort;
use serde::Deserialize;

#[derive(Default)]
struct Log {
  events: Vec<String>,
  fail_write: bool,
  fail_flush: bool,
}

struct Writer(Arc<Mutex<Log>>);

impl Write for Writer {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    let Some(&byte) = bytes.first() else { return Ok(0) };
    let mut log = self.0.lock().unwrap();
    if log.fail_write && byte == b'b' {
      log.events.push("writeError".into());
      return Err(io::Error::new(io::ErrorKind::PermissionDenied, "write denied"));
    }
    log.events.push(char::from(byte).to_string());
    Ok(1)
  }

  fn flush(&mut self) -> io::Result<()> {
    let mut log = self.0.lock().unwrap();
    if log.fail_flush {
      log.events.push("flushError".into());
      return Err(io::Error::other("flush failed"));
    }
    log.events.push("flush".into());
    Ok(())
  }
}

impl Drop for Writer {
  fn drop(&mut self) {
    self.0.lock().unwrap().events.push("drop".into());
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  events: Vec<String>,
  closed: bool,
  outcome: String,
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn replay(trace: &[Row]) -> Result<(), Divergence> {
  let log = Arc::new(Mutex::new(Log::default()));
  let mut sink = StdBlockingByteSink::new(Writer(Arc::clone(&log)));
  for (step, row) in trace.iter().enumerate() {
    {
      let mut plan = log.lock().unwrap();
      plan.fail_write = row.action == "writeFailure";
      plan.fail_flush = matches!(row.action.as_str(), "flushFailure" | "closeFailure");
    }
    let result = match row.action.as_str() {
      | "init" if step == 0 => Ok(()),
      | "writePair" | "writeFailure" => sink.write_all(b"ab"),
      | "flush" | "flushFailure" => sink.flush(),
      | "close" | "closeFailure" => sink.close(),
      | action => panic!("unknown action {action}"),
    };
    let outcome = result.map_or_else(|error| format!("{:?}: {}", error.kind(), error.message()), |()| "Ok".to_owned());
    let closed = Arc::strong_count(&log) == 1;
    let events = &log.lock().unwrap().events;
    for (field, expected, actual) in [
      ("events", format!("{:?}", row.events), format!("{events:?}")),
      ("closed", row.closed.to_string(), closed.to_string()),
      ("outcome", row.outcome.clone(), outcome),
    ] {
      if expected != actual {
        return Err(Divergence { step, action: row.action.clone(), field, expected, actual });
      }
    }
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).unwrap()
}

#[test]
fn replays_standard_writer() {
  let runs = traces(include_str!("std_blocking_byte_sink_traces.json"));
  for name in ["completeWriteTest", "retryFlushTest", "failedCloseTest"] {
    if let Err(diff) = replay(&runs[name]) {
      panic!(
        "{name} step {} {} {} expected {}, got {}",
        diff.step, diff.action, diff.field, diff.expected, diff.actual
      );
    }
  }
}

#[test]
fn rejects_writer_mutants() {
  for (json, run, step, action, field) in [
    (include_str!("std_blocking_byte_sink_short_write_traces.json"), "completeWriteTest", 1, "writePair", "events"),
    (include_str!("std_blocking_byte_sink_skip_flush_traces.json"), "completeWriteTest", 2, "flush", "events"),
    (include_str!("std_blocking_byte_sink_lose_error_traces.json"), "retryFlushTest", 2, "flushFailure", "outcome"),
    (include_str!("std_blocking_byte_sink_retain_writer_traces.json"), "failedCloseTest", 3, "closeFailure", "closed"),
  ] {
    let diff = replay(&traces(json)[run]).expect_err("mutant matched the writer");
    assert_eq!((diff.step, diff.action.as_str(), diff.field), (step, action, field), "{run}: {diff:?}");
  }
}
