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

//! Replays the public blocking byte source contract against a scripted reader.

use std::{
  io::{self, ErrorKind, Read},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_stream_adaptor_std::StdBlockingByteSource;
use fraktor_stream_port::{BlockingByteSourcePort, PortIoError};
use serde_json::{json, Value};

#[derive(Clone, Default)]
struct Reader {
  calls: Arc<AtomicUsize>,
  drops: Arc<AtomicUsize>,
}

impl Read for Reader {
  fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
    match self.calls.fetch_add(1, Ordering::Relaxed) {
      | 0 => Err(ErrorKind::Interrupted.into()),
      | 1 => (&b"ab"[..]).read(buffer),
      | 2 => Err(io::Error::new(ErrorKind::PermissionDenied, "denied")),
      | 3 => (&b"c"[..]).read(buffer),
      | _ => Ok(0),
    }
  }
}

impl Drop for Reader {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::Relaxed);
  }
}

fn failure(error: PortIoError) -> String {
  format!("{:?}: {}", error.kind(), error.message())
}

fn replay(fixture: &str) -> Result<(), String> {
  let traces: Value = serde_json::from_str(fixture).unwrap();
  for (run, steps) in traces.as_object().unwrap() {
    let probe = Reader::default();
    let mut source = StdBlockingByteSource::new(probe.clone());
    for (step, row) in steps.as_array().unwrap().iter().enumerate() {
      let mut buffer = *b"...";
      let action = row["action"].as_str().unwrap();
      let result = match action {
        | "init" if step == 0 => "new".to_owned(),
        | "read" => source.read(&mut buffer).map_or_else(failure, |count| count.to_string()),
        | "close" => source.close().map_or_else(failure, |()| "closed".to_owned()),
        | _ => panic!("unexpected {action} at {run} step {step}"),
      };
      let actual = json!({
        "result": result,
        "buffer": String::from_utf8_lossy(&buffer),
        "calls": probe.calls.load(Ordering::Relaxed),
        "drops": probe.drops.load(Ordering::Relaxed),
      });
      if actual != row["s"] {
        return Err(format!("{run} step {step} {action}: expected {}, got {actual}", row["s"]));
      }
    }
  }
  Ok(())
}

#[test]
fn blocking_source_replays_runs() {
  replay(include_str!("std_blocking_byte_source_traces.json")).unwrap();
}

#[test]
fn blocking_source_rejects_mutants() {
  for (fixture, divergence) in [
    (include_str!("std_blocking_byte_source_full_traces.json"), "readTest step 1 read"),
    (include_str!("std_blocking_byte_source_other_traces.json"), "readTest step 2 read"),
    (include_str!("std_blocking_byte_source_retained_traces.json"), "earlyCloseTest step 1 close"),
  ] {
    let error = replay(fixture).unwrap_err();
    assert!(error.starts_with(divergence), "expected {divergence}, got {error}");
  }
}
