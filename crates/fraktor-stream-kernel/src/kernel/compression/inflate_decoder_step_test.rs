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

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec::Vec};
use core::sync::atomic::{AtomicUsize, Ordering};
use std::{eprintln, sync::Arc};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::compression::Crc32;
use fraktor_stream_port::{InflateProgress, InflaterPort, PortIoError};
use serde::Deserialize;
use serde_json::{json, Value};

use super::InflateDecoderStep;
use crate::kernel::{
  compression::{InflatePhase, ZipError},
  io::{ByteReader, ParseError, ParseStep, Truncation},
};

struct TestInflater(Arc<AtomicUsize>);

impl InflaterPort for TestInflater {
  fn inflate(&mut self, input: &[u8], output: &mut [u8]) -> Result<InflateProgress, PortIoError> {
    let produced = usize::from(input != b"E");
    output[0] = b'x';
    Ok(InflateProgress { consumed: input.len(), produced, finished: input.is_empty() || input == b"E" })
  }

  fn reset(&mut self) {}

  fn end(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[derive(Deserialize)]
struct Row {
  action: String,
  st:     Value,
}

#[derive(Default)]
struct Events {
  started:   bool,
  output:    usize,
  member:    Vec<u8>,
  closed:    bool,
  deferred:  bool,
  completed: bool,
  failed:    bool,
  rejected:  bool,
  crc_error: bool,
  stopped:   bool,
}

fn parse(decoder: &mut InflateDecoderStep, events: &mut Events, action: &str) -> Option<bool> {
  let mut trailer = [0; 8];
  let bytes: &[u8] = match action {
    | "decHeaderOk" => &[31, 139, 8, 0, 0, 0, 0, 0, 0, 0],
    | "decHeaderCorrupt(1)" => &[0],
    | "decHeaderCorrupt(2)" => &[31, 0],
    | "decInflateChunk" | "decInflateBuffered" => b"D",
    | "decDrainBuffered" => b"",
    | "decInflateEnd" => b"E",
    | "decTrailerOk" => {
      let crc = Crc32::new().update(&events.member).value();
      trailer[..4].copy_from_slice(&crc.to_le_bytes());
      trailer[4..].copy_from_slice(&(events.member.len() as u32).to_le_bytes());
      &trailer
    },
    | "decTrailerCorrupt" => &[255; 4],
    | _ => panic!("unknown action {action}"),
  };
  events.started = true;
  let mut reader = ByteReader::new(ByteString::from_array(bytes, 0, bytes.len()));
  match decoder.parse(&mut reader) {
    | Ok(result) => {
      assert_eq!(reader.remaining_size(), 0, "{action} unconsumed bytes");
      if let Some(chunk) = result.result {
        assert_eq!(chunk.to_vec(), b"x", "{action} chunk");
        events.member.extend(chunk.to_vec());
        events.output += 1;
      }
      if decoder.phase() == InflatePhase::ReadHeaders {
        events.member.clear();
      }
      Some(result.accept_upstream_finish)
    },
    | Err(ParseError::Failed(error)) => {
      events.failed = true;
      match error.downcast_ref::<ZipError>().unwrap().message() {
        | "Not in GZIP format" => events.rejected = true,
        | "Corrupt data (CRC32 checksum error)" => events.crc_error = true,
        | other => panic!("{action} unexpected failure {other}"),
      }
      None
    },
    | Err(ParseError::NeedMoreData) => panic!("{action} unexpectedly needs more data"),
  }
}

fn replay(rows: &[Row]) -> Result<(), (usize, Value)> {
  let ends = Arc::new(AtomicUsize::new(0));
  let mut decoder = InflateDecoderStep::gzip(Box::new(TestInflater(ends.clone())), 2);
  let mut events = Events::default();
  let mut accept = true;
  for (step, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "selectDeflate" => {
        let limit = if rows.iter().any(|r| r.action == "decInflateBuffered") { 1 } else { 2 };
        decoder = InflateDecoderStep::deflate(Box::new(TestInflater(ends.clone())), limit);
        events.started = true;
      },
      | "decStop" => {
        decoder.on_stop();
        events.stopped = true;
      },
      | "decUpstreamFinish" | "decFinishWhileBuffered" | "decFinishOnPull" => {
        events.closed = true;
        events.deferred = decoder.can_work_without_input();
        if !events.deferred {
          events.completed = accept || matches!(decoder.on_truncation(), Truncation::Complete);
          events.failed = !events.completed;
        }
      },
      | action => accept = parse(&mut decoder, &mut events, action).unwrap_or(accept),
    }
    let phase = match decoder.phase() {
      | InflatePhase::ReadHeaders => 0,
      | InflatePhase::Inflating => 1,
      | InflatePhase::ReadTrailer => 2,
    };
    let actual = json!({
      "decPhase": phase, "deflateMode": !decoder.gzip, "decStarted": events.started,
      "decAcceptFinish": accept, "decOutput": events.output,
      "decOutputPending": decoder.can_work_without_input(), "decFinishDeferred": events.deferred,
      "memberOutput": if phase == 0 { 0 } else { decoder.bytes_written },
      "decUpstreamClosed": events.closed, "decCompleted": events.completed, "decFailed": events.failed,
      "headerRejected": events.rejected, "decStopped": events.stopped,
      "decInflaterEnds": ends.load(Ordering::Relaxed), "trailerVerdict": usize::from(events.crc_error),
    });
    if row.st != actual {
      return Err((step, actual));
    }
  }
  Ok(())
}

#[test]
fn inflate_phase_replays() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("../../../tests/io_inflate_traces.json")).unwrap();
  assert_eq!(traces.len(), 9);
  for (name, rows) in traces {
    if let Err((step, actual)) = replay(&rows) {
      panic!("{name} step {step} {} expected {}, observed {actual}", rows[step].action, rows[step].st);
    }
  }
}

#[test]
fn inflate_phase_rejects_skipped_framing() {
  for (fixture, name, action, bad, good) in [
    (
      include_str!("../../../tests/io_inflate_skip_trailer_traces.json"),
      "gzipTruncatedInputFailsTest",
      "decInflateEnd",
      0,
      2,
    ),
    (
      include_str!("../../../tests/io_inflate_skip_next_header_traces.json"),
      "gzipMemberBoundaryTest",
      "decTrailerOk",
      1,
      0,
    ),
  ] {
    let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(fixture).unwrap();
    let rows = &traces[name];
    let (step, actual) = replay(rows).expect_err("skipped gzip framing went undetected");
    assert_eq!(step, 3, "{name} first phase divergence");
    assert_eq!(rows[step].action, action);
    let mut expected = rows[step].st.clone();
    assert_eq!(expected["decPhase"], bad);
    expected["decPhase"] = json!(good);
    assert_eq!(actual, expected);
    eprintln!("{name} step {step} {action} rejected decPhase {bad}, observed {good}");
  }
}
