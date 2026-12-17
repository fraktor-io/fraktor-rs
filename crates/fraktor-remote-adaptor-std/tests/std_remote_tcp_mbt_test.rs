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

//! Real-socket 1:1 MBT replay of `remote_framing.qnt` over `StdTcpListener` and
//! `StdTcpConnection` loopback TCP sockets (`127.0.0.1:0`), with negative controls.

use std::collections::BTreeMap;
use std::env;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_remote_adaptor_std::{
  RecordingFlightRecorder, StdRemoteClock, StdRemoteTimer, StdTcpConnection, StdTcpListener, TcpBindConfig,
  TcpTransportError, TracingFlightRecorder,
};
use fraktor_remote_port::{
  FrameSinkPort, RemoteClockPort, RemoteFlightRecorderPort, RemoteTimerPort, RemoteTransportPort, TimerKey,
};
use serde_json::Value;

#[derive(Default)]
struct CountSink(usize);
impl FrameSinkPort for CountSink {
  fn on_frame(&mut self, _: u8, _: &[u8]) {
    self.0 += 1;
  }
}

fn dilated(base: Duration) -> Duration {
  let f = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|s| s.parse::<f64>().ok())
    .filter(|v| v.is_finite() && *v >= 1.0)
    .unwrap_or(1.0);
  Duration::from_secs_f64(base.as_secs_f64() * f)
}

fn wire_chunks(steps: &[Value]) -> Vec<Vec<u8>> {
  let (mut out, mut magic_offset) = (Vec::new(), 0usize);
  for step in steps {
    let a = step["action"].as_str().expect("action");
    if let Some(r) = a.strip_prefix("readMagic(") {
      let mut it = r.trim_end_matches(')').split(',');
      let n: usize = it.next().expect("n").trim().parse().expect("n");
      let m = it.next().expect("m").trim().trim_matches('"').as_bytes();
      let next = magic_offset + n;
      out.push(m[magic_offset..next].to_vec());
      magic_offset = next;
    } else if let Some(r) = a.strip_prefix("readStreamId(") {
      out.push(vec![r.trim_end_matches(')').parse().expect("sid")]);
    } else if a.starts_with("readLength(") {
      let b = &a[a.find("List(").expect("list") + 5..a.rfind(')').expect("end") - 1];
      out.push(b.split(',').map(|p| p.trim().parse::<u8>().expect("u8")).collect());
    } else if a.starts_with("readBody(") || a.starts_with("readBodyThen(") {
      let arg = a[a.find('(').expect("open") + 1..a.find([',', ')']).expect("end")].trim();
      let len = match arg {
        | "ordinaryMax" => 262_144,
        | "ordinaryMax + 1" => 262_145,
        | n => n.parse().expect("len"),
      };
      out.push(vec![0xAB; len]);
      if a.contains("PrefixBehind") {
        out.push(vec![1, 0]);
      } else if a.contains("BodyBehind") {
        out.push(vec![5, 0, 0, 0, 0xCD]);
      } else if a.contains("CompleteBehind") {
        out.push(vec![2, 0, 0, 0, 0xEE, 0xFF]);
      }
    }
  }
  out
}

fn replay_seg(seg: &[Value]) -> bool {
  let (Some(first), Some(last)) = (seg.first(), seg.last()) else { return true };
  let magics = first["connection"]["accepted"]
    .as_array()
    .expect("accepted")
    .iter()
    .map(|v| {
      let b = v.as_str().expect("magic").as_bytes();
      [b[0], b[1], b[2], b[3]]
    })
    .collect();
  let cfg = TcpBindConfig::new("127.0.0.1", 0).with_accepted_magic(magics);
  let rec = RecordingFlightRecorder::new();
  let listener = StdTcpListener::bind(&cfg, &rec).expect("bind");
  let (addr, chunks, c_cfg) = (listener.local_addr(), wire_chunks(seg), cfg.clone());
  let w = thread::spawn(move || {
    let mut c = StdTcpConnection::connect(addr, &c_cfg).expect("connect");
    chunks.iter().for_each(|b| c.write(b));
    c.shutdown_write().expect("shutdown_write");
    c.close();
  });
  let mut srv = listener.accept().expect("accept");
  srv.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let mut sink = CountSink::default();
  let res = srv.read_frames_into(&mut sink);
  srv.close();
  listener.close(&rec);
  w.join().expect("join");
  (last["connection"]["phase"]["tag"] == "Failed") == res.is_err()
    && sink.0 == usize::try_from(last["connection"]["count"].as_u64().expect("count")).expect("usize")
}

fn segments(steps: &[Value]) -> Vec<&[Value]> {
  let (mut out, mut start) = (Vec::new(), 0);
  for (i, s) in steps.iter().enumerate() {
    if i > start && matches!(s["action"].as_str(), Some("init" | "initCustom")) {
      out.push(&steps[start..i]);
      start = i;
    }
  }
  if start < steps.len() {
    out.push(&steps[start..]);
  }
  out
}

#[test]
fn std_remote_tcp_replays_positive_runs() {
  let (clock, mut timer) = (StdRemoteClock::new(), StdRemoteTimer::new());
  let t0 = clock.now_nanos();
  timer.schedule_once(TimerKey::HandshakeTimeout, Duration::ZERO);
  assert_eq!(timer.poll_due(Instant::now()), vec![TimerKey::HandshakeTimeout]);
  TracingFlightRecorder::new().handshake("pekko://sys@127.0.0.1:25520", None);
  assert!(clock.now_nanos() >= t0);
  let runs: BTreeMap<String, Vec<Value>> =
    serde_json::from_str(include_str!("../../fraktor-remote-kernel/tests/remote_framing_traces.json")).expect("json");
  for (name, steps) in &runs {
    for seg in segments(steps) {
      if !seg.iter().any(|s| s["action"] == "cancelConnection") {
        assert!(replay_seg(seg), "positive `{name}` diverged");
      }
    }
  }
}

#[test]
fn std_remote_tcp_rejects_negative_control_runs() {
  for (label, json) in [
    ("unknown_stream", include_str!("../../fraktor-remote-kernel/tests/remote_framing_unknown_stream_traces.json")),
    (
      "unconfigured_magic",
      include_str!("../../fraktor-remote-kernel/tests/remote_framing_unconfigured_magic_traces.json"),
    ),
    ("large_limit", include_str!("../../fraktor-remote-kernel/tests/remote_framing_large_limit_traces.json")),
    (
      "discard_complete_at_eof",
      include_str!("../../fraktor-remote-kernel/tests/remote_framing_discard_complete_at_eof_traces.json"),
    ),
  ] {
    let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(json).expect("json");
    assert!(
      runs.values().any(|steps| segments(steps).into_iter().any(|s| !replay_seg(s))),
      "negative `{label}` did not diverge"
    );
  }
}

#[test]
fn second_read_after_fatal_framing_error_fails_closed() {
  let cfg = TcpBindConfig::new("127.0.0.1", 0);
  let rec = RecordingFlightRecorder::new();
  let listener = StdTcpListener::bind(&cfg, &rec).expect("bind");
  let (addr, c_cfg) = (listener.local_addr(), cfg.clone());
  let w = thread::spawn(move || {
    let mut c = StdTcpConnection::connect(addr, &c_cfg).expect("connect");
    c.write(b"WRONPEKK\x02\x00\x00\x00\x00");
    c.shutdown_write().expect("shutdown_write");
    c.close();
  });
  let mut srv = listener.accept().expect("accept");
  srv.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let mut sink = CountSink::default();
  assert_eq!(srv.read_frames_into(&mut sink), Err(TcpTransportError::InvalidMagic));
  assert_eq!(srv.read_frames_into(&mut sink), Err(TcpTransportError::Closed));
  assert_eq!(sink.0, 0);
  listener.close(&rec);
  w.join().expect("join");
}
