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
//! `StdTcpConnection` loopback TCP sockets (`127.0.0.1:0`), with structured negative controls.

use std::collections::BTreeMap;
use std::env;
use std::thread;
use std::time::Duration;

use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, StdTcpListener, TcpBindConfig, TcpBindConfigError, TcpTransportError},
  RecordingFlightRecorder, StdRemoteClock, TracingFlightRecorder,
};
use fraktor_remote_port::{FrameSinkPort, RemoteClockPort, RemoteFlightRecorderPort, RemoteTransportPort};
use serde_json::Value;
use tracing_core::dispatcher::{self, Dispatch};
use tracing_core::span::{Attributes, Id, Record};
use tracing_core::{Event, Interest, Metadata, Subscriber};

mod test_frame_decoder;

use test_frame_decoder::TestFrameDecoder;

#[derive(Default)]
struct RecordSink(Vec<(u8, usize)>);
impl FrameSinkPort for RecordSink {
  fn on_frame(&mut self, stream_id: u8, frame: &[u8]) {
    self.0.push((stream_id, frame.len()));
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  run: String,
  action: String,
  detail: String,
}

fn dilated(base: Duration) -> Duration {
  let f = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|s| s.parse::<f64>().ok())
    .filter(|v| v.is_finite() && *v >= 1.0)
    .unwrap_or(1.0);
  Duration::from_secs_f64(base.as_secs_f64() * f)
}

fn wire_chunks(steps: &[Value]) -> (Vec<Vec<u8>>, bool) {
  let (mut out, mut off, mut cancelled) = (Vec::new(), 0usize, false);
  for step in steps {
    let a = step["action"].as_str().expect("action");
    if matches!(a, "init" | "initCustom" | "beginEmit" | "readDuringEmit" | "finishEmit" | "endInput" | "endInputLater")
      || a.starts_with("beginEmitWith(")
      || a.starts_with("finishEmitWith(")
    {
      continue;
    } else if a == "cancelConnection" {
      cancelled = true;
    } else if let Some(r) = a.strip_prefix("readMagic(") {
      let mut it = r.trim_end_matches(')').split(',');
      let n: usize = it.next().expect("n").trim().parse().expect("n");
      let m = it.next().expect("m").trim().trim_matches('"').as_bytes();
      out.push(m[off..off + n].to_vec());
      off += n;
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
      let tail: Option<&[u8]> = if a.contains("PrefixBehind") {
        Some(&[1, 0])
      } else if a.contains("BodyBehind") {
        Some(&[5, 0, 0, 0, 0xCD])
      } else if a.contains("CompleteBehind") {
        Some(&[2, 0, 0, 0, 0xEE, 0xFF])
      } else {
        None
      };
      if let Some(t) = tail {
        out.push(t.to_vec());
      }
    } else {
      panic!("unsupported trace action `{a}`");
    }
  }
  (out, cancelled)
}

fn run_loopback(
  cfg: &TcpBindConfig,
  chunks: Vec<Vec<u8>>,
  cancel: bool,
) -> (Result<usize, TcpTransportError>, Vec<(u8, usize)>) {
  let rec = RecordingFlightRecorder::new();
  let listener = StdTcpListener::bind(cfg, &rec).expect("bind");
  let (addr, c_cfg) = (listener.local_addr(), cfg.clone());
  let w = thread::spawn(move || {
    let mut c = StdTcpConnection::connect(addr, &c_cfg).expect("connect");
    chunks.iter().for_each(|b| c.write(b));
    assert!(matches!(c.shutdown_write(), Ok(()) | Err(TcpTransportError::Closed)));
    c.close();
  });
  let mut srv = listener.accept().expect("accept");
  srv.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let mut sink = RecordSink::default();
  let mut decoder = TestFrameDecoder::new(cfg.accepted_magic(), cfg.max_frame_size(), cfg.max_large_frame_size());
  if cancel {
    srv.close();
  }
  let res = srv.read_frames_into(&mut decoder, &mut sink);
  srv.close();
  listener.close(&rec);
  w.join().expect("join");
  (res, sink.0)
}

fn replay_seg(run: &str, seg: &[Value]) -> Result<(), Divergence> {
  let (Some(first), Some(last)) = (seg.first(), seg.last()) else { return Ok(()) };
  let magics = first["connection"]["accepted"]
    .as_array()
    .expect("accepted")
    .iter()
    .map(|v| <[u8; 4]>::try_from(v.as_str().expect("m").as_bytes()).expect("4b"))
    .collect();
  let cfg = TcpBindConfig::new("127.0.0.1", 0).with_accepted_magic(magics).expect("accepted magics");
  let (chunks, cancelled) = wire_chunks(seg);
  let (res, frames) = run_loopback(&cfg, chunks, cancelled);
  let action = last["action"].as_str().expect("action").to_owned();
  if cancelled {
    return if res == Err(TcpTransportError::Closed) && frames.is_empty() {
      Ok(())
    } else {
      Err(Divergence { run: run.into(), action, detail: format!("expected Closed, got {res:?}") })
    };
  }
  let exp_failed = last["connection"]["phase"]["tag"] == "Failed";
  let exp_count = usize::try_from(last["connection"]["count"].as_u64().expect("count")).expect("usize");
  let exp_lane = u8::try_from(last["connection"]["lastFrame"]["lane"].as_u64().expect("lane")).expect("u8");
  let exp_decl = usize::try_from(last["connection"]["lastFrame"]["declared"].as_u64().expect("decl")).expect("usize");
  let last_ok = exp_count == 0 || frames.last().copied() == Some((exp_lane, exp_decl));
  if exp_failed != res.is_err() || frames.len() != exp_count || !last_ok {
    let detail = format!(
      "exp failed={exp_failed} n={exp_count} last=({exp_lane},{exp_decl}); got {res:?} n={} last={:?}",
      frames.len(),
      frames.last()
    );
    return Err(Divergence { run: run.into(), action, detail });
  }
  Ok(())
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
  let clock = StdRemoteClock::new();
  let t0 = clock.now_nanos();
  assert!(clock.now_nanos() >= t0);
  let runs: BTreeMap<String, Vec<Value>> =
    serde_json::from_str(include_str!("../../kernel/tests/remote_framing_traces.json")).expect("json");
  for (name, steps) in &runs {
    for seg in segments(steps) {
      replay_seg(name, seg).unwrap_or_else(|div| panic!("positive divergence: {div:?}"));
    }
  }
}

#[test]
fn std_remote_tcp_rejects_negative_control_runs() {
  let cases = [
    (
      "bugRouteUnknownStreamTest",
      "beginEmitWith(true, false)",
      include_str!("../../kernel/tests/remote_framing_unknown_stream_traces.json"),
    ),
    (
      "rejectsWrongHeaderTest",
      "readMagic(4, \"WRON\")",
      include_str!("../../kernel/tests/remote_framing_unconfigured_magic_traces.json"),
    ),
    (
      "frameLimitsTest",
      "readLength(List(1, 0, 4, 0))",
      include_str!("../../kernel/tests/remote_framing_large_limit_traces.json"),
    ),
    (
      "bugDiscardCompleteAtEofTest",
      "finishEmitWith(true, false)",
      include_str!("../../kernel/tests/remote_framing_discard_complete_at_eof_traces.json"),
    ),
  ];
  for (exp_run, exp_action, json) in cases {
    let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(json).expect("json");
    let div = segments(&runs[exp_run]).into_iter().find_map(|s| replay_seg(exp_run, s).err()).expect("divergence");
    assert_eq!((div.run.as_str(), div.action.as_str()), (exp_run, exp_action));
  }
}

#[test]
fn adaptor_edge_cases_and_reentrancy() {
  let cfg = TcpBindConfig::new("127.0.0.1", 0);
  let rec = RecordingFlightRecorder::new();
  let l = StdTcpListener::bind(&cfg.clone().with_bind_host(""), &rec).expect("empty bind_host");
  assert_eq!((l.bind_host(), l.canonical_host(), l.canonical_port()), ("127.0.0.1", "127.0.0.1", l.bind_port()));
  let (addr, c_cfg) = (l.local_addr(), cfg.clone());
  let w = thread::spawn(move || {
    let mut c = StdTcpConnection::connect(addr, &c_cfg).expect("connect");
    c.write(b"WRONPEKK\x02\x00\x00\x00\x00");
    assert!(matches!(c.shutdown_write(), Ok(()) | Err(TcpTransportError::Closed)));
    c.close();
    assert_eq!(c.shutdown_write(), Err(TcpTransportError::Closed));
  });
  let mut srv = l.accept().expect("accept");
  srv.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let mut sink = RecordSink::default();
  let mut decoder = TestFrameDecoder::new(cfg.accepted_magic(), cfg.max_frame_size(), cfg.max_large_frame_size());
  assert_eq!(srv.read_frames_into(&mut decoder, &mut sink), Err(TcpTransportError::InvalidMagic));
  assert_eq!(srv.read_frames_into(&mut decoder, &mut sink), Err(TcpTransportError::Closed));
  l.close(&rec);
  w.join().expect("join");
  let big = cfg.with_frame_limits(524_288, 2 * 1024 * 1024);
  let chunks = vec![b"PEKK\x02".to_vec(), 262_145i32.to_le_bytes().to_vec(), vec![0xAB; 262_145]];
  assert_eq!(run_loopback(&big, chunks, false), (Ok(1), vec![(2, 262_145)]));
  struct ReentrantSub;
  impl Subscriber for ReentrantSub {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
      TracingFlightRecorder::new().transport_lifecycle("reentrant", "nested");
      Interest::always()
    }
    fn enabled(&self, _: &Metadata<'_>) -> bool {
      true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
      Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
  }
  dispatcher::with_default(&Dispatch::new(ReentrantSub), || {
    TracingFlightRecorder::new().handshake("pekko://sys@127.0.0.1:25520", None);
  });
}

#[test]
fn refuse_an_empty_list_of_accepted_magics() {
  let refused = TcpBindConfig::new("127.0.0.1", 0).with_accepted_magic(Vec::new());
  assert!(matches!(refused, Err(TcpBindConfigError::EmptyAcceptedMagic)), "{refused:?}");
  assert_eq!(TcpBindConfigError::EmptyAcceptedMagic.to_string(), "accepted tcp-magic list must not be empty");
}

#[test]
fn tcp_bind_config_defaults_and_deduplicates_accepted_protocols() {
  let default_cfg = TcpBindConfig::new("127.0.0.1", 0);
  assert_eq!(default_cfg.accepted_protocols(), &["fraktor".to_owned()]);

  let custom = default_cfg
    .with_accepted_protocols(vec!["pekko".to_owned(), "fraktor".to_owned(), "pekko".to_owned()])
    .expect("accepted protocols");
  assert_eq!(custom.accepted_protocols(), &["pekko".to_owned(), "fraktor".to_owned()]);
}

#[test]
fn refuse_an_empty_list_of_accepted_protocols() {
  let refused = TcpBindConfig::new("127.0.0.1", 0).with_accepted_protocols(Vec::new());
  assert!(matches!(refused, Err(TcpBindConfigError::EmptyAcceptedProtocols)), "{refused:?}");
  assert_eq!(TcpBindConfigError::EmptyAcceptedProtocols.to_string(), "accepted protocol list must not be empty");
}

#[test]
fn refuse_a_blank_accepted_protocol_name() {
  for names in [vec![""], vec!["", "pekko"], vec!["pekko", ""], vec!["pekko", "", "fraktor"]] {
    let names = names.into_iter().map(str::to_owned).collect();
    let refused = TcpBindConfig::new("127.0.0.1", 0).with_accepted_protocols(names);
    assert!(matches!(refused, Err(TcpBindConfigError::BlankAcceptedProtocol)), "{refused:?}");
  }
  assert_eq!(TcpBindConfigError::BlankAcceptedProtocol.to_string(), "accepted protocol name must not be empty");
}

/// Every list of up to three names out of a blank name and two known names.
#[test]
fn every_short_list_of_accepted_protocols_is_kept_in_order_or_refused() {
  let mut lists: Vec<Vec<String>> = vec![Vec::new()];
  let mut from = 0;
  for _ in 0..3 {
    let until = lists.len();
    for index in from..until {
      for name in ["", "pekko", "fraktor"] {
        lists.push([lists[index].clone(), vec![name.to_owned()]].concat());
      }
    }
    from = until;
  }
  assert_eq!(lists.len(), 1 + 3 + 9 + 27);
  for names in lists {
    let config = TcpBindConfig::new("127.0.0.1", 0).with_accepted_protocols(names.clone());
    if names.is_empty() {
      assert_eq!(config, Err(TcpBindConfigError::EmptyAcceptedProtocols));
    } else if names.iter().any(String::is_empty) {
      assert_eq!(config, Err(TcpBindConfigError::BlankAcceptedProtocol), "{names:?}");
    } else {
      let mut expected: Vec<String> = ["pekko", "fraktor"].map(str::to_owned).into();
      expected.retain(|name| names.contains(name));
      expected.sort_by_key(|name| names.iter().position(|given| given == name));
      assert_eq!(config.expect("known names").accepted_protocols(), expected, "{names:?}");
    }
  }
}

/// Every list of up to two magics.
#[test]
fn every_short_list_of_accepted_magics_is_kept_or_refused() {
  let (pekk, akka) = (*b"PEKK", *b"AKKA");
  for magics in [vec![], vec![pekk], vec![akka], vec![pekk, pekk], vec![pekk, akka], vec![akka, pekk], vec![akka, akka]]
  {
    let config = TcpBindConfig::new("127.0.0.1", 0).with_accepted_magic(magics.clone());
    if magics.is_empty() {
      assert_eq!(config, Err(TcpBindConfigError::EmptyAcceptedMagic));
    } else {
      assert_eq!(config.expect("magics").accepted_magic(), magics);
    }
  }
}
