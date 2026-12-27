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

//! Real-socket 1:1 MBT replay of `remote_framing.qnt` and Artery TCP specs over
//! `TokioTcpListener` and `TokioTcpConnection` loopback sockets (`127.0.0.1:0`).

use std::collections::BTreeMap;
use std::env;
use std::sync::Mutex;
use std::time::Duration;

use fraktor_remote_adaptor_tokio::{
  tcp::{TokioTcpConnection, TokioTcpListener},
  TokioBindConfig, TokioBindConfigError, TokioRemoteClock, TokioTransportError, TokioTransportKind,
};
use fraktor_remote_port::{FrameSinkPort, RemoteClockPort, RemoteFlightRecorderPort, RemoteTransportPort};
use serde_json::Value;
use tokio::time::timeout;

#[derive(Default)]
struct TestRecorder(Mutex<Vec<String>>);
impl RemoteFlightRecorderPort for TestRecorder {
  fn transport_lifecycle(&self, e: &str, d: &str) {
    self.0.lock().expect("lock").push(format!("lifecycle:{e}:{d}"));
  }
  fn handshake(&self, _: &str, _: Option<u64>) {}
  fn quarantine(&self, _: &str, _: u64) {}
  fn compression_table_updated(&self, _: u64, _: u8) {}
  fn transport_error(&self, _: &str, _: &str) {}
}

mod test_frame_decoder;

use test_frame_decoder::TestFrameDecoder;

#[derive(Default)]
struct RecordSink(Vec<(u8, usize)>);
impl FrameSinkPort for RecordSink {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    self.0.push((sid, frame.len()));
  }
}

#[derive(Debug)]
struct Divergence(String, String, String);

fn dilated(base: Duration) -> Duration {
  let raw = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|s| s.parse::<f64>().ok());
  Duration::from_secs_f64(base.as_secs_f64() * raw.filter(|v| v.is_finite() && *v >= 1.0).unwrap_or(1.0))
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
      if a.contains("PrefixBehind") {
        out.push(vec![1, 0]);
      } else if a.contains("BodyBehind") {
        out.push(vec![5, 0, 0, 0, 0xCD]);
      } else if a.contains("CompleteBehind") {
        out.push(vec![2, 0, 0, 0, 0xEE, 0xFF]);
      }
    } else {
      panic!("unsupported trace action `{a}`");
    }
  }
  (out, cancelled)
}

async fn run_loopback(
  cfg: &TokioBindConfig,
  chunks: Vec<Vec<u8>>,
  cancel: bool,
) -> (Result<usize, TokioTransportError>, Vec<(u8, usize)>) {
  let rec = TestRecorder::default();
  let listener = TokioTcpListener::bind(cfg, &rec).await.expect("bind");
  let (addr, c_cfg) = (listener.local_addr(), cfg.clone());
  let writer = tokio::spawn(async move {
    let mut c = TokioTcpConnection::connect(addr, &c_cfg).await.expect("connect");
    for chunk in &chunks {
      c.write(chunk);
      if c.flush_outbound().await.is_err() {
        break;
      }
    }
    assert!(matches!(c.shutdown_write().await, Ok(()) | Err(TokioTransportError::Closed)));
    c.close();
  });
  let limit = dilated(Duration::from_secs(5));
  let mut srv = timeout(limit, listener.accept()).await.expect("accept").expect("accept");
  if cancel {
    srv.close();
  }
  let mut sink = RecordSink::default();
  let mut decoder = TestFrameDecoder::new(cfg.accepted_magic(), cfg.max_frame_size(), cfg.max_large_frame_size());
  let res = timeout(limit, srv.read_frames_into(&mut decoder, &mut sink)).await.expect("read");
  srv.close();
  listener.close(&rec);
  writer.await.expect("writer");
  (res, sink.0)
}

async fn replay_seg(run: &str, seg: &[Value]) -> Result<(), Divergence> {
  let (Some(first), Some(last)) = (seg.first(), seg.last()) else { return Ok(()) };
  let magics = first["connection"]["accepted"]
    .as_array()
    .expect("accepted")
    .iter()
    .map(|v| <[u8; 4]>::try_from(v.as_str().expect("m").as_bytes()).expect("4b"))
    .collect();
  let cfg = TokioBindConfig::new("127.0.0.1", 0).with_accepted_magic(magics).expect("accepted magics");
  let (chunks, cancelled) = wire_chunks(seg);
  let (res, frames) = run_loopback(&cfg, chunks, cancelled).await;
  let action = last["action"].as_str().expect("action").to_owned();
  if cancelled {
    return if res == Err(TokioTransportError::Closed) && frames.is_empty() {
      Ok(())
    } else {
      Err(Divergence(run.into(), action, format!("expected Closed, got {res:?}")))
    };
  }
  let (exp_failed, exp_count) = (
    last["connection"]["phase"]["tag"] == "Failed",
    usize::try_from(last["connection"]["count"].as_u64().expect("count")).expect("usize"),
  );
  let exp_lane = u8::try_from(last["connection"]["lastFrame"]["lane"].as_u64().expect("lane")).expect("u8");
  let exp_decl = usize::try_from(last["connection"]["lastFrame"]["declared"].as_u64().expect("decl")).expect("usize");
  if exp_failed != res.is_err()
    || frames.len() != exp_count
    || (exp_count > 0 && frames.last().copied() != Some((exp_lane, exp_decl)))
  {
    let detail = format!(
      "exp failed={exp_failed} n={exp_count} last=({exp_lane},{exp_decl}); got {res:?} n={} last={:?}",
      frames.len(),
      frames.last()
    );
    return Err(Divergence(run.into(), action, detail));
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

#[tokio::test]
async fn tokio_remote_tcp_replays_positive_runs() {
  let runs: BTreeMap<String, Vec<Value>> =
    serde_json::from_str(include_str!("../../kernel/tests/remote_framing_traces.json")).expect("json");
  for (name, steps) in &runs {
    for seg in segments(steps) {
      replay_seg(name, seg).await.unwrap_or_else(|d| panic!("positive divergence: {} {} {}", d.0, d.1, d.2));
    }
  }
}

#[tokio::test]
async fn tokio_remote_tcp_rejects_negative_control_runs() {
  for (exp_run, exp_action, json) in [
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
  ] {
    let runs: BTreeMap<String, Vec<Value>> = serde_json::from_str(json).expect("json");
    let mut found = None;
    for seg in segments(&runs[exp_run]) {
      if let Err(div) = replay_seg(exp_run, seg).await {
        found = Some(div);
        break;
      }
    }
    let div = found.expect("expected divergence");
    assert_eq!((div.0.as_str(), div.1.as_str()), (exp_run, exp_action));
  }
}

#[tokio::test]
async fn tokio_adaptor_bind_warning_edge_cases_and_clock() {
  assert!([TokioTransportKind::ArteryTcp, TokioTransportKind::ArteryAeronUdp, TokioTransportKind::ClassicNettyTcp]
    .into_iter()
    .all(|k| {
      let c = TokioBindConfig::new("127.0.0.1", 0).with_transport(k);
      c.requires_non_tls_warning() && c.transport() == k
    }));
  assert!([TokioTransportKind::ArteryTlsTcp, TokioTransportKind::ClassicNettySsl]
    .into_iter()
    .all(|k| !TokioBindConfig::new("127.0.0.1", 0).with_transport(k).requires_non_tls_warning()));
  let rec = TestRecorder::default();
  let l = TokioTcpListener::bind(&TokioBindConfig::new("127.0.0.1", 0).with_bind_host(""), &rec).await.expect("bind");
  assert_eq!((l.canonical_host(), l.bind_host(), l.canonical_port()), ("127.0.0.1", "127.0.0.1", l.bind_port()));
  let err = TokioTcpListener::bind(&TokioBindConfig::new("127.0.0.1", l.bind_port()), &rec).await.expect_err("dup");
  assert!(matches!(&err, TokioTransportError::FailedToBind(m) if m.starts_with("Failed to bind TCP")));
  let (addr, limit) = (l.local_addr(), dilated(Duration::from_secs(5)));
  let w = tokio::spawn(async move {
    let mut c = TokioTcpConnection::connect(addr, &TokioBindConfig::new("127.0.0.1", 0)).await.expect("connect");
    c.write(b"WRONPEKK\x02\x00\x00\x00\x00");
    assert!(matches!(c.shutdown_write().await, Ok(()) | Err(TokioTransportError::Closed)));
    c.close();
    assert_eq!(c.shutdown_write().await, Err(TokioTransportError::Closed));
  });
  let mut srv = timeout(limit, l.accept()).await.expect("accept").expect("accept");
  let mut sink = RecordSink::default();
  let mut decoder = TestFrameDecoder::new(
    srv.config().accepted_magic(),
    srv.config().max_frame_size(),
    srv.config().max_large_frame_size(),
  );
  assert_eq!(
    timeout(limit, srv.read_frames_into(&mut decoder, &mut sink)).await.expect("read"),
    Err(TokioTransportError::InvalidMagic)
  );
  assert_eq!(srv.read_frames_into(&mut decoder, &mut sink).await, Err(TokioTransportError::Closed));
  l.close(&rec);
  w.await.expect("writer");
  let ev = rec.0.lock().expect("lock").clone();
  assert!(
    ev.iter().any(|e| e == "lifecycle:non_tls_warning:tcp")
      && ev.iter().any(|e| e.starts_with("lifecycle:transport_bind_failed:Failed to bind TCP"))
      && ev.iter().any(|e| e == "lifecycle:transport_stopped:closed")
  );

  let tls_rec = TestRecorder::default();
  let tls_cfg = TokioBindConfig::new("public.example.test", 25520)
    .with_bind_host("127.0.0.1")
    .with_bind_port(0)
    .with_transport(TokioTransportKind::ArteryTlsTcp);
  let tls = TokioTcpListener::bind(&tls_cfg, &tls_rec).await.expect("bind");
  assert_eq!(
    (tls.canonical_host(), tls.canonical_port(), tls.bind_host()),
    ("public.example.test", 25520, "127.0.0.1")
  );
  tls.close(&tls_rec);
  assert!(!tls_rec.0.lock().expect("lock").iter().any(|e| e.contains("non_tls_warning")));
  let big = TokioBindConfig::new("127.0.0.1", 0).with_frame_limits(524_288, 2 * 1024 * 1024);
  assert_eq!(
    run_loopback(&big, vec![b"PEKK\x02".to_vec(), 262_145i32.to_le_bytes().to_vec(), vec![0xAB; 262_145]], false).await,
    (Ok(1), vec![(2, 262_145)])
  );
  let clock = TokioRemoteClock::new();
  let t0 = clock.now_nanos();
  assert!(clock.now_nanos() >= t0);
}

#[test]
fn refuse_an_empty_list_of_accepted_magics() {
  let refused = TokioBindConfig::new("127.0.0.1", 0).with_accepted_magic(Vec::new());
  assert!(matches!(refused, Err(TokioBindConfigError::EmptyAcceptedMagic)), "{refused:?}");
  assert_eq!(TokioBindConfigError::EmptyAcceptedMagic.to_string(), "accepted tcp-magic list must not be empty");
}

#[test]
fn tokio_bind_config_defaults_and_deduplicates_accepted_protocols() {
  let default_cfg = TokioBindConfig::new("127.0.0.1", 0);
  assert_eq!(default_cfg.accepted_protocols(), &["fraktor".to_owned()]);

  let custom = default_cfg
    .with_accepted_protocols(vec!["pekko".to_owned(), "fraktor".to_owned(), "pekko".to_owned()])
    .expect("accepted protocols");
  assert_eq!(custom.accepted_protocols(), &["pekko".to_owned(), "fraktor".to_owned()]);
}

#[test]
fn refuse_an_empty_list_of_accepted_protocols() {
  let refused = TokioBindConfig::new("127.0.0.1", 0).with_accepted_protocols(Vec::new());
  assert!(matches!(refused, Err(TokioBindConfigError::EmptyAcceptedProtocols)), "{refused:?}");
  assert_eq!(TokioBindConfigError::EmptyAcceptedProtocols.to_string(), "accepted protocol list must not be empty");
}

#[test]
fn refuse_a_blank_accepted_protocol_name() {
  for names in [vec![""], vec!["", "pekko"], vec!["pekko", ""], vec!["pekko", "", "fraktor"]] {
    let names = names.into_iter().map(str::to_owned).collect();
    let refused = TokioBindConfig::new("127.0.0.1", 0).with_accepted_protocols(names);
    assert!(matches!(refused, Err(TokioBindConfigError::BlankAcceptedProtocol)), "{refused:?}");
  }
  assert_eq!(TokioBindConfigError::BlankAcceptedProtocol.to_string(), "accepted protocol name must not be empty");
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
    let config = TokioBindConfig::new("127.0.0.1", 0).with_accepted_protocols(names.clone());
    if names.is_empty() {
      assert_eq!(config, Err(TokioBindConfigError::EmptyAcceptedProtocols));
    } else if names.iter().any(String::is_empty) {
      assert_eq!(config, Err(TokioBindConfigError::BlankAcceptedProtocol), "{names:?}");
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
    let config = TokioBindConfig::new("127.0.0.1", 0).with_accepted_magic(magics.clone());
    if magics.is_empty() {
      assert_eq!(config, Err(TokioBindConfigError::EmptyAcceptedMagic));
    } else {
      assert_eq!(config.expect("magics").accepted_magic(), magics);
    }
  }
}
