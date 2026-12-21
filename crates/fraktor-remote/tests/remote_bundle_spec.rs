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

//! Real-socket integration smoke tests for the `fraktor-remote` bundle crate.

use std::env;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{tcp::TcpTransportError, RecordingFlightRecorder};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  association::{AssociationRegistry, HandshakeInboundOutcome},
  control::{HandshakeReq, UniqueAddress},
  handshake::HandshakeSettings,
};
use fraktor_remote_port::{FrameSinkPort, RemoteClockPort, RemoteTimerPort, RemoteTransportPort, TimerKey};

#[derive(Default)]
struct CollectSink(Vec<(u8, Vec<u8>)>);
impl FrameSinkPort for CollectSink {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    self.0.push((sid, frame.to_vec()));
  }
}

fn dilated(base: Duration) -> Duration {
  let raw = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|s| s.parse::<f64>().ok());
  Duration::from_secs_f64(base.as_secs_f64() * raw.filter(|v| v.is_finite() && *v >= 1.0).unwrap_or(1.0))
}

#[test]
fn std_remote_bundle_wires_settings_and_real_loopback_socket() {
  let cfg = StdRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::from_tcp_magic_strings(&["CUST", "PEKK"]));
  let rec = RecordingFlightRecorder::new();
  let listener = StdRemoteBundle::bind(&cfg, &rec).expect("bind");
  let addr = listener.local_addr();
  let w = thread::spawn(move || {
    let mut c = StdRemoteBundle::connect(addr, &cfg).expect("connect");
    c.write(&[b"CUST\x02".as_slice(), &4i32.to_le_bytes(), b"ping"].concat());
    assert!(matches!(c.shutdown_write(), Ok(()) | Err(TcpTransportError::Closed)));
    c.close();
  });
  let mut srv = listener.accept().expect("accept");
  srv.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let mut sink = CollectSink::default();
  assert_eq!((srv.read_frames_into(&mut sink).expect("read"), sink.0), (1, vec![(2, b"ping".to_vec())]));
  srv.close();
  listener.close(&rec);
  w.join().expect("join");
  let (clock, mut timer) = (StdRemoteBundle::clock(), StdRemoteBundle::timer());
  let t0 = clock.now_nanos();
  timer.schedule_once(TimerKey::HandshakeTimeout, Duration::ZERO);
  assert!(timer.poll_due(Instant::now()) == vec![TimerKey::HandshakeTimeout] && clock.now_nanos() >= t0);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn tokio_remote_bundle_wires_settings_and_real_loopback_socket() {
  use fraktor_remote::TokioRemoteBundle;
  use fraktor_remote_adaptor_tokio::TokioTransportError;
  use tokio::time::{timeout, Instant as TokioInstant};
  let cfg = TokioRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::from_tcp_magic_strings(&["CUST", "PEKK"]));
  let rec = RecordingFlightRecorder::new();
  let listener = TokioRemoteBundle::bind(&cfg, &rec).await.expect("bind");
  let (addr, limit) = (listener.local_addr(), dilated(Duration::from_secs(5)));
  let w = tokio::spawn(async move {
    let mut c = TokioRemoteBundle::connect(addr, &cfg).await.expect("connect");
    c.write(&[b"CUST\x02".as_slice(), &4i32.to_le_bytes(), b"pong"].concat());
    assert!(matches!(c.shutdown_write().await, Ok(()) | Err(TokioTransportError::Closed)));
    c.close();
  });
  let mut srv = timeout(limit, listener.accept()).await.expect("accept").expect("accept");
  let mut sink = CollectSink::default();
  assert_eq!(
    (timeout(limit, srv.read_frames_into(&mut sink)).await.expect("read").expect("read"), sink.0),
    (1, vec![(2, b"pong".to_vec())])
  );
  srv.close();
  listener.close(&rec);
  w.await.expect("join");
  let (clock, mut timer) = (TokioRemoteBundle::clock(), TokioRemoteBundle::timer());
  let t0 = clock.now_nanos();
  timer.schedule_once(TimerKey::HandshakeTimeout, Duration::ZERO);
  assert!(timer.poll_due(TokioInstant::now()) == vec![TimerKey::HandshakeTimeout] && clock.now_nanos() >= t0);
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
  loop {
    let byte = (value & 0x7F) as u8;
    value >>= 7;
    if value == 0 {
      out.push(byte);
      break;
    }
    out.push(byte | 0x80);
  }
}

fn push_len_delimited(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
  out.push(tag);
  push_varint(out, bytes.len() as u64);
  out.extend_from_slice(bytes);
}

fn encode_address_proto(protocol: &str, system: &str, host: &str, port: u16) -> Vec<u8> {
  let mut out = Vec::new();
  push_len_delimited(&mut out, 0x0A, protocol.as_bytes());
  push_len_delimited(&mut out, 0x12, system.as_bytes());
  push_len_delimited(&mut out, 0x1A, host.as_bytes());
  out.push(0x20);
  push_varint(&mut out, u64::from(port));
  out
}

fn decode_unique_address(protocol: &str, system: &str, host: &str, port: u16, uid: u64) -> UniqueAddress {
  let addr = encode_address_proto(protocol, system, host, port);
  let mut out = Vec::new();
  push_len_delimited(&mut out, 0x0A, &addr);
  out.push(0x10);
  push_varint(&mut out, uid);
  UniqueAddress::decode(&out).expect("valid UniqueAddress protobuf")
}

fn decode_handshake_req(from_proto: &str, to_proto: &str, port: u16, uid: u64) -> HandshakeReq {
  let from = decode_unique_address(from_proto, "peer", "127.0.0.1", 2551, uid);
  let to = UniqueAddress::decode_address(&encode_address_proto(to_proto, "local", "127.0.0.1", port))
    .expect("valid Address protobuf");
  HandshakeReq::new(from, to)
}

fn handshake_settings() -> HandshakeSettings {
  HandshakeSettings {
    timeout: Duration::from_secs(5),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(1),
    liveness_probe_interval: None,
  }
}

fn assert_std_policy_over_loopback(settings: &ArterySettings, expected_protocols: &[&str]) {
  let cfg = StdRemoteBundle::bind_config("127.0.0.1", 0, settings);
  let expected_owned: Vec<String> = expected_protocols.iter().map(|s| (*s).to_owned()).collect();
  assert_eq!(cfg.accepted_protocols(), expected_owned.as_slice());

  let rec = RecordingFlightRecorder::new();
  let listener = StdRemoteBundle::bind(&cfg, &rec).expect("bind");
  let addr = listener.local_addr();
  let port = listener.canonical_port();
  let c_cfg = cfg.clone();
  let w = thread::spawn(move || {
    let mut c = StdRemoteBundle::connect(addr, &c_cfg).expect("connect");
    c.write(b"PEKK\x01");
    for (proto, uid) in [("fraktor", 101u64), ("pekko", 102u64), ("akka", 103u64)] {
      let body = decode_handshake_req(proto, proto, port, uid).encode().expect("encode req");
      c.write(&(body.len() as i32).to_le_bytes());
      c.write(&body);
    }
    assert!(matches!(c.shutdown_write(), Ok(()) | Err(TcpTransportError::Closed)));
    c.close();
  });
  let mut srv = listener.accept().expect("accept");
  srv.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let mut sink = CollectSink::default();
  assert_eq!(srv.read_frames_into(&mut sink).expect("read"), 3);
  srv.close();
  listener.close(&rec);
  w.join().expect("join");

  let local = decode_unique_address("fraktor", "local", "127.0.0.1", port, 99);
  let mut registry: AssociationRegistry<()> = StdRemoteBundle::association_registry(local, handshake_settings(), &cfg);
  for (idx, (sid, frame)) in sink.0.into_iter().enumerate() {
    assert_eq!(sid, 1);
    let req = HandshakeReq::decode(&frame).expect("decode HandshakeReq");
    let outcome = registry.receive_handshake_req(&req, idx as u64);
    let want_accept = expected_protocols.contains(&req.to().protocol());
    assert_eq!(
      matches!(outcome, HandshakeInboundOutcome::AcceptedRequest { .. }),
      want_accept,
      "std bundle admission mismatch for protocol {}",
      req.to().protocol()
    );
  }
}

#[test]
fn std_remote_bundle_preserves_and_enforces_accepted_protocols() {
  assert_std_policy_over_loopback(&ArterySettings::default(), &["fraktor"]);
  assert_std_policy_over_loopback(&ArterySettings::default().with_accept_protocol_name_strings(&["pekko"]), &["pekko"]);
  assert_std_policy_over_loopback(
    &ArterySettings::default().with_accept_protocol_name_strings(&["fraktor", "pekko", "fraktor"]),
    &["fraktor", "pekko"],
  );
}

#[cfg(feature = "tokio")]
async fn assert_tokio_policy_over_loopback(settings: &ArterySettings, expected_protocols: &[&str]) {
  use fraktor_remote::TokioRemoteBundle;
  use fraktor_remote_adaptor_tokio::TokioTransportError;
  use tokio::time::timeout;

  let cfg = TokioRemoteBundle::bind_config("127.0.0.1", 0, settings);
  let expected_owned: Vec<String> = expected_protocols.iter().map(|s| (*s).to_owned()).collect();
  assert_eq!(cfg.accepted_protocols(), expected_owned.as_slice());

  let rec = RecordingFlightRecorder::new();
  let listener = TokioRemoteBundle::bind(&cfg, &rec).await.expect("bind");
  let (addr, port, limit) = (listener.local_addr(), listener.canonical_port(), dilated(Duration::from_secs(5)));
  let c_cfg = cfg.clone();
  let w = tokio::spawn(async move {
    let mut c = TokioRemoteBundle::connect(addr, &c_cfg).await.expect("connect");
    c.write(b"PEKK\x01");
    for (proto, uid) in [("fraktor", 201u64), ("pekko", 202u64), ("akka", 203u64)] {
      let body = decode_handshake_req(proto, proto, port, uid).encode().expect("encode req");
      c.write(&(body.len() as i32).to_le_bytes());
      c.write(&body);
    }
    assert!(matches!(c.shutdown_write().await, Ok(()) | Err(TokioTransportError::Closed)));
    c.close();
  });
  let mut srv = timeout(limit, listener.accept()).await.expect("accept").expect("accept");
  let mut sink = CollectSink::default();
  assert_eq!(timeout(limit, srv.read_frames_into(&mut sink)).await.expect("read").expect("read"), 3);
  srv.close();
  listener.close(&rec);
  w.await.expect("join");

  let local = decode_unique_address("fraktor", "local", "127.0.0.1", port, 99);
  let mut registry: AssociationRegistry<()> =
    TokioRemoteBundle::association_registry(local, handshake_settings(), &cfg);
  for (idx, (sid, frame)) in sink.0.into_iter().enumerate() {
    assert_eq!(sid, 1);
    let req = HandshakeReq::decode(&frame).expect("decode HandshakeReq");
    let outcome = registry.receive_handshake_req(&req, idx as u64);
    let want_accept = expected_protocols.contains(&req.to().protocol());
    assert_eq!(
      matches!(outcome, HandshakeInboundOutcome::AcceptedRequest { .. }),
      want_accept,
      "tokio bundle admission mismatch for protocol {}",
      req.to().protocol()
    );
  }
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn tokio_remote_bundle_preserves_and_enforces_accepted_protocols() {
  assert_tokio_policy_over_loopback(&ArterySettings::default(), &["fraktor"]).await;
  assert_tokio_policy_over_loopback(
    &ArterySettings::default().with_accept_protocol_name_strings(&["pekko"]),
    &["pekko"],
  )
  .await;
  assert_tokio_policy_over_loopback(
    &ArterySettings::default().with_accept_protocol_name_strings(&["fraktor", "pekko", "fraktor"]),
    &["fraktor", "pekko"],
  )
  .await;
}
