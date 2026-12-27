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
use std::time::Duration;

// The linked boundary symbols of the stream runtime.
use fraktor_actor as _;
use fraktor_remote::StdRemoteBundle;
#[cfg(feature = "tokio")]
use fraktor_remote::TokioRemoteBundle;
use fraktor_remote_adaptor_std::{
  tcp::{StdTcpListener, TcpBindConfig, TcpTransportError},
  RecordingFlightRecorder,
};
#[cfg(feature = "tokio")]
use fraktor_remote_adaptor_tokio::{tcp::TokioTcpListener, TokioBindConfig, TokioTransportError};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  association::{AssociationRegistry, HandshakeInboundOutcome},
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::HandshakeSettings,
};
use fraktor_remote_port::{FrameSinkPort, RemoteClockPort, RemoteTransportPort};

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
  let cfg = StdRemoteBundle::bind_config(
    "127.0.0.1",
    0,
    &ArterySettings::from_tcp_magic_strings(&["CUST", "PEKK"]).expect("valid magics"),
  )
  .expect("bind config");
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
  let mut decoder = StdRemoteBundle::frame_decoder(srv.config());
  assert_eq!((srv.read_frames_into(&mut decoder, &mut sink).expect("read"), sink.0), (1, vec![(2, b"ping".to_vec())]));
  srv.close();
  listener.close(&rec);
  w.join().expect("join");
  let clock = StdRemoteBundle::clock();
  let t0 = clock.now_nanos();
  assert!(clock.now_nanos() >= t0);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn tokio_remote_bundle_wires_settings_and_real_loopback_socket() {
  use fraktor_remote::TokioRemoteBundle;
  use fraktor_remote_adaptor_tokio::TokioTransportError;
  use tokio::time::timeout;
  let cfg = TokioRemoteBundle::bind_config(
    "127.0.0.1",
    0,
    &ArterySettings::from_tcp_magic_strings(&["CUST", "PEKK"]).expect("valid magics"),
  )
  .expect("bind config");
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
  let mut decoder = TokioRemoteBundle::frame_decoder(srv.config());
  assert_eq!(
    (timeout(limit, srv.read_frames_into(&mut decoder, &mut sink)).await.expect("read").expect("read"), sink.0),
    (1, vec![(2, b"pong".to_vec())])
  );
  srv.close();
  listener.close(&rec);
  w.await.expect("join");
  let clock = TokioRemoteBundle::clock();
  let t0 = clock.now_nanos();
  assert!(clock.now_nanos() >= t0);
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
  let cfg = StdRemoteBundle::bind_config("127.0.0.1", 0, settings).expect("bind config");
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
  let mut decoder = StdRemoteBundle::frame_decoder(srv.config());
  assert_eq!(srv.read_frames_into(&mut decoder, &mut sink).expect("read"), 3);
  srv.close();
  listener.close(&rec);
  w.join().expect("join");

  let local = decode_unique_address("fraktor", "local", "127.0.0.1", port, 99);
  let mut registry: AssociationRegistry<()> =
    StdRemoteBundle::association_registry(local, handshake_settings(), &cfg).expect("known protocols");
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

fn encode_framed_stream(stream_id: u8, bodies: &[&[u8]]) -> Vec<u8> {
  let mut bytes = vec![b'P', b'E', b'K', b'K', stream_id];
  for body in bodies {
    bytes.extend_from_slice(&(body.len() as i32).to_le_bytes());
    bytes.extend_from_slice(body);
  }
  bytes
}

#[test]
fn std_remote_bundle_preserves_and_enforces_accepted_protocols() {
  assert_std_policy_over_loopback(&ArterySettings::default(), &["fraktor"]);
  assert_std_policy_over_loopback(
    &ArterySettings::default().with_accept_protocol_name_strings(&["pekko"]).expect("known protocols"),
    &["pekko"],
  );
  assert_std_policy_over_loopback(
    &ArterySettings::default()
      .with_accept_protocol_name_strings(&["fraktor", "pekko", "fraktor"])
      .expect("known protocols"),
    &["fraktor", "pekko"],
  );
}

/// The bind configuration takes any protocol name, but the kernel knows two of them.
#[test]
fn std_remote_bundle_refuses_a_registry_for_an_unsupported_protocol() {
  let config = TcpBindConfig::new("127.0.0.1", 0).with_accepted_protocols(vec!["akka".to_owned()]).expect("a name");
  let local = decode_unique_address("fraktor", "local", "127.0.0.1", 2552, 99);
  let refused = StdRemoteBundle::association_registry::<()>(local, handshake_settings(), &config).err();
  let refused = refused.map(|refusal| refusal.to_string());
  assert_eq!(refused.as_deref(), Some("unsupported actor protocol name [akka]"));
}

fn send_std_and_read(
  listener: &StdTcpListener,
  cfg: &TcpBindConfig,
  wire: Vec<u8>,
  expected_frames: usize,
) -> Vec<(u8, Vec<u8>)> {
  let (addr, c_cfg) = (listener.local_addr(), cfg.clone());
  let w = thread::spawn(move || {
    let mut c = StdRemoteBundle::connect(addr, &c_cfg).expect("connect");
    c.write(&wire);
    assert!(matches!(c.shutdown_write(), Ok(()) | Err(TcpTransportError::Closed)));
    c.close();
  });
  let mut srv = listener.accept().expect("accept");
  srv.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let mut sink = CollectSink::default();
  let mut decoder = StdRemoteBundle::frame_decoder(srv.config());
  assert_eq!(srv.read_frames_into(&mut decoder, &mut sink).expect("read"), expected_frames);
  srv.close();
  w.join().expect("join");
  sink.0
}

#[test]
fn std_remote_bundle_completes_dual_protocol_alias_handshake_and_delivers_payload() {
  let dual =
    ArterySettings::default().with_accept_protocol_name_strings(&["fraktor", "pekko"]).expect("known protocols");
  let cfg_a = StdRemoteBundle::bind_config("127.0.0.1", 0, &dual).expect("bind config");
  let cfg_b = StdRemoteBundle::bind_config("127.0.0.1", 0, &dual).expect("bind config");
  let rec = RecordingFlightRecorder::new();
  let listener_a = StdRemoteBundle::bind(&cfg_a, &rec).expect("bind A");
  let listener_b = StdRemoteBundle::bind(&cfg_b, &rec).expect("bind B");

  let local_a = decode_unique_address("pekko", "peerA", "127.0.0.1", listener_a.canonical_port(), 101);
  let local_b = decode_unique_address("fraktor", "peerB", "127.0.0.1", listener_b.canonical_port(), 202);
  let dialed_b =
    UniqueAddress::decode_address(&encode_address_proto("pekko", "peerB", "127.0.0.1", listener_b.canonical_port()))
      .expect("alias B");
  let mut reg_a: AssociationRegistry<Vec<u8>> =
    StdRemoteBundle::association_registry(local_a.clone(), handshake_settings(), &cfg_a).expect("known protocols");
  let mut reg_b: AssociationRegistry<Vec<u8>> =
    StdRemoteBundle::association_registry(local_b, handshake_settings(), &cfg_b).expect("known protocols");

  let first = reg_a.send(dialed_b.clone(), b"hello-over-alias".to_vec(), 0);
  let req_wire = encode_framed_stream(1, &[&first.handshake_req().expect("req").encode().expect("encode req")]);
  let req_frames = send_std_and_read(&listener_b, &cfg_a, req_wire, 1);
  let req = HandshakeReq::decode(&req_frames[0].1).expect("decode req");
  let reply = match reg_b.receive_handshake_req(&req, 1) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest on B, got {other:?}"),
  };
  assert_eq!(reply.from().address().protocol(), "fraktor");

  let rsp_wire = encode_framed_stream(1, &[&reply.encode().expect("encode rsp")]);
  let rsp_frames = send_std_and_read(&listener_a, &cfg_b, rsp_wire, 1);
  let rsp = HandshakeRsp::decode(&rsp_frames[0].1).expect("decode rsp");
  let flushed = match reg_a.receive_handshake_rsp(&rsp, 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse on A, got {other:?}"),
  };
  assert_eq!(flushed, vec![b"hello-over-alias".to_vec()]);
  assert!(reg_a.association(2).is_none());
  assert!(reg_a.on_tick(Duration::from_secs(10).as_nanos() as u64).timed_out().is_empty());

  let follow_up = reg_a.send(dialed_b, b"follow-up-msg".to_vec(), 3);
  assert!(follow_up.handshake_req().is_none() && follow_up.delivered() == [b"follow-up-msg".to_vec()]);
  let payload_wire = encode_framed_stream(2, &[flushed[0].as_slice(), follow_up.delivered()[0].as_slice()]);
  let data_frames = send_std_and_read(&listener_b, &cfg_a, payload_wire, 2);
  listener_a.close(&rec);
  listener_b.close(&rec);

  let b_assoc = reg_b.association_by_address(local_a.address()).expect("B knows A").id();
  assert_eq!(format!("{:?}", reg_b.evaluate_inbound(b_assoc, local_a.uid())), "Deliver");
  assert_eq!(data_frames, vec![(2, b"hello-over-alias".to_vec()), (2, b"follow-up-msg".to_vec())]);
}

#[test]
fn std_remote_bundle_reuses_established_canonical_association_for_outbound_alias() {
  let fraktor_only = ArterySettings::default();
  let dual =
    ArterySettings::default().with_accept_protocol_name_strings(&["fraktor", "pekko"]).expect("known protocols");
  let cfg_a = StdRemoteBundle::bind_config("127.0.0.1", 0, &fraktor_only).expect("bind config");
  let cfg_b = StdRemoteBundle::bind_config("127.0.0.1", 0, &dual).expect("bind config");
  let rec = RecordingFlightRecorder::new();
  let listener_a = StdRemoteBundle::bind(&cfg_a, &rec).expect("bind A");
  let listener_b = StdRemoteBundle::bind(&cfg_b, &rec).expect("bind B");

  let local_a = decode_unique_address("fraktor", "peerA", "127.0.0.1", listener_a.canonical_port(), 501);
  let local_b = decode_unique_address("fraktor", "peerB", "127.0.0.1", listener_b.canonical_port(), 602);
  let alias_b =
    UniqueAddress::decode_address(&encode_address_proto("pekko", "peerB", "127.0.0.1", listener_b.canonical_port()))
      .expect("alias B");
  let mut reg_a: AssociationRegistry<Vec<u8>> =
    StdRemoteBundle::association_registry(local_a.clone(), handshake_settings(), &cfg_a).expect("known protocols");
  let mut reg_b: AssociationRegistry<Vec<u8>> =
    StdRemoteBundle::association_registry(local_b.clone(), handshake_settings(), &cfg_b).expect("known protocols");

  let first = reg_a.send(local_b.address().clone(), b"canonical-msg".to_vec(), 0);
  let req_wire = encode_framed_stream(1, &[&first.handshake_req().expect("req").encode().expect("encode req")]);
  let req_frames = send_std_and_read(&listener_b, &cfg_a, req_wire, 1);
  let req = HandshakeReq::decode(&req_frames[0].1).expect("decode req");
  let reply = match reg_b.receive_handshake_req(&req, 1) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest on B, got {other:?}"),
  };
  let rsp_wire = encode_framed_stream(1, &[&reply.encode().expect("encode rsp")]);
  let rsp_frames = send_std_and_read(&listener_a, &cfg_b, rsp_wire, 1);
  let rsp = HandshakeRsp::decode(&rsp_frames[0].1).expect("decode rsp");
  let flushed = match reg_a.receive_handshake_rsp(&rsp, 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse on A, got {other:?}"),
  };
  assert_eq!(flushed, vec![b"canonical-msg".to_vec()]);

  let second = reg_a.send(alias_b, b"outbound-alias-msg".to_vec(), 3);
  assert_eq!(second.association_id(), first.association_id());
  assert!(second.handshake_req().is_none() && second.delivered() == [b"outbound-alias-msg".to_vec()]);
  assert!(reg_a.association(2).is_none());
  assert!(reg_a.on_tick(Duration::from_secs(10).as_nanos() as u64).timed_out().is_empty());

  let payload_wire = encode_framed_stream(2, &[flushed[0].as_slice(), second.delivered()[0].as_slice()]);
  let data_frames = send_std_and_read(&listener_b, &cfg_a, payload_wire, 2);
  listener_a.close(&rec);
  listener_b.close(&rec);

  let b_assoc = reg_b.association_by_address(local_a.address()).expect("B knows A").id();
  assert_eq!(format!("{:?}", reg_b.evaluate_inbound(b_assoc, local_a.uid())), "Deliver");
  assert_eq!(data_frames, vec![(2, b"canonical-msg".to_vec()), (2, b"outbound-alias-msg".to_vec())]);
}

#[cfg(feature = "tokio")]
async fn assert_tokio_policy_over_loopback(settings: &ArterySettings, expected_protocols: &[&str]) {
  use fraktor_remote::TokioRemoteBundle;
  use fraktor_remote_adaptor_tokio::TokioTransportError;
  use tokio::time::timeout;

  let cfg = TokioRemoteBundle::bind_config("127.0.0.1", 0, settings).expect("bind config");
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
  let mut decoder = TokioRemoteBundle::frame_decoder(srv.config());
  assert_eq!(timeout(limit, srv.read_frames_into(&mut decoder, &mut sink)).await.expect("read").expect("read"), 3);
  srv.close();
  listener.close(&rec);
  w.await.expect("join");

  let local = decode_unique_address("fraktor", "local", "127.0.0.1", port, 99);
  let mut registry: AssociationRegistry<()> =
    TokioRemoteBundle::association_registry(local, handshake_settings(), &cfg).expect("known protocols");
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
    &ArterySettings::default().with_accept_protocol_name_strings(&["pekko"]).expect("known protocols"),
    &["pekko"],
  )
  .await;
  assert_tokio_policy_over_loopback(
    &ArterySettings::default()
      .with_accept_protocol_name_strings(&["fraktor", "pekko", "fraktor"])
      .expect("known protocols"),
    &["fraktor", "pekko"],
  )
  .await;
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_remote_bundle_refuses_a_registry_for_an_unsupported_protocol() {
  let config = TokioBindConfig::new("127.0.0.1", 0).with_accepted_protocols(vec!["akka".to_owned()]).expect("a name");
  let local = decode_unique_address("fraktor", "local", "127.0.0.1", 2552, 99);
  let refused = TokioRemoteBundle::association_registry::<()>(local, handshake_settings(), &config).err();
  let refused = refused.map(|refusal| refusal.to_string());
  assert_eq!(refused.as_deref(), Some("unsupported actor protocol name [akka]"));
}

#[cfg(feature = "tokio")]
async fn send_tokio_and_read(
  listener: &TokioTcpListener,
  cfg: &TokioBindConfig,
  wire: Vec<u8>,
  expected_frames: usize,
) -> Vec<(u8, Vec<u8>)> {
  use tokio::time::timeout;

  let (addr, c_cfg, limit) = (listener.local_addr(), cfg.clone(), dilated(Duration::from_secs(5)));
  let w = tokio::spawn(async move {
    let mut c = TokioRemoteBundle::connect(addr, &c_cfg).await.expect("connect");
    c.write(&wire);
    assert!(matches!(c.shutdown_write().await, Ok(()) | Err(TokioTransportError::Closed)));
    c.close();
  });
  let mut srv = timeout(limit, listener.accept()).await.expect("accept").expect("accept");
  let mut sink = CollectSink::default();
  let mut decoder = TokioRemoteBundle::frame_decoder(srv.config());
  assert_eq!(
    timeout(limit, srv.read_frames_into(&mut decoder, &mut sink)).await.expect("read").expect("read"),
    expected_frames
  );
  srv.close();
  w.await.expect("join");
  sink.0
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn tokio_remote_bundle_completes_dual_protocol_alias_handshake_and_delivers_payload() {
  let dual =
    ArterySettings::default().with_accept_protocol_name_strings(&["fraktor", "pekko"]).expect("known protocols");
  let cfg_a = TokioRemoteBundle::bind_config("127.0.0.1", 0, &dual).expect("bind config");
  let cfg_b = TokioRemoteBundle::bind_config("127.0.0.1", 0, &dual).expect("bind config");
  let rec = RecordingFlightRecorder::new();
  let listener_a = TokioRemoteBundle::bind(&cfg_a, &rec).await.expect("bind A");
  let listener_b = TokioRemoteBundle::bind(&cfg_b, &rec).await.expect("bind B");

  let local_a = decode_unique_address("pekko", "peerA", "127.0.0.1", listener_a.canonical_port(), 301);
  let local_b = decode_unique_address("fraktor", "peerB", "127.0.0.1", listener_b.canonical_port(), 402);
  let dialed_b =
    UniqueAddress::decode_address(&encode_address_proto("pekko", "peerB", "127.0.0.1", listener_b.canonical_port()))
      .expect("alias B");
  let mut reg_a: AssociationRegistry<Vec<u8>> =
    TokioRemoteBundle::association_registry(local_a.clone(), handshake_settings(), &cfg_a).expect("known protocols");
  let mut reg_b: AssociationRegistry<Vec<u8>> =
    TokioRemoteBundle::association_registry(local_b, handshake_settings(), &cfg_b).expect("known protocols");

  let first = reg_a.send(dialed_b.clone(), b"tokio-hello-alias".to_vec(), 0);
  let req_wire = encode_framed_stream(1, &[&first.handshake_req().expect("req").encode().expect("encode req")]);
  let req_frames = send_tokio_and_read(&listener_b, &cfg_a, req_wire, 1).await;
  let req = HandshakeReq::decode(&req_frames[0].1).expect("decode req");
  let reply = match reg_b.receive_handshake_req(&req, 1) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest on B, got {other:?}"),
  };
  assert_eq!(reply.from().address().protocol(), "fraktor");

  let rsp_wire = encode_framed_stream(1, &[&reply.encode().expect("encode rsp")]);
  let rsp_frames = send_tokio_and_read(&listener_a, &cfg_b, rsp_wire, 1).await;
  let rsp = HandshakeRsp::decode(&rsp_frames[0].1).expect("decode rsp");
  let flushed = match reg_a.receive_handshake_rsp(&rsp, 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse on A, got {other:?}"),
  };
  assert_eq!(flushed, vec![b"tokio-hello-alias".to_vec()]);
  assert!(reg_a.association(2).is_none());
  assert!(reg_a.on_tick(Duration::from_secs(10).as_nanos() as u64).timed_out().is_empty());

  let follow_up = reg_a.send(dialed_b, b"tokio-follow-up".to_vec(), 3);
  assert!(follow_up.handshake_req().is_none() && follow_up.delivered() == [b"tokio-follow-up".to_vec()]);
  let payload_wire = encode_framed_stream(2, &[flushed[0].as_slice(), follow_up.delivered()[0].as_slice()]);
  let data_frames = send_tokio_and_read(&listener_b, &cfg_a, payload_wire, 2).await;
  listener_a.close(&rec);
  listener_b.close(&rec);

  let b_assoc = reg_b.association_by_address(local_a.address()).expect("B knows A").id();
  assert_eq!(format!("{:?}", reg_b.evaluate_inbound(b_assoc, local_a.uid())), "Deliver");
  assert_eq!(data_frames, vec![(2, b"tokio-hello-alias".to_vec()), (2, b"tokio-follow-up".to_vec())]);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn tokio_remote_bundle_reuses_established_canonical_association_for_outbound_alias() {
  let fraktor_only = ArterySettings::default();
  let dual =
    ArterySettings::default().with_accept_protocol_name_strings(&["fraktor", "pekko"]).expect("known protocols");
  let cfg_a = TokioRemoteBundle::bind_config("127.0.0.1", 0, &fraktor_only).expect("bind config");
  let cfg_b = TokioRemoteBundle::bind_config("127.0.0.1", 0, &dual).expect("bind config");
  let rec = RecordingFlightRecorder::new();
  let listener_a = TokioRemoteBundle::bind(&cfg_a, &rec).await.expect("bind A");
  let listener_b = TokioRemoteBundle::bind(&cfg_b, &rec).await.expect("bind B");

  let local_a = decode_unique_address("fraktor", "peerA", "127.0.0.1", listener_a.canonical_port(), 701);
  let local_b = decode_unique_address("fraktor", "peerB", "127.0.0.1", listener_b.canonical_port(), 802);
  let alias_b =
    UniqueAddress::decode_address(&encode_address_proto("pekko", "peerB", "127.0.0.1", listener_b.canonical_port()))
      .expect("alias B");
  let mut reg_a: AssociationRegistry<Vec<u8>> =
    TokioRemoteBundle::association_registry(local_a.clone(), handshake_settings(), &cfg_a).expect("known protocols");
  let mut reg_b: AssociationRegistry<Vec<u8>> =
    TokioRemoteBundle::association_registry(local_b.clone(), handshake_settings(), &cfg_b).expect("known protocols");

  let first = reg_a.send(local_b.address().clone(), b"tokio-canonical-msg".to_vec(), 0);
  let req_wire = encode_framed_stream(1, &[&first.handshake_req().expect("req").encode().expect("encode req")]);
  let req_frames = send_tokio_and_read(&listener_b, &cfg_a, req_wire, 1).await;
  let req = HandshakeReq::decode(&req_frames[0].1).expect("decode req");
  let reply = match reg_b.receive_handshake_req(&req, 1) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest on B, got {other:?}"),
  };
  let rsp_wire = encode_framed_stream(1, &[&reply.encode().expect("encode rsp")]);
  let rsp_frames = send_tokio_and_read(&listener_a, &cfg_b, rsp_wire, 1).await;
  let rsp = HandshakeRsp::decode(&rsp_frames[0].1).expect("decode rsp");
  let flushed = match reg_a.receive_handshake_rsp(&rsp, 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse on A, got {other:?}"),
  };
  assert_eq!(flushed, vec![b"tokio-canonical-msg".to_vec()]);

  let second = reg_a.send(alias_b, b"tokio-outbound-alias-msg".to_vec(), 3);
  assert_eq!(second.association_id(), first.association_id());
  assert!(second.handshake_req().is_none() && second.delivered() == [b"tokio-outbound-alias-msg".to_vec()]);
  assert!(reg_a.association(2).is_none());
  assert!(reg_a.on_tick(Duration::from_secs(10).as_nanos() as u64).timed_out().is_empty());

  let payload_wire = encode_framed_stream(2, &[flushed[0].as_slice(), second.delivered()[0].as_slice()]);
  let data_frames = send_tokio_and_read(&listener_b, &cfg_a, payload_wire, 2).await;
  listener_a.close(&rec);
  listener_b.close(&rec);

  let b_assoc = reg_b.association_by_address(local_a.address()).expect("B knows A").id();
  assert_eq!(format!("{:?}", reg_b.evaluate_inbound(b_assoc, local_a.uid())), "Deliver");
  assert_eq!(data_frames, vec![(2, b"tokio-canonical-msg".to_vec()), (2, b"tokio-outbound-alias-msg".to_vec())]);
}
