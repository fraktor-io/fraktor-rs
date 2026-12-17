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
use fraktor_remote_adaptor_std::{RecordingFlightRecorder, TcpTransportError};
use fraktor_remote_kernel::kernel::artery::ArterySettings;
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
  let (addr, c_cfg) = (listener.local_addr(), cfg.clone());
  let w = thread::spawn(move || {
    let mut c = StdRemoteBundle::connect(addr, &c_cfg).expect("connect");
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
  let (addr, c_cfg, limit) = (listener.local_addr(), cfg.clone(), dilated(Duration::from_secs(5)));
  let w = tokio::spawn(async move {
    let mut c = TokioRemoteBundle::connect(addr, &c_cfg).await.expect("connect");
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
