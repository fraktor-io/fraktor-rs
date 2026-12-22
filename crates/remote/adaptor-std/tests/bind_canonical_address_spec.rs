// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0:
//! `remote/src/test/scala/org/apache/pekko/remote/artery/BindCanonicalAddressSpec.scala`.

use std::net::TcpListener;

use fraktor_remote_adaptor_std::{
  tcp::{StdTcpListener, TcpBindConfig, TcpTransportError},
  RecordingFlightRecorder,
};

fn bind_with_explicit_port(rec: &RecordingFlightRecorder) -> (u16, StdTcpListener) {
  for _ in 0..16 {
    let port = TcpListener::bind(("127.0.0.1", 0)).expect("probe").local_addr().expect("addr").port();
    match StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", 0).with_bind_port(port), rec) {
      | Ok(listener) => return (port, listener),
      | Err(TcpTransportError::FailedToBind(_)) => continue,
      | Err(other) => panic!("unexpected bind error: {other}"),
    }
  }
  panic!("failed to bind an explicit temporary port after 16 attempts");
}

#[test]
fn binds_to_a_random_port() {
  let rec = RecordingFlightRecorder::new();
  let l = StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", 0), &rec).expect("bind");
  assert!(l.bind_port() > 0 && l.canonical_port() == l.bind_port() && l.canonical_host() == "127.0.0.1");
  l.close(&rec);
}

#[test]
fn binds_to_a_random_port_while_advertising_specified_canonical_port() {
  let (rec, cp) = (RecordingFlightRecorder::new(), 25_520);
  let cfg = TcpBindConfig::new("127.0.0.1", cp).with_bind_port(0);
  let l = StdTcpListener::bind(&cfg, &rec).expect("bind");
  assert_eq!(l.canonical_port(), cp);
  let bp = if l.bind_port() == cp {
    let s = StdTcpListener::bind(&cfg, &rec).expect("bind2");
    let p = s.bind_port();
    s.close(&rec);
    p
  } else {
    l.bind_port()
  };
  assert_ne!(bp, cp);
  l.close(&rec);
}

#[test]
fn binds_to_specified_bind_hostname_and_advertises_canonical_hostname() {
  let rec = RecordingFlightRecorder::new();
  let l = StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", 0).with_bind_host("localhost"), &rec).expect("bind");
  assert_eq!((l.bind_host(), l.canonical_host(), l.canonical_port()), ("localhost", "127.0.0.1", l.bind_port()));
  l.close(&rec);
}

#[test]
fn binds_to_specified_port_and_accepts_from_bound_port() {
  let rec = RecordingFlightRecorder::new();
  let (p, l) = bind_with_explicit_port(&rec);
  assert_eq!((l.bind_port(), l.canonical_port()), (p, p));
  l.close(&rec);
}

#[test]
fn binds_to_all_interfaces() {
  let rec = RecordingFlightRecorder::new();
  let l = StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", 0).with_bind_host("0.0.0.0"), &rec).expect("bind");
  assert!(l.bind_host() == "0.0.0.0" && l.canonical_port() == l.bind_port() && l.local_addr().ip().is_unspecified());
  l.close(&rec);
}
