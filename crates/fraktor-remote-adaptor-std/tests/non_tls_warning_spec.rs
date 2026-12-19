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

//! Ported from Apache Pekko v2.0.0:
//! `remote/src/test/scala/org/apache/pekko/remote/NonTlsWarningSpec.scala`.

use fraktor_remote_adaptor_std::{
  tcp::{StdTcpListener, TcpBindConfig},
  RecordingFlightRecorder, TransportKind,
};

fn assert_warning_behavior(kind: TransportKind, expect_warning: bool) {
  let config = TcpBindConfig::new("127.0.0.1", 0).with_transport(kind);
  assert_eq!(config.requires_non_tls_warning(), expect_warning);
  assert_eq!(config.transport(), kind);
  let recorder = RecordingFlightRecorder::new();
  let listener = StdTcpListener::bind(&config, &recorder).expect("loopback bind succeeds");
  let expected = format!("non_tls_warning:{}", kind.as_str());
  assert_eq!(recorder.events().iter().any(|event| event == &expected), expect_warning);
  listener.close(&recorder);
}

#[test]
fn detects_artery_tcp_transport_as_non_tls() {
  assert_warning_behavior(TransportKind::ArteryTcp, true);
}

#[test]
fn detects_artery_aeron_udp_transport_as_non_tls() {
  assert_warning_behavior(TransportKind::ArteryAeronUdp, true);
}

#[test]
fn detects_classic_netty_transport_as_non_tls_by_default() {
  assert_warning_behavior(TransportKind::ClassicNettyTcp, true);
}

#[test]
fn does_not_warn_for_artery_tls_tcp_transport() {
  assert_warning_behavior(TransportKind::ArteryTlsTcp, false);
}

#[test]
fn detects_classic_netty_ssl_transport_as_tls_enabled() {
  assert_warning_behavior(TransportKind::ClassicNettySsl, false);
}
