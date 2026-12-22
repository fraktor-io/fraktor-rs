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
//! `remote-tests/src/test/scala/org/apache/pekko/remote/artery/ArteryFailedToBindSpec.scala`.

use fraktor_remote_adaptor_std::{
  tcp::{StdTcpListener, TcpBindConfig, TcpTransportError},
  RecordingFlightRecorder,
};

#[test]
fn does_not_start_if_port_is_taken() {
  let recorder = RecordingFlightRecorder::new();
  let first = StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", 0), &recorder).expect("first bind succeeds");
  let occupied_port = first.bind_port();

  let duplicate = StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", occupied_port), &recorder);
  let Err(TcpTransportError::FailedToBind(message)) = duplicate else {
    panic!("expected FailedToBind when port {occupied_port} is already taken");
  };
  assert!(message.starts_with("Failed to bind TCP"), "unexpected error message: {message}");
  assert!(recorder.events().iter().any(|event| event.starts_with("transport_bind_failed:")));

  first.close(&recorder);
}
