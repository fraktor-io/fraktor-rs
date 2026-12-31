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

//! The cases of `TlsTcpSpec.scala` (Pekko v2.0.0) that need no actor system, on real sockets and on both
//! adaptors, with the refusals of `ConfigSSLEngineProvider.scala:139-181` beside them.

mod remote_tls {
  mod bad_record;
  mod certificates;
  mod peer_subject_replay;
  mod quint_replay;
  mod replay;
  mod session;

  pub(super) use certificates::{Certificates, Identity};
  pub(super) use quint_replay::{drive, drive_broken_watched, is_cache_mode, replay_cached, Picks, Replayed, Watch};
  pub(super) use replay::stacks;
  pub(super) use session::{dilated, frame, patience, tls_settings, Attempt, Connector, Engines, Refusal};
}

/// The same transport with its connections as streams, with and without TLS.
mod remote_stream {
  mod cases;
  mod inbound;
  mod inbound_replay;
  mod inbound_site;
  #[cfg(unix)]
  mod listener_replay;
  mod node;
  mod outbound;
  mod outbound_replay;
  mod outbound_starts;
  mod outbound_timers_replay;
  mod outbound_wire;
  mod peer;
  mod probes;
  mod replay;

  use node::{eventually, is_over_in_time, Adaptor, Node, StreamedConnection};
  use peer::{drain, reset, Peer, Seen};
  use probes::{Input, Output};
}

use std::{
  io::Write,
  net::{Shutdown, TcpStream},
  sync::{Arc, Mutex},
  thread,
};

use fraktor_remote::{StdRemoteBundle, TokioRemoteBundle};
use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, TcpTransportError},
  tls::RustlsEngineProvider,
  RecordingFlightRecorder, TransportKind,
};
use fraktor_remote_adaptor_tokio::{TokioTransportError, TokioTransportKind};
use fraktor_remote_port::tls::{TlsError, TlsSession};
use remote_tls::{frame, patience, stacks, tls_settings, Attempt, Certificates, Connector, Engines, Identity, Refusal};
use rustls::{
  version::{TLS12, TLS13},
  SupportedProtocolVersion,
};
use tokio::runtime::Runtime;

type Version = &'static SupportedProtocolVersion;

fn provider(certificates: &Certificates, server: &Identity, client: Option<&Identity>, version: Version) -> Engines {
  Arc::new(RustlsEngineProvider::new(
    certificates.server_config(server, version),
    certificates.client_config(client, version),
  ))
}

fn trusted(version: Version) -> Engines {
  let certificates = Certificates::new();
  provider(&certificates, &certificates.server, Some(&certificates.client), version)
}

fn is_tls_failure(side: &Result<(), Refusal>, text: &str) -> bool {
  matches!(side, Err(Refusal::Tls(TlsError::Failed(reason))) if reason.contains(text))
}

/// `TlsTcpSpec.scala:139-148`, with the frame limits of the ordinary and the large stream.
#[test]
fn deliver_messages_over_every_stream() {
  for stack in stacks() {
    for version in [&TLS13, &TLS12] {
      let engines = trusted(version);
      for (stream_id, size) in [(2, 5), (3, 1_500_000)] {
        let mut session = Connector::new(stack.clone()).connect(Arc::clone(&engines), &engines).session.expect("open");
        let body = vec![7_u8; size];
        session.write(&[b"PEKK".as_slice(), &[stream_id], &frame(&body)].concat());
        assert_eq!(session.next_frame(), (stream_id, body), "{stack:?}");
        session.write(&frame(b"last"));
        assert_eq!(session.close(), Ok(2), "{stack:?}: the end does not overtake a frame");
      }
    }
  }
}

/// `TlsTcpSpec.scala:172-200`.
#[test]
fn fail_when_the_name_in_the_server_certificate_does_not_match() {
  let certificates = Certificates::new();
  let engines = provider(&certificates, &certificates.other_name, Some(&certificates.client), &TLS13);
  for stack in stacks() {
    let Attempt { client, server, .. } = Connector::new(stack.clone()).connect(Arc::clone(&engines), &engines);
    assert!(is_tls_failure(&client, "not valid for name"), "{stack:?}: {client:?}");
    assert!(is_tls_failure(&server, "alert"), "{stack:?}: {server:?}");
  }
}

#[test]
fn refuse_an_untrusted_and_an_expired_server() {
  let certificates = Certificates::new();
  for stack in stacks() {
    for (server, reason) in [(&certificates.stranger, "UnknownIssuer"), (&certificates.expired, "expired")] {
      let engines = provider(&certificates, server, Some(&certificates.client), &TLS13);
      let Attempt { client, server, .. } = Connector::new(stack.clone()).connect(Arc::clone(&engines), &engines);
      assert!(is_tls_failure(&client, reason), "{stack:?}: {client:?}");
      assert!(is_tls_failure(&server, "alert"), "{stack:?}: {server:?}");
    }
  }
}

/// `require-mutual-authentication = on` (`reference.conf:1253`).
#[test]
fn refuse_a_client_without_a_trusted_certificate() {
  let certificates = Certificates::new();
  for stack in stacks() {
    for (client, reason) in [(Some(&certificates.stranger), "UnknownIssuer"), (None, "no certificates")] {
      let engines = provider(&certificates, &certificates.server, client, &TLS13);
      let attempt = Connector::new(stack.clone()).connect(Arc::clone(&engines), &engines);
      assert!(is_tls_failure(&attempt.server, reason), "{stack:?}: {:?}", attempt.server);
      assert!(attempt.session.is_none(), "{stack:?}");
    }
  }
}

/// `SSLEngineProvider.scala:30-42`, `ArteryTcpTransport.scala:145,261`. The names of the protocols and the cipher
/// suites are those of `reference.conf:1224-1235`.
#[test]
fn show_the_peer_to_the_verifiers() {
  let certificates = Certificates::new();
  for (version, protocol, cipher_suite) in
    [(&TLS13, "TLSv1.3", "TLS_AES_256_GCM_SHA384"), (&TLS12, "TLSv1.2", "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384")]
  {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = |side: &'static str| {
      let seen = Arc::clone(&seen);
      move |hostname: &str, session: &TlsSession| {
        seen.lock().expect("seen").push((side, hostname.to_owned(), session.clone()));
        Ok(())
      }
    };
    let engines: Engines = Arc::new(
      RustlsEngineProvider::new(
        certificates.server_config(&certificates.server, version),
        certificates.client_config(Some(&certificates.client), version),
      )
      .with_client_verifier(record("client"))
      .with_server_verifier(record("server")),
    );
    let session_with =
      |peer: &Identity| TlsSession::new(protocol.to_owned(), cipher_suite.to_owned(), vec![peer.certificate.to_vec()]);
    for stack in stacks() {
      let session = Connector::new(stack.clone()).connect(Arc::clone(&engines), &engines).session.expect("open");
      assert_eq!(session.close(), Ok(0), "{stack:?}");
      let mut seen = seen.lock().expect("seen");
      seen.sort_by_key(|(side, ..)| *side);
      let expected = [
        ("client", "localhost".to_owned(), session_with(&certificates.server)),
        ("server", "127.0.0.1".to_owned(), session_with(&certificates.client)),
      ];
      assert_eq!(*seen, expected, "{stack:?}");
      seen.clear();
    }
  }
}

/// An end without `close_notify` is an ordinary end (`scaladsl/Tcp.scala:98-103`): the `std` adaptor
/// shuts the socket down only. The framing finds a frame that was cut off.
#[test]
fn end_when_the_client_ends_its_output() {
  let engines = trusted(&TLS13);
  for stack in stacks() {
    let mut session = Connector::new(stack.clone()).connect(Arc::clone(&engines), &engines).session.expect("open");
    session.write(&[b"PEKK\x02".as_slice(), &frame(b"one")].concat());
    assert_eq!(session.shutdown_write(), Ok(1), "{stack:?}");
  }
}

#[test]
fn refuse_a_peer_that_does_not_speak_tls_or_leaves() {
  let engines = trusted(&TLS13);
  let config = StdRemoteBundle::bind_config("127.0.0.1", 0, &tls_settings()).expect("bind config");
  let listener = StdRemoteBundle::bind(&config, &RecordingFlightRecorder::new()).expect("bind");
  let address = listener.local_addr();
  let complete = || {
    let handshake = listener.accept_tls(&engines).expect("accept");
    handshake.set_read_timeout(Some(patience())).expect("timeout");
    handshake.complete().map(drop)
  };
  let mut plain = TcpStream::connect(address).expect("connect");
  plain.write_all(b"PEKK\x02").expect("write");
  assert!(matches!(complete(), Err(TcpTransportError::Tls(TlsError::Failed(_)))));

  let leaving = TcpStream::connect(address).expect("connect");
  leaving.shutdown(Shutdown::Write).expect("shutdown");
  assert_eq!(complete(), Err(TcpTransportError::Tls(TlsError::HandshakeInterrupted)));
}

#[test]
fn refuse_a_hostname_that_is_no_name() {
  let refused = trusted(&TLS13).create_client_processor("not a name", 17_355).err();
  assert!(matches!(&refused, Some(TlsError::Failed(reason)) if reason.contains("[not a name]")), "{refused:?}");
}

/// The transport of the settings decides, and `tls-tcp` never falls back to plaintext.
#[test]
fn open_no_plaintext_connection_with_the_tls_transport() {
  let recorder = RecordingFlightRecorder::new();
  let config = StdRemoteBundle::bind_config("127.0.0.1", 0, &tls_settings()).expect("bind config");
  assert_eq!(config.transport(), TransportKind::ArteryTlsTcp);
  let listener = StdRemoteBundle::bind(&config, &recorder).expect("bind");
  assert!(!recorder.events().iter().any(|event| event.contains("non_tls_warning")));
  let address = listener.local_addr();
  assert_eq!(StdRemoteBundle::connect(address, &config).map(drop), Err(TcpTransportError::PlaintextRefused));
  assert_eq!(listener.accept().map(drop), Err(TcpTransportError::PlaintextRefused));

  let runtime = Runtime::new().expect("runtime");
  runtime.block_on(async {
    let config = TokioRemoteBundle::bind_config("127.0.0.1", 0, &tls_settings()).expect("bind config");
    assert_eq!(config.transport(), TokioTransportKind::ArteryTlsTcp);
    let listener = TokioRemoteBundle::bind(&config, &recorder).await.expect("bind");
    let connected = TokioRemoteBundle::connect(listener.local_addr(), &config).await;
    assert_eq!(connected.map(drop), Err(TokioTransportError::PlaintextRefused));
    assert_eq!(listener.accept().await.map(drop), Err(TokioTransportError::PlaintextRefused));
  });
}

/// A handshake that waits for its peer does not keep the listener from the next connection.
#[test]
fn accept_another_client_during_a_handshake() {
  let engines = trusted(&TLS13);
  let config = StdRemoteBundle::bind_config("127.0.0.1", 0, &tls_settings()).expect("bind config");
  let listener = StdRemoteBundle::bind(&config, &RecordingFlightRecorder::new()).expect("bind");
  let address = listener.local_addr();
  let _silent = TcpStream::connect(address).expect("connect");
  let waiting = listener.accept_tls(&engines).expect("accept");
  let client = {
    let engines = Arc::clone(&engines);
    thread::spawn(move || {
      StdTcpConnection::connect_tls(address, "localhost", &config, &engines).expect("connect").complete()
    })
  };
  let accepted = listener.accept_tls(&engines).expect("accept").complete();
  // The client is still open, so the server has finished on a live socket.
  assert!(client.join().expect("client").is_ok());
  assert!(accepted.is_ok(), "{accepted:?}");
  drop(waiting);
}
