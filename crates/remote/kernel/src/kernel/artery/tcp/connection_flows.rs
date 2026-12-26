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

//! The flow of one connection, with or without TLS.

use alloc::{boxed::Box, format, string::String};

use fraktor_actor_kernel::kernel::{
  bytes::byte_string::ByteString,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_port::{
  tcp::{ConnectTarget, RemoteTcpConnectorPort, RemoteTcpIncomingPort},
  tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor, TlsSession as RemoteTlsSession},
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Flow,
  error::StreamError,
  graph_ops::{BidiFlow, Detacher, GraphFlow},
  io::{
    tcp::{TcpConnectionHandle, TcpConnectionStage},
    tls::{TlsClosing, TlsInbound, TlsStage},
  },
  operators::MapStage,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_port::{
  tls::{TlsEnginePort, TlsSession},
  IoErrorKind, PortIoError,
};

use super::{StreamObserver, TlsRecordFeeder};
use crate::kernel::{
  artery::artery_settings::{ArterySettings, ArteryTransport},
  sync::LockCell,
};

type BytesFlow = GraphFlow<ByteString, ByteString, TcpConnectionHandle>;

/// Which end of the connection this node is.
#[derive(Clone, Copy)]
enum Role {
  Client,
  Server,
}

/// Makes the flows of the connections of one transport.
#[derive(Clone)]
pub struct ConnectionFlows {
  connector: Arc<dyn RemoteTcpConnectorPort>,
  /// The provider of the TLS engines, when the transport is `tls-tcp`.
  tls: Option<Arc<dyn RemoteTlsEnginePort>>,
  settings: ArterySettings,
}

impl ConnectionFlows {
  /// Creates the flows of the transport of `settings`. Plain TCP does not use `engines`.
  ///
  /// # Errors
  ///
  /// Returns [`TlsError`] when the transport is `tls-tcp` and there are no `engines`. It never falls back to
  /// plaintext.
  pub fn new(
    connector: Arc<dyn RemoteTcpConnectorPort>,
    engines: Option<Arc<dyn RemoteTlsEnginePort>>,
    settings: ArterySettings,
  ) -> Result<Self, TlsError> {
    let is_tls = settings.values().transport == ArteryTransport::TlsTcp;
    if is_tls && engines.is_none() {
      return Err(TlsError::Failed(String::from("the transport `tls-tcp` has no engine provider")));
    }
    Ok(Self { connector, tls: engines.filter(|_| is_tls), settings })
  }

  /// The flow of an outbound connection to `host` and `port` (`connectionFlow`,
  /// `ArteryTcpTransport.scala:131-153`). Each materialization opens a connection of its own.
  #[must_use]
  pub fn outbound(&self, host: &str, port: u16) -> Flow<ByteString, ByteString, TcpConnectionHandle> {
    let tcp = &self.settings.advanced().values().tcp;
    let target = ConnectTarget {
      host: host.into(),
      port,
      local_host: tcp.outbound_client_hostname.clone(),
      connect_timeout: tcp.connection_timeout,
    };
    let connector = Arc::clone(&self.connector);
    let connection = GraphFlow::from_flow_stage(TcpConnectionStage::outbound())
      .map_materialized_value(move |stage: TcpConnectionHandle| {
        connector.connect(&target, Box::new(StreamObserver::new(stage.clone())));
        stage
      })
      // Reads ahead (`scaladsl/Tcp.scala:231`).
      .via(GraphFlow::from_stage(Detacher::new()));
    Flow::from_graph(self.encrypted(connection, Role::Client, host, port))
  }

  /// The flow of an accepted connection, on the listener at `bind_host` and `bind_port`
  /// (`ArteryTcpTransport.scala:251-265`). Only its first materialization gets the connection.
  #[must_use]
  pub fn inbound(
    &self,
    connection: Box<dyn RemoteTcpIncomingPort>,
    bind_host: &str,
    bind_port: u16,
  ) -> Flow<ByteString, ByteString, TcpConnectionHandle> {
    let incoming = Arc::new(LockCell::new(SpinLockFactory.new_lock(), Some(connection)));
    // Plain TCP turns half-close off, and `bindWithTls` turns it on (`scaladsl/Tcp.scala:343`).
    let stage = TcpConnectionStage::outbound().with_half_close(self.tls.is_some());
    let connection = GraphFlow::from_flow_stage(stage).map_materialized_value(move |stage: TcpConnectionHandle| {
      match incoming.with(Option::take) {
        | Some(connection) => connection.register(Box::new(StreamObserver::new(stage.clone()))),
        | None => stage.fail_connect(PortIoError::new(
          IoErrorKind::IllegalState,
          "Cannot materialize an incoming connection Flow twice.",
        )),
      }
      stage
    });
    Flow::from_graph(self.encrypted(connection, Role::Server, bind_host, bind_port))
  }

  /// Puts TLS around `connection` when the transport encrypts (`scaladsl/Tcp.scala:294-296`, `341-345`).
  fn encrypted(&self, connection: BytesFlow, role: Role, host: &str, port: u16) -> BytesFlow {
    match &self.tls {
      | Some(engines) => connection.join_bidi(tls_wrapping().atop(tls(engines, role, host, port)).reversed()),
      | None => connection,
    }
  }
}

/// TLS that keeps the connection open when the output ends first (`closing = IgnoreComplete`).
fn tls(
  engines: &Arc<dyn RemoteTlsEnginePort>,
  role: Role,
  host: &str,
  port: u16,
) -> BidiFlow<ByteString, ByteString, ByteString, TlsInbound, NotUsed> {
  let (creating, verifying) = (Arc::clone(engines), Arc::clone(engines));
  let (peer, verified) = (String::from(host), String::from(host));
  let create = move || -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
    match role {
      | Role::Client => creating.create_client_processor(&peer, port),
      | Role::Server => creating.create_server_processor(&peer, port),
    }
  };
  let open = move || match create() {
    | Ok(processor) => Ok(Box::new(TlsRecordFeeder::new(processor)) as Box<dyn TlsEnginePort>),
    | Err(error) => Err(PortIoError::new(IoErrorKind::Other, format!("{error}"))),
  };
  let verify = move |session: &TlsSession| {
    let certificates = session.peer_certificates.clone();
    let session = RemoteTlsSession::new(session.protocol.clone(), session.cipher_suite.clone(), certificates);
    let verdict = match role {
      | Role::Client => verifying.verify_client_session(&verified, &session),
      | Role::Server => verifying.verify_server_session(&verified, &session),
    };
    verdict.map_err(StreamError::from_error)
  };
  BidiFlow::from_stage(TlsStage::new(TlsClosing::IgnoreComplete, open).with_verify_session(verify))
}

/// Bytes in and out of the TLS stage. An end without `close_notify` is an ordinary end
/// (`tlsWrapping`, `scaladsl/Tcp.scala:98-103`).
fn tls_wrapping() -> BidiFlow<ByteString, ByteString, TlsInbound, ByteString, NotUsed> {
  // `collect` as a `map` that drops the elements it refuses.
  let session_bytes = MapStage::try_new(|inbound| match inbound {
    | TlsInbound::SessionBytes(bytes) => Ok(bytes),
    | TlsInbound::SessionTruncated => Err(StreamError::from_message("no bytes")),
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  BidiFlow::from_flows(GraphFlow::identity(), GraphFlow::from_flow_stage(session_bytes))
}
