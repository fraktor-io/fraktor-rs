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

//! TLS connections over real loopback sockets, on the `std` and on the Tokio adaptor.

use std::{
  env,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_remote::{StdRemoteBundle, TokioRemoteBundle};
use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, TcpBindConfig, TcpTransportError},
  RecordingFlightRecorder,
};
use fraktor_remote_adaptor_tokio::{tcp::TokioTcpConnection, TokioBindConfig, TokioTransportError};
use fraktor_remote_kernel::kernel::artery::artery_settings::{
  AdvancedSettings, ArterySettings, ArteryTransport, ArteryValues,
};
use fraktor_remote_port::{
  tls::{RemoteTlsEnginePort, TlsError},
  FrameSinkPort, RemoteTransportPort,
};
use tokio::{runtime::Runtime, time::timeout};

pub(crate) type Engines = Arc<dyn RemoteTlsEnginePort>;
pub(crate) type Frame = (u8, Vec<u8>);

/// Waits this long for a peer that has to answer.
pub(crate) fn patience() -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|text| text.parse::<f64>().ok());
  Duration::from_secs(10).mul_f64(factor.filter(|factor| factor.is_finite() && *factor >= 1.0).unwrap_or(1.0))
}

pub(crate) fn tls_settings() -> ArterySettings {
  let values = ArteryValues { transport: ArteryTransport::TlsTcp, ..ArteryValues::default() };
  ArterySettings::from_values(values, AdvancedSettings::default()).expect("valid settings")
}

/// One frame of the stream `id`.
pub(crate) fn frame(body: &[u8]) -> Vec<u8> {
  let length = i32::try_from(body.len()).expect("a short frame");
  [&length.to_le_bytes(), body].concat()
}

struct FrameSender(Sender<Frame>);

impl FrameSinkPort for FrameSender {
  fn on_frame(&mut self, stream_id: u8, frame: &[u8]) {
    self.0.send((stream_id, frame.to_vec())).expect("the test receives");
  }
}

/// The adaptor under test, with the configuration that the bundle made for it.
#[derive(Clone, Debug)]
pub(crate) enum Stack {
  Std(TcpBindConfig),
  Tokio(TokioBindConfig),
}

/// Why a side has no connection.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
  Tls(TlsError),
  /// The peer closed the socket first.
  Socket,
}

impl From<TcpTransportError> for Refusal {
  fn from(error: TcpTransportError) -> Self {
    match error {
      | TcpTransportError::Tls(error) => Self::Tls(error),
      | TcpTransportError::Io(_) => Self::Socket,
      | other => panic!("unexpected: {other}"),
    }
  }
}

impl From<TokioTransportError> for Refusal {
  fn from(error: TokioTransportError) -> Self {
    match error {
      | TokioTransportError::Tls(error) => Self::Tls(error),
      | TokioTransportError::Io(_) => Self::Socket,
      | other => panic!("unexpected: {other}"),
    }
  }
}

enum Client {
  Std(StdTcpConnection),
  Tokio(TokioTcpConnection),
}

/// How both sides ended their handshake.
pub(crate) struct Attempt {
  pub(crate) client: Result<(), Refusal>,
  pub(crate) server: Result<(), Refusal>,
  /// Both sides, when both accepted.
  pub(crate) session: Option<Session>,
}

/// An open session: the client writes, and a reader takes the frames on the other side.
pub(crate) struct Session {
  client: Client,
  runtime: Arc<Runtime>,
  frames: Receiver<Frame>,
  reader: JoinHandle<Result<usize, Refusal>>,
}

impl Session {
  pub(crate) fn write(&mut self, bytes: &[u8]) {
    match &mut self.client {
      | Client::Std(client) => client.write(bytes),
      | Client::Tokio(client) => {
        client.write(bytes);
        self.runtime.block_on(client.flush_outbound()).expect("flush");
      },
    }
  }

  pub(crate) fn next_frame(&self) -> Frame {
    self.frames.recv_timeout(patience()).expect("a frame arrives")
  }

  /// Closes the client. Returns how many frames the server had when it saw the end.
  pub(crate) fn close(mut self) -> Result<usize, Refusal> {
    match &mut self.client {
      | Client::Std(client) => client.close(),
      | Client::Tokio(client) => {
        let _context = self.runtime.enter();
        client.close();
      },
    }
    self.reader.join().expect("reader")
  }

  /// Ends the output of the client.
  pub(crate) fn shutdown_write(mut self) -> Result<usize, Refusal> {
    match &mut self.client {
      | Client::Std(client) => client.shutdown_write().expect("shutdown"),
      | Client::Tokio(client) => self.runtime.block_on(client.shutdown_write()).expect("shutdown"),
    }
    self.reader.join().expect("reader")
  }
}

/// Runs handshakes of one adaptor.
pub(crate) struct Connector {
  pub(crate) stack: Stack,
  runtime: Arc<Runtime>,
}

impl Connector {
  pub(crate) fn new(stack: Stack) -> Self {
    Self { stack, runtime: Arc::new(Runtime::new().expect("runtime")) }
  }

  /// Connects to `localhost` with the engines of each side.
  pub(crate) fn connect(&self, server: Engines, client: &Engines) -> Attempt {
    match &self.stack {
      | Stack::Std(config) => self.connect_std(config, server, client),
      | Stack::Tokio(config) => self.connect_tokio(config, server, client),
    }
  }

  fn attempt<S>(
    &self,
    client: Result<Client, Refusal>,
    server: Result<S, Refusal>,
    read: impl FnOnce(S, FrameSender) -> Result<usize, Refusal> + Send + 'static,
  ) -> Attempt
  where
    S: Send + 'static,
  {
    let (client, server) = match (client, server) {
      | (Ok(client), Ok(server)) => (client, server),
      | (Ok(client), Err(refusal)) => {
        // With TLSv1.3, the client learns now that it was refused.
        self.assert_ended(client);
        return Attempt { client: Ok(()), server: Err(refusal), session: None };
      },
      | (Err(refusal), server) => {
        return Attempt { client: Err(refusal), server: server.map(drop), session: None };
      },
    };
    let (sender, frames) = channel();
    let reader = thread::spawn(move || read(server, FrameSender(sender)));
    let session = Session { client, runtime: Arc::clone(&self.runtime), frames, reader };
    Attempt { client: Ok(()), server: Ok(()), session: Some(session) }
  }

  fn assert_ended(&self, client: Client) {
    let (sender, frames) = channel();
    let mut sink = FrameSender(sender);
    let end: Result<usize, Refusal> = match client {
      | Client::Std(mut client) => {
        let mut decoder = StdRemoteBundle::frame_decoder(client.config());
        client.read_frames_into(&mut decoder, &mut sink).map_err(Refusal::from)
      },
      | Client::Tokio(mut client) => self.runtime.block_on(async {
        let mut decoder = TokioRemoteBundle::frame_decoder(client.config());
        let read = client.read_frames_into(&mut decoder, &mut sink);
        timeout(patience(), read).await.expect("the server closes").map_err(Refusal::from)
      }),
    };
    assert!(!matches!(end, Ok(1..)), "{end:?}");
    assert!(frames.try_recv().is_err(), "a refused session delivers nothing");
  }

  fn connect_std(&self, config: &TcpBindConfig, server_engines: Engines, client_engines: &Engines) -> Attempt {
    let listener = StdRemoteBundle::bind(config, &RecordingFlightRecorder::new()).expect("bind");
    let address = listener.local_addr();
    let server = thread::spawn(move || {
      let handshake = listener.accept_tls(&server_engines)?;
      handshake.set_read_timeout(Some(patience()))?;
      handshake.complete()
    });
    let client = StdTcpConnection::connect_tls(address, "localhost", config, client_engines).and_then(|handshake| {
      handshake.set_read_timeout(Some(patience()))?;
      handshake.complete()
    });
    let server = server.join().expect("server");
    self.attempt(
      client.map(Client::Std).map_err(Refusal::from),
      server.map_err(Refusal::from),
      |mut server, mut sink| {
        let mut decoder = StdRemoteBundle::frame_decoder(server.config());
        server.read_frames_into(&mut decoder, &mut sink).map_err(Refusal::from)
      },
    )
  }

  fn connect_tokio(&self, config: &TokioBindConfig, server_engines: Engines, client_engines: &Engines) -> Attempt {
    let (client, server) = self.runtime.block_on(async {
      let listener = TokioRemoteBundle::bind(config, &RecordingFlightRecorder::new()).await.expect("bind");
      let address = listener.local_addr();
      let server = tokio::spawn(async move { listener.accept_tls(&server_engines).await?.complete().await });
      let client =
        async { TokioTcpConnection::connect_tls(address, "localhost", config, client_engines).await?.complete().await };
      let client = timeout(patience(), client).await.expect("the client ends its handshake");
      (client, timeout(patience(), server).await.expect("the server ends its handshake").expect("server"))
    });
    let runtime = Arc::clone(&self.runtime);
    let read = move |mut server: TokioTcpConnection, mut sink| {
      runtime.block_on(async {
        let mut decoder = TokioRemoteBundle::frame_decoder(server.config());
        let read = server.read_frames_into(&mut decoder, &mut sink);
        timeout(patience(), read).await.expect("the client closes").map_err(Refusal::from)
      })
    };
    self.attempt(client.map(Client::Tokio).map_err(Refusal::from), server.map_err(Refusal::from), read)
  }
}
