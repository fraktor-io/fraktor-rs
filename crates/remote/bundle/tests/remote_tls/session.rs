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
  io::{ErrorKind, Read, Write},
  net::{Shutdown, SocketAddr, TcpStream},
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_remote::{StdRemoteBundle, TokioRemoteBundle};
use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, StdTcpListener, TcpBindConfig, TcpTransportError},
  tls::StdTlsHandshake,
  RecordingFlightRecorder,
};
use fraktor_remote_adaptor_tokio::{
  tcp::{TokioTcpConnection, TokioTcpListener},
  TokioBindConfig, TokioTransportError,
};
use fraktor_remote_kernel::kernel::artery::artery_settings::{
  AdvancedSettings, ArterySettings, ArteryTransport, ArteryValues,
};
use fraktor_remote_port::{
  tls::{RemoteTlsEnginePort, TlsError},
  FrameSinkPort, RemoteTransportPort,
};
use tokio::{runtime::Runtime, task, time::timeout};

use super::bad_record::BadRecord;

pub(crate) type Engines = Arc<dyn RemoteTlsEnginePort>;
pub(crate) type Frame = (u8, Vec<u8>);

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`.
pub(crate) fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|text| text.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor >= 1.0).unwrap_or(1.0))
}

/// Waits this long for a peer that has to answer.
pub(crate) fn patience() -> Duration {
  dilated(Duration::from_secs(10))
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
///
/// Its end closes the client and waits for the reader, also when nobody asks how the reader ended (#3868).
pub(crate) struct Session {
  /// `None` once it is closed.
  client: Option<Client>,
  runtime: Arc<Runtime>,
  frames: Receiver<Frame>,
  /// `None` once somebody has waited for it.
  reader: Option<JoinHandle<FirstRead>>,
  bad_record: BadRecord,
}

/// How the first read of the server ended.
enum FirstRead {
  Ended(Result<usize, Refusal>),
  /// The caller dropped the future while the alert for a bad record waited for the peer.
  Cancelled(Box<TokioTcpConnection>),
}

impl FirstRead {
  fn ended(self) -> Result<usize, Refusal> {
    match self {
      | Self::Ended(end) => end,
      | Self::Cancelled(connection) => panic!("no record was bad: {connection:?}"),
    }
  }
}

/// A session after a bad record. The server has not been told yet, and the client still does not read.
pub(crate) struct FailedSession {
  _client: Client,
  runtime: Arc<Runtime>,
  first_read: FirstRead,
}

impl FailedSession {
  /// What the server gets when it reads again, or `None` when that read waits. The `std` adaptor cannot
  /// cancel a read, so there it is the end of the only read.
  pub(crate) fn read_again(self) -> Option<Result<usize, Refusal>> {
    let mut server = match self.first_read {
      | FirstRead::Ended(end) => return Some(end),
      | FirstRead::Cancelled(server) => server,
    };
    let (sender, frames) = channel();
    let end = self.runtime.block_on(async {
      let mut decoder = TokioRemoteBundle::frame_decoder(server.config());
      let mut sink = FrameSender(sender);
      timeout(patience(), server.read_frames_into(&mut decoder, &mut sink)).await
    });
    assert!(frames.try_recv().is_err(), "a failed session delivers nothing");
    end.ok().map(|end| end.map_err(Refusal::from))
  }
}

impl Session {
  /// Sends a record that the server cannot decrypt, and never takes its alert.
  pub(crate) fn fail_during_alert(mut self) -> FailedSession {
    self.bad_record.arm();
    self.write(&frame(b"bad"));
    let first_read = self.first_read();
    assert!(self.frames.try_recv().is_err(), "a bad record delivers nothing");
    let client = self.client.take().expect("an open client");
    if matches!(client, Client::Tokio(_)) {
      assert!(matches!(first_read, FirstRead::Cancelled(_)), "the alert was not held up");
    }
    FailedSession { _client: client, runtime: Arc::clone(&self.runtime), first_read }
  }

  fn client(&mut self) -> &mut Client {
    self.client.as_mut().expect("an open client")
  }

  /// Waits for the reader.
  fn first_read(&mut self) -> FirstRead {
    self.reader.take().expect("a reader").join().expect("reader")
  }

  fn close_client(&mut self) {
    match self.client.take() {
      | Some(Client::Std(mut client)) => client.close(),
      | Some(Client::Tokio(mut client)) => {
        let _context = self.runtime.enter();
        client.close();
      },
      | None => {},
    }
  }

  pub(crate) fn write(&mut self, bytes: &[u8]) {
    let runtime = Arc::clone(&self.runtime);
    match self.client() {
      | Client::Std(client) => client.write(bytes),
      | Client::Tokio(client) => {
        client.write(bytes);
        runtime.block_on(client.flush_outbound()).expect("flush");
      },
    }
  }

  pub(crate) fn next_frame(&self) -> Frame {
    self.frames.recv_timeout(patience()).expect("a frame arrives")
  }

  /// Closes the client. Returns how many frames the server had when it saw the end.
  pub(crate) fn close(mut self) -> Result<usize, Refusal> {
    self.close_client();
    self.first_read().ended()
  }

  /// Ends the output of the client.
  pub(crate) fn shutdown_write(mut self) -> Result<usize, Refusal> {
    let runtime = Arc::clone(&self.runtime);
    match self.client() {
      | Client::Std(client) => client.shutdown_write().expect("shutdown"),
      | Client::Tokio(client) => runtime.block_on(client.shutdown_write()).expect("shutdown"),
    }
    self.first_read().ended()
  }
}

impl Drop for Session {
  fn drop(&mut self) {
    self.close_client();
    if let Some(reader) = self.reader.take() {
      // Whoever asks how the reader ended calls `close`.
      drop(reader.join());
    }
  }
}

enum Handshake {
  Std(StdTlsHandshake),
  /// The handshake runs until its peer answers or the task is aborted.
  Tokio(task::JoinHandle<Result<TokioTcpConnection, TokioTransportError>>),
}

/// How a handshake without a peer ended.
pub(crate) struct Abandoned {
  pub(crate) server: Result<(), Refusal>,
  /// The peer saw the end of its socket.
  pub(crate) is_closed: bool,
}

/// An accepted connection whose peer stopped in the middle of its first message.
pub(crate) struct PendingHandshake {
  peer: TcpStream,
  handshake: Handshake,
  runtime: Arc<Runtime>,
}

impl PendingHandshake {
  /// The server has neither answered nor closed the socket.
  pub(crate) fn is_waiting(&self) -> bool {
    self.peer.set_nonblocking(true).expect("nonblocking");
    let peeked = self.peer.peek(&mut [0]);
    self.peer.set_nonblocking(false).expect("blocking");
    matches!(peeked, Err(error) if error.kind() == ErrorKind::WouldBlock)
  }

  /// The peer leaves.
  pub(crate) fn interrupt(self) -> Abandoned {
    self.peer.shutdown(Shutdown::Write).expect("shutdown");
    let server = match self.handshake {
      | Handshake::Std(handshake) => complete_within(handshake, patience()),
      | Handshake::Tokio(handshake) => self
        .runtime
        .block_on(async { timeout(patience(), handshake).await })
        .expect("the handshake ends")
        .expect("handshake")
        .map(drop)
        .map_err(Refusal::from),
    };
    Abandoned { server, is_closed: sees_the_end(self.peer) }
  }

  /// The server gives up: the `std` adaptor by its read timeout, the Tokio adaptor by dropping the future.
  pub(crate) fn cancel(self) -> Abandoned {
    let server = match self.handshake {
      | Handshake::Std(handshake) => complete_within(handshake, patience() / 500),
      | Handshake::Tokio(handshake) => {
        handshake.abort();
        let ended = self.runtime.block_on(async { timeout(patience(), handshake).await }).expect("the task ends");
        assert!(ended.is_err_and(|error| error.is_cancelled()), "the handshake was still waiting");
        Err(Refusal::Socket)
      },
    };
    Abandoned { server, is_closed: sees_the_end(self.peer) }
  }
}

fn complete_within(handshake: StdTlsHandshake, limit: Duration) -> Result<(), Refusal> {
  handshake.set_read_timeout(Some(limit)).expect("timeout");
  handshake.complete().map(drop).map_err(Refusal::from)
}

fn sees_the_end(mut peer: TcpStream) -> bool {
  match peer.read(&mut [0]) {
    | Ok(count) => count == 0,
    // A socket that is closed with unread bytes resets the connection.
    | Err(error) => error.kind() == ErrorKind::ConnectionReset,
  }
}

enum Listener {
  Std(TcpBindConfig, Arc<StdTcpListener>),
  Tokio(TokioBindConfig, Arc<TokioTcpListener>),
}

/// Runs handshakes of one adaptor, all of them through one listener.
pub(crate) struct Connector {
  listener: Listener,
  runtime: Arc<Runtime>,
}

impl Connector {
  pub(crate) fn new(stack: Stack) -> Self {
    let (runtime, recorder) = (Arc::new(Runtime::new().expect("runtime")), RecordingFlightRecorder::new());
    let listener = match stack {
      | Stack::Std(config) => {
        let listener = StdRemoteBundle::bind(&config, &recorder).expect("bind");
        Listener::Std(config, Arc::new(listener))
      },
      | Stack::Tokio(config) => {
        let listener = runtime.block_on(TokioRemoteBundle::bind(&config, &recorder)).expect("bind");
        Listener::Tokio(config, Arc::new(listener))
      },
    };
    Self { listener, runtime }
  }

  fn address(&self) -> SocketAddr {
    match &self.listener {
      | Listener::Std(_, listener) => listener.local_addr(),
      | Listener::Tokio(_, listener) => listener.local_addr(),
    }
  }

  /// Accepts a peer that sends a part of its first message and then nothing more.
  pub(crate) fn accept(&self, engines: Engines) -> PendingHandshake {
    let mut peer = TcpStream::connect(self.address()).expect("connect");
    // Now, because macOS refuses the option on a socket that the server has closed.
    peer.set_read_timeout(Some(patience())).expect("timeout");
    // The header of a handshake record of 512 bytes, and the first bytes of a `ClientHello`.
    peer.write_all(&[0x16, 3, 1, 2, 0, 1, 0, 1]).expect("write");
    let handshake = match &self.listener {
      | Listener::Std(_, listener) => {
        let listener = Arc::clone(listener);
        let (sender, accepted) = channel();
        thread::spawn(move || sender.send(listener.accept_tls(&engines)).expect("the test receives"));
        let accepted = accepted.recv_timeout(patience()).expect("the listener does not wait for the handshake");
        Handshake::Std(accepted.expect("accept"))
      },
      | Listener::Tokio(_, listener) => {
        let accepted = self.runtime.block_on(async { timeout(patience(), listener.accept_tls(&engines)).await });
        let handshake = accepted.expect("the listener does not wait for the handshake").expect("accept");
        Handshake::Tokio(self.runtime.spawn(handshake.complete()))
      },
    };
    PendingHandshake { peer, handshake, runtime: Arc::clone(&self.runtime) }
  }

  /// Connects to `localhost` with the engines of each side.
  pub(crate) fn connect(&self, server: Engines, client: &Engines) -> Attempt {
    match &self.listener {
      | Listener::Std(config, listener) => self.connect_std(config, Arc::clone(listener), server, client),
      | Listener::Tokio(config, listener) => self.connect_tokio(config, Arc::clone(listener), server, client),
    }
  }

  fn attempt<S>(
    &self,
    client: Result<Client, Refusal>,
    server: Result<S, Refusal>,
    bad_record: BadRecord,
    read: impl FnOnce(S, FrameSender) -> FirstRead + Send + 'static,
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
    let (client, reader) = (Some(client), Some(reader));
    let session = Session { client, runtime: Arc::clone(&self.runtime), frames, reader, bad_record };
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

  fn connect_std(
    &self,
    config: &TcpBindConfig,
    listener: Arc<StdTcpListener>,
    server_engines: Engines,
    client_engines: &Engines,
  ) -> Attempt {
    let address = listener.local_addr();
    let bad_record = BadRecord::default();
    let client_engines = bad_record.between(client_engines);
    let server = thread::spawn(move || {
      let handshake = listener.accept_tls(&server_engines)?;
      handshake.set_read_timeout(Some(patience()))?;
      handshake.complete()
    });
    let client = StdTcpConnection::connect_tls(address, "localhost", config, &client_engines).and_then(|handshake| {
      handshake.set_read_timeout(Some(patience()))?;
      handshake.complete()
    });
    let server = server.join().expect("server");
    self.attempt(
      client.map(Client::Std).map_err(Refusal::from),
      server.map_err(Refusal::from),
      bad_record,
      |mut server, mut sink| {
        let mut decoder = StdRemoteBundle::frame_decoder(server.config());
        FirstRead::Ended(server.read_frames_into(&mut decoder, &mut sink).map_err(Refusal::from))
      },
    )
  }

  fn connect_tokio(
    &self,
    config: &TokioBindConfig,
    listener: Arc<TokioTcpListener>,
    server_engines: Engines,
    client_engines: &Engines,
  ) -> Attempt {
    let bad_record = BadRecord::default();
    let (client_engines, server_engines) = (bad_record.between(client_engines), bad_record.between(&server_engines));
    let (client, server) = self.runtime.block_on(async {
      let address = listener.local_addr();
      let server = tokio::spawn(async move { listener.accept_tls(&server_engines).await?.complete().await });
      let client = async {
        TokioTcpConnection::connect_tls(address, "localhost", config, &client_engines).await?.complete().await
      };
      let client = timeout(patience(), client).await.expect("the client ends its handshake");
      (client, timeout(patience(), server).await.expect("the server ends its handshake").expect("server"))
    });
    let (runtime, alert) = (Arc::clone(&self.runtime), bad_record.clone());
    let read = move |mut server: TokioTcpConnection, mut sink| {
      runtime.block_on(async {
        let mut decoder = TokioRemoteBundle::frame_decoder(server.config());
        let end = tokio::select! {
          biased;
          end = timeout(patience(), server.read_frames_into(&mut decoder, &mut sink)) => Some(end),
          () = alert.is_answered() => None,
        };
        match end {
          | Some(end) => FirstRead::Ended(end.expect("the client closes").map_err(Refusal::from)),
          | None => FirstRead::Cancelled(Box::new(server)),
        }
      })
    };
    self.attempt(client.map(Client::Tokio).map_err(Refusal::from), server.map_err(Refusal::from), bad_record, read)
  }
}
