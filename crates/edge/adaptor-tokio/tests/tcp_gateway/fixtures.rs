// SPDX-License-Identifier: Apache-2.0

//! Certificates, devices, and collecting actors that the tests of the layered transports share.

use std::{io::ErrorKind, net::SocketAddr, sync::Arc, time::Duration};

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    dead_letter::DeadLetter,
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props, Terminated,
  },
  event::EventClass,
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_edge_adaptor_tokio::hub::{EdgeDeviceEvent, EdgeDeviceId, LookupDevice};
use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage},
  wire::{EdgeFrameDecoder, EdgeWireCodec},
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort,
};
use rcgen::generate_simple_self_signed;
use rustls::{
  crypto::ring,
  pki_types::{CertificateDer, PrivateKeyDer, ServerName},
  ClientConfig, RootCertStore, ServerConfig,
};
use tokio::{
  io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
  net::TcpStream,
  sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
};
use tokio_rustls::{client::TlsStream, TlsConnector};

use crate::test_time::{dilated, within_deadline};

const PROFILE: EdgeProfile = EdgeProfile::constrained();

pub(crate) struct TlsFixture {
  pub(crate) server_config: Arc<ServerConfig>,
  pub(crate) client_config: Arc<ClientConfig>,
}

impl TlsFixture {
  pub(crate) fn generate(subject_alt_names: &[&str]) -> Self {
    let names: Vec<String> = subject_alt_names.iter().map(|name| (*name).to_owned()).collect();
    let certified = generate_simple_self_signed(names).expect("self-signed certificate");
    let cert_der: CertificateDer<'static> = certified.cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(certified.key_pair.serialize_der().into());

    #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
    let provider = Arc::new(ring::default_provider());
    let server_config = ServerConfig::builder_with_provider(Arc::clone(&provider))
      .with_safe_default_protocol_versions()
      .expect("server protocol versions")
      .with_no_client_auth()
      .with_single_cert(vec![cert_der.clone()], key_der)
      .expect("server cert");

    let mut roots = RootCertStore::empty();
    roots.add(cert_der).expect("add root cert");
    let client_config = ClientConfig::builder_with_provider(provider)
      .with_safe_default_protocol_versions()
      .expect("client protocol versions")
      .with_root_certificates(roots)
      .with_no_client_auth();

    Self { server_config: Arc::new(server_config), client_config: Arc::new(client_config) }
  }
}

pub(crate) struct StreamDevice<S> {
  pub(crate) stream: S,
  decoder: EdgeFrameDecoder,
  seq: u32,
}

impl<S: AsyncRead + AsyncWrite + Unpin> StreamDevice<S> {
  pub(crate) fn new(stream: S) -> Self {
    Self { stream, decoder: EdgeFrameDecoder::new(PROFILE), seq: 0 }
  }

  pub(crate) async fn greet(&mut self, credit: u8) {
    self.send_frame(EdgeFrameKind::Handshake, &[0, 8, 0, credit]).await;
    let ack = self.next_frame().await.expect("handshake acknowledgement");
    assert_eq!(ack.kind(), EdgeFrameKind::HandshakeAck);
  }

  pub(crate) async fn send_message(&mut self, target: u32, payload: &[u8]) {
    let mut bytes = Vec::with_capacity(4 + payload.len());
    bytes.extend_from_slice(&target.to_be_bytes());
    bytes.extend_from_slice(payload);
    self.send_frame(EdgeFrameKind::Data, &bytes).await;
  }

  pub(crate) async fn next_data_message(&mut self) -> EdgeMessage {
    loop {
      let frame = self.next_frame().await.expect("frame from gateway");
      if frame.kind() == EdgeFrameKind::Data {
        let (target, payload) = frame.payload().split_first_chunk::<4>().expect("valid edge message payload");
        return EdgeMessage::new(EdgeActorId::new(u32::from_be_bytes(*target)), payload.to_vec());
      }
    }
  }

  pub(crate) async fn send_frame(&mut self, kind: EdgeFrameKind, payload: &[u8]) {
    self.seq += 1;
    let frame = EdgeFrame::new(self.seq, kind, payload.to_vec());
    let mut encoded = Vec::new();
    EdgeWireCodec::new(PROFILE).encode(&frame, &mut encoded).expect("encode");
    within_deadline("write frame", self.stream.write_all(&encoded)).await.expect("write");
    within_deadline("flush frame", self.stream.flush()).await.expect("flush");
  }

  pub(crate) async fn next_frame(&mut self) -> Option<EdgeFrame> {
    loop {
      if let Some(frame) = self.decoder.next_frame().expect("valid frame from gateway") {
        return Some(frame);
      }
      let mut buf = vec![0_u8; 1024];
      match within_deadline("read frame", self.stream.read(&mut buf)).await {
        | Ok(0) => return None,
        | Ok(count) => self.decoder.push(&buf[..count]),
        | Err(error) if matches!(error.kind(), ErrorKind::ConnectionReset | ErrorKind::UnexpectedEof) => return None,
        | Err(error) => panic!("unexpected read error: {error}"),
      }
    }
  }

  pub(crate) async fn shutdown(&mut self) {
    within_deadline("shutdown stream", self.stream.shutdown()).await.expect("shutdown");
  }
}

pub(crate) struct MessageCollector(UnboundedSender<(ActorRef, EdgeMessage)>);

impl MessageCollector {
  pub(crate) fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<(ActorRef, EdgeMessage)>) {
    let (tx, rx) = unbounded_channel();
    (system.actor_of(Props::new(move || Self(tx.clone()))), rx)
  }
}

impl Actor for MessageCollector {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(edge_message) = message.downcast_ref::<EdgeMessage>() {
      self.0.send((context.sender(), edge_message.clone())).expect("receiver open");
    }
    Ok(())
  }
}

pub(crate) struct DeadLetterCollector(UnboundedSender<EdgeMessage>);

impl DeadLetterCollector {
  pub(crate) fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<EdgeMessage>) {
    let (tx, rx) = unbounded_channel();
    let actor = system.actor_of(Props::new(move || Self(tx.clone())));
    system.event_stream().subscribe(Some(actor.clone()), EventClass::of::<DeadLetter>());
    (actor, rx)
  }
}

impl Actor for DeadLetterCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(edge_message) = letter.message().downcast_ref::<EdgeMessage>() {
        self.0.send(edge_message.clone()).expect("dead letter channel open");
      }
    }
    Ok(())
  }
}

pub(crate) struct EventCollector(UnboundedSender<EdgeDeviceEvent>);

impl EventCollector {
  pub(crate) fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<EdgeDeviceEvent>) {
    let (tx, rx) = unbounded_channel();
    (system.actor_of(Props::new(move || Self(tx.clone()))), rx)
  }
}

impl Actor for EventCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(event) = message.downcast_ref::<EdgeDeviceEvent>() {
      self.0.send(event.clone()).expect("event channel open");
    }
    Ok(())
  }
}

pub(crate) struct WatchCollector(UnboundedSender<ActorRef>);

impl WatchCollector {
  pub(crate) fn spawn(system: &mut ActorSystem) -> (ActorRef, UnboundedReceiver<ActorRef>) {
    let (tx, rx) = unbounded_channel();
    (system.actor_of(Props::new(move || Self(tx.clone()))), rx)
  }
}

impl Actor for WatchCollector {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(target) = message.downcast_ref::<ActorRef>() {
      context.watch(target)?;
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.0.send(terminated.target().clone()).expect("watch channel open");
    }
    Ok(())
  }
}

/// Starts a system without log output on the runtime of the caller.
pub(crate) fn start_silent_system(name: &str) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(TokioRuntimeSetup::current());
  ActorSystem::create_with_setup(name, setup).expect("the system starts")
}

pub(crate) async fn end_system(system: &ActorSystem) {
  within_deadline("the actor system to stop", system.terminate()).await.expect("no report of the end failed");
}

pub(crate) async fn connect_tls(
  addr: SocketAddr,
  client_config: Arc<ClientConfig>,
  sni: &str,
) -> StreamDevice<Box<TlsStream<TcpStream>>> {
  let tcp = within_deadline("tcp connect", TcpStream::connect(addr)).await.expect("tcp connect");
  let connector = TlsConnector::from(client_config);
  let server_name = ServerName::try_from(sni.to_owned()).expect("valid SNI");
  let tls = within_deadline("tls handshake", connector.connect(server_name, tcp)).await.expect("tls connect");
  StreamDevice::new(Box::new(tls))
}

pub(crate) async fn lookup_device(hub: &ActorRef, id: &str) -> Option<ActorRef> {
  let timeout = Timeout::new(dilated(Duration::from_secs(5)));
  let reply = within_deadline(
    "lookup device",
    hub.ask_with_timeout(LookupDevice::new(EdgeDeviceId::new(id).expect("non-empty")), timeout),
  )
  .await
  .expect("lookup ask succeeded");
  reply.downcast_ref::<Option<ActorRef>>().expect("Option<ActorRef> reply").clone()
}
