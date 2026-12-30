// SPDX-License-Identifier: Apache-2.0

//! Tests of the `EdgeConfig` entry point.

use fraktor_edge::EdgeConfig;
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};

#[test]
fn each_configuration_selects_its_profile_and_keeps_queued_messages() {
  for (config, profile) in
    [(EdgeConfig::constrained(), EdgeProfile::constrained()), (EdgeConfig::standard(), EdgeProfile::standard())]
  {
    assert_eq!(config.profile(), profile);
    assert_eq!(config.offline_policy(), EdgeOfflinePolicy::DropNewest);
    let sensor = config.with_offline_policy(EdgeOfflinePolicy::DropOldest);
    assert_eq!((sensor.profile(), sensor.offline_policy()), (profile, EdgeOfflinePolicy::DropOldest));
  }
}

#[cfg(all(feature = "client", feature = "gateway"))]
mod session {
  use std::collections::VecDeque;

  use fraktor_edge::EdgeConfig;
  use fraktor_edge_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState};
  use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage, EdgeTellOutcome};
  use fraktor_edge_port::{frame::EdgeFrame, EdgeClockPort, EdgeLinkError, EdgeLinkPort, EdgeTimerPort};

  /// Frames sent in one direction of a link.
  #[derive(Default)]
  struct Wire(VecDeque<EdgeFrame>);

  impl EdgeLinkPort for Wire {
    fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
      self.0.push_back(frame.clone());
      Ok(())
    }

    fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
      Ok(self.0.pop_front())
    }

    fn close(&mut self) {
      self.0.clear();
    }
  }

  struct StoppedTime;

  impl EdgeClockPort for StoppedTime {
    fn now_millis(&self) -> u64 {
      0
    }
  }

  impl EdgeTimerPort for StoppedTime {
    fn arm(&mut self, _deadline_millis: u64) {}
  }

  #[test]
  fn both_entry_points_apply_each_configuration_and_talk_to_each_other() {
    let message = |number: u16| EdgeMessage::new(EdgeActorId::new(3), number.to_be_bytes().to_vec());
    for (base, other) in
      [(EdgeConfig::constrained(), EdgeConfig::standard()), (EdgeConfig::standard(), EdgeConfig::constrained())]
    {
      let capacity = base.profile().max_offline_queue();
      for (policy, outcome, oldest) in [
        (EdgeOfflinePolicy::DropNewest, EdgeTellOutcome::Dropped, 0),
        (EdgeOfflinePolicy::DropOldest, EdgeTellOutcome::QueuedAfterEviction(message(0)), 1),
      ] {
        let config = base.with_offline_policy(policy);
        let (mut client, mut proxy) = (config.client_bridge(), config.gateway_proxy());
        let (mut up, mut down) = (Wire::default(), Wire::default());
        for number in 0..capacity {
          assert_eq!(client.tell(&message(number), &mut up), Ok(EdgeTellOutcome::Queued));
          assert_eq!(proxy.tell(&message(number), &mut down), Ok(EdgeTellOutcome::Queued));
        }
        assert_eq!(client.tell(&message(capacity), &mut up), Ok(outcome.clone()));
        assert_eq!(proxy.tell(&message(capacity), &mut down), Ok(outcome));
        assert_eq!(proxy.drain_queued()[0], message(oldest));

        let mut peer = other.gateway_proxy();
        client.connect(&StoppedTime, &mut StoppedTime).expect("connect");
        client.on_link_opened(&mut up).expect("send the handshake");
        let handshake = up.0.pop_front().expect("a handshake frame");
        peer.on_inbound(&handshake, &mut down).expect("accept");
        let ack = down.0.pop_front().expect("an acknowledgement");
        client.on_inbound(&ack, &mut up).expect("open");
        assert_eq!((client.state(), peer.state()), (EdgeSessionState::Active, EdgeSessionState::Active));

        while let Some(frame) = up.0.pop_front() {
          peer.on_inbound(&frame, &mut down).expect("deliver");
        }
        assert_eq!(peer.drain_delivered(), (oldest..oldest + 8).map(message).collect::<Vec<_>>());
      }
    }
  }
}

#[cfg(all(feature = "gateway", feature = "tokio"))]
mod tokio_gateway {
  use std::{env, sync::Arc, time::Duration};

  use fraktor_actor::adaptor::TokioRuntimeSetup;
  use fraktor_actor_kernel::kernel::{
    actor::{
      actor_ref::ActorRef,
      actor_system::{configuration::LoggingSettings, ActorSystem},
      logging::LogLevel,
      setup::ActorSystemSetup,
      supervision::ActorError,
      Actor, ActorContext, Props,
    },
    message::Message,
  };
  use fraktor_edge::EdgeConfig;
  use fraktor_edge_adaptor_tokio::hub::EdgeDeviceId;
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
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::mpsc::{unbounded_channel, UnboundedSender},
    time::timeout,
  };
  use tokio_rustls::TlsConnector;

  struct Receiver(UnboundedSender<(ActorRef, EdgeMessage)>);

  impl Actor for Receiver {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(edge_message) = message.downcast_ref::<EdgeMessage>() {
        self.0.send((context.sender(), edge_message.clone())).expect("receiver channel open");
      }
      Ok(())
    }
  }

  fn dilated(duration: Duration) -> Duration {
    let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
      .ok()
      .and_then(|value| value.trim().parse::<f64>().ok())
      .filter(|factor| factor.is_finite())
      .map_or(1.0, |factor| factor.max(1.0));
    duration.mul_f64(factor)
  }

  #[tokio::test]
  async fn edge_config_wires_tokio_gateway_hub_with_tcp_and_tls() {
    let certified = generate_simple_self_signed(vec!["bundle.edge.local".to_owned()]).expect("cert");
    let cert_der: CertificateDer<'static> = certified.cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(certified.key_pair.serialize_der().into());
    #[expect(deprecated, reason = "ring crypto provider avoids CMake/aws-lc-sys builds in test fixtures")]
    let provider = Arc::new(ring::default_provider());
    let server_config = Arc::new(
      ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .expect("server versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der)
        .expect("server cert"),
    );
    let mut roots = RootCertStore::empty();
    roots.add(cert_der).expect("add cert");
    let client_config = Arc::new(
      ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("client versions")
        .with_root_certificates(roots)
        .with_no_client_auth(),
    );

    for config in [EdgeConfig::constrained(), EdgeConfig::standard()] {
      let single_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind single");
      let tcp_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tcp");
      let tls_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tls");
      let tcp_addr = tcp_listener.local_addr().expect("tcp addr");
      let tls_addr = tls_listener.local_addr().expect("tls addr");
      let runtime = Handle::current();
      let setup = ActorSystemSetup::empty()
        .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
        .with_setup(TokioRuntimeSetup::new(runtime.clone()));
      let mut system = ActorSystem::create_with_setup("edge-bundle-tokio", setup).expect("the system starts");
      let (tx, mut rx) = unbounded_channel();
      let receiver = system.actor_of(Props::new(move || Receiver(tx.clone())));
      let _single =
        system.actor_of(config.tokio_gateway(single_listener, runtime.clone(), receiver.clone()).into_props());
      let hub_props = config
        .tokio_gateway_hub(runtime, receiver)
        .with_tcp_listener(tcp_listener)
        .with_tls_listener(tls_listener, Arc::clone(&server_config))
        .with_authenticator(|peer| {
          if peer.is_tls() {
            peer.server_name().and_then(EdgeDeviceId::new)
          } else {
            EdgeDeviceId::new("bundle-tcp")
          }
        })
        .into_props();
      let _hub = system.actor_of(hub_props);

      let codec = EdgeWireCodec::new(config.profile());
      let mut handshake_bytes = Vec::new();
      codec
        .encode(&EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8]), &mut handshake_bytes)
        .expect("encode");
      let mut data_bytes = Vec::new();
      codec.encode(&EdgeFrame::new(2, EdgeFrameKind::Data, vec![0, 0, 0, 1, 9]), &mut data_bytes).expect("encode");

      // Raw TCP client
      let mut raw =
        timeout(dilated(Duration::from_secs(5)), TcpStream::connect(tcp_addr)).await.expect("t").expect("tcp");
      raw.write_all(&handshake_bytes).await.expect("write");
      raw.write_all(&data_bytes).await.expect("write");

      // TLS client
      let tls_tcp =
        timeout(dilated(Duration::from_secs(5)), TcpStream::connect(tls_addr)).await.expect("t").expect("tcp");
      let sni = ServerName::try_from("bundle.edge.local".to_owned()).expect("sni");
      let mut tls =
        timeout(dilated(Duration::from_secs(5)), TlsConnector::from(Arc::clone(&client_config)).connect(sni, tls_tcp))
          .await
          .expect("t")
          .expect("tls");
      tls.write_all(&handshake_bytes).await.expect("write");
      tls.write_all(&data_bytes).await.expect("write");
      tls.flush().await.expect("flush");

      let mut decoder = EdgeFrameDecoder::new(config.profile());
      let mut buf = [0_u8; 64];
      let n = timeout(dilated(Duration::from_secs(5)), tls.read(&mut buf)).await.expect("t").expect("read");
      decoder.push(&buf[..n]);
      assert_eq!(decoder.next_frame().expect("decode").map(|frame| frame.kind()), Some(EdgeFrameKind::HandshakeAck));

      let first = timeout(dilated(Duration::from_secs(5)), rx.recv()).await.expect("t").expect("msg1");
      let second = timeout(dilated(Duration::from_secs(5)), rx.recv()).await.expect("t").expect("msg2");
      assert_ne!(first.0, second.0, "TCP and TLS clients get distinct proxy ActorRefs");
      assert_eq!(first.1, EdgeMessage::new(EdgeActorId::new(1), vec![9]));
      assert_eq!(second.1, EdgeMessage::new(EdgeActorId::new(1), vec![9]));

      raw.shutdown().await.expect("shutdown");
      tls.shutdown().await.expect("shutdown");
      timeout(dilated(Duration::from_secs(5)), system.terminate()).await.expect("the system ends within the limit");
    }
  }
}
