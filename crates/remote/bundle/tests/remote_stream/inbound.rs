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

//! Two transports over loopback sockets: delivery, restarts, timers and the shutdown
//! (`ArteryTcpTransport.scala:244-524`, `ArteryTransport.scala:609-744`, `Association.scala:649-747`).

use std::{
  cell::RefCell,
  future::{ready, Future},
  net::{Ipv4Addr, TcpListener, TcpStream},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, supervision::ActorError};
use fraktor_remote_adaptor_std::tls::RustlsEngineProvider;
use fraktor_remote_domain::{
  association_state::{OutboundSendDecision, RemoteUidState},
  framing::StreamId,
};
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::{AdvancedValues, ArterySettings},
    outbound::TimedAssociation,
    transport::TransportAssociation,
  },
  control::UniqueAddress,
  flush::FlushedAssociation,
};
use rustls::version::TLS13;

use super::{
  super::remote_tls::{dilated, patience, Certificates, Engines},
  drain, eventually,
  inbound_site::{Site, POISON},
  is_over_in_time,
  node::settings,
  outbound::wire,
  reset, Adaptor, Node, Peer, Seen,
};

/// An association that is unused at the first look at it, and in use from then on.
#[derive(Default)]
struct UsedDuringCheck {
  learns_uid: bool,
  checks: AtomicUsize,
  is_removed: AtomicBool,
}

impl TimedAssociation for UsedDuringCheck {
  fn last_used_nanos(&self) -> u64 {
    if self.learns_uid || self.checks.load(Ordering::SeqCst) == 0 {
      0
    } else {
      u64::MAX
    }
  }

  fn uid_state(&self) -> RemoteUidState {
    let is_first = self.checks.fetch_add(1, Ordering::SeqCst) == 0;
    if self.learns_uid && !is_first {
      RemoteUidState::UidKnown
    } else {
      RemoteUidState::UidUnknown
    }
  }

  fn quarantine(&self, reason: String) {
    panic!("{reason}");
  }
}

impl FlushedAssociation for UsedDuringCheck {
  fn send_termination_hint(&self, _: &ActorRef) -> Result<u32, ActorError> {
    Ok(0)
  }

  fn unique_remote_address(&self) -> Option<UniqueAddress> {
    None
  }
}

impl TransportAssociation for UsedDuringCheck {
  fn streams_completed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
    Box::pin(ready(()))
  }

  fn removed_after_quarantined(&self) {
    self.is_removed.store(true, Ordering::SeqCst);
  }
}

const ADAPTORS: [Adaptor; 2] = [Adaptor::Std, Adaptor::Tokio];
const CONTROL: usize = OutboundSendDecision::CONTROL_QUEUE_INDEX;
const LARGE: usize = OutboundSendDecision::LARGE_QUEUE_INDEX;
const ORDINARY: usize = OutboundSendDecision::ORDINARY_QUEUE_INDEX;
const QUEUES: [(StreamId, usize); 3] =
  [(StreamId::Control, CONTROL), (StreamId::Ordinary, ORDINARY), (StreamId::Large, LARGE)];

fn short() -> Duration {
  dilated(Duration::from_millis(200))
}

fn plain(change: impl FnOnce(&mut AdvancedValues)) -> ArterySettings {
  settings(false, |values| {
    values.outbound_restart_backoff = dilated(Duration::from_millis(20));
    change(values);
  })
}

/// Sends the frames of `messages` on a connection of `stream`.
fn send(site: &Site, stream: StreamId, messages: &[&[u8]]) -> Peer {
  let peer = Peer::new(TcpStream::connect((Ipv4Addr::LOCALHOST, site.port)).expect("a connection"), None);
  peer.send(&wire(stream, messages));
  peer
}

#[test]
fn deliver_from_one_transport_to_another() {
  let certificates = Certificates::new();
  for adaptor in ADAPTORS {
    for is_tls in [false, true] {
      let engines = is_tls.then(|| {
        Arc::new(RustlsEngineProvider::new(
          certificates.server_config(&certificates.server, &TLS13),
          certificates.client_config(Some(&certificates.client), &TLS13),
        )) as Engines
      });
      let node = Node::start(adaptor);
      let start = || Site::start(&node, settings(is_tls, |_| {}), engines.clone(), true);
      let (here, there) = (start(), start());
      let link = here.associate(&node, there.port);
      for (stream, queue) in QUEUES {
        // The first byte is the lane of an ordinary message, and each lane keeps its order.
        let messages: Vec<Vec<u8>> = (0..200_u8).map(|number| vec![1, number]).chain([vec![2; 70_000]]).collect();
        messages.iter().for_each(|message| link.send(queue, message));
        eventually("a message is missing", || there.told.on(stream).len() == messages.len());
        let mut received = there.told.on(stream);
        received.sort_by_key(|message| message[0]);
        assert_eq!(received, messages, "{adaptor:?}, TLS {is_tls}, {stream:?}");
      }
      assert_eq!((there.told.restarts(), link.restarts()), (vec![], vec![]));
      assert_eq!(here.told.on(StreamId::Control), Vec::<Vec<u8>>::new(), "an answer without a question");
    }
  }
}

#[test]
fn a_broken_connection_leaves_the_others_alone() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let site = Site::start(&node, plain(|_| {}), None, true);
    let good = send(&site, StreamId::Ordinary, &[b"one"]);
    let broken = Peer::new(TcpStream::connect((Ipv4Addr::LOCALHOST, site.port)).expect("a connection"), None);
    broken.send(b"GET / HTTP/1.1\r\n\r\n");
    eventually("the broken connection stays open", || broken.seen() != Seen::Nothing);
    good.send(&wire(StreamId::Ordinary, &[b"two"])[5..]);
    eventually("the good connection is lost", || site.told.on(StreamId::Ordinary).len() == 2);
    assert_eq!((site.told.restarts(), good.seen(), good.len()), (vec![], Seen::Nothing, 0), "{adaptor:?}");
  }
}

#[test]
fn drop_large_messages_without_a_destination() {
  let node = Node::start(Adaptor::Std);
  let site = Site::start(&node, plain(|_| {}), None, false);
  let large = send(&site, StreamId::Large, &[b"one", b"two"]);
  eventually("no warning", || site.told.dropped_large() == 2);
  assert_eq!((site.told.on(StreamId::Large), large.seen()), (vec![], Seen::Nothing));
}

/// `attachInboundStreamRestart` (`ArteryTransport.scala:609-641`).
#[test]
fn restart_all_streams_after_a_failure_up_to_the_limit() {
  for adaptor in ADAPTORS {
    for lanes in [1, 4] {
      let node = Node::start(adaptor);
      let settings = plain(|values| {
        values.inbound_max_restarts = 1;
        values.inbound_restart_timeout = patience() * 10;
        values.inbound_lanes = lanes;
      });
      let site = Site::start(&node, settings, None, true);
      let control = send(&site, StreamId::Control, &[b"before"]);
      eventually("no message", || site.told.on(StreamId::Control).len() == 1);
      let poisoned = send(&site, StreamId::Ordinary, &[POISON]);
      for connection in [&control, &poisoned] {
        eventually("a connection outlives the streams", || connection.seen() != Seen::Nothing);
      }
      // A connection that comes too early goes with the old streams.
      let again = RefCell::new(Vec::new());
      eventually("the streams do not run again", || {
        again.borrow_mut().extend(site.probe(b"after"));
        site.told.on(StreamId::Control).contains(&b"after".to_vec())
      });
      assert_eq!((site.told.restarts().len(), site.told.terminations().len()), (1, 0), "{adaptor:?}, {lanes} lanes");
      again.into_inner().into_iter().for_each(reset);
      drop(send(&site, StreamId::Large, &[POISON]));
      eventually("the limit is not kept", || site.told.terminations().len() == 1);
      assert_eq!(site.told.restarts().len(), 1);
    }
  }
}

/// `ArteryTransport.scala:643-710`: the hint, its answers, the end of the streams, and the end of the listener.
#[test]
fn shut_down_after_the_peer_has_acknowledged() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let settings = plain(|values| values.shutdown_flush_timeout = patience() * 10);
    let (here, there) = (Site::start(&node, settings.clone(), None, true), Site::start(&node, settings, None, true));
    let link = here.associate(&node, there.port);
    drop(there.associate(&node, here.port));
    for (_, queue) in QUEUES {
      (0..100_u8).for_each(|number| link.send(queue, &[number]));
    }
    let shutdown = here.transport.shutdown();
    // Only the first call shuts down, and the others do not wait for it.
    node.block_on(async { here.transport.shutdown().await.expect("the second call") });
    node.block_on(async { shutdown.await.expect("the shutdown") });
    for (stream, _) in QUEUES {
      let (hints, messages): (Vec<_>, Vec<_>) = there.told.on(stream).into_iter().partition(|bytes| bytes.len() > 1);
      assert_eq!(hints, [b"ActorSystemTerminating".to_vec()], "{adaptor:?}, {stream:?}");
      let mut numbers: Vec<u8> = messages.concat();
      // The lanes of the ordinary stream do not wait for each other.
      numbers.sort_unstable();
      assert_eq!(numbers, (0..100).collect::<Vec<u8>>(), "{adaptor:?}, {stream:?}: a message is lost");
    }
    assert_eq!(here.told.on(StreamId::Control).len(), 3, "one answer for each queue");
    assert!(link.streams().offer(ORDINARY, vec![1]).is_err());
    assert_eq!(here.recorder.events().last().map(String::as_str), Some("transport_stopped:closed"));
    TcpListener::bind((Ipv4Addr::LOCALHOST, here.port)).expect("the address is free");
    assert!(here.told.restarts().is_empty() && there.told.restarts().is_empty());
  }
}

/// `FlushOnShutdown.scala:49-50`.
#[test]
fn shut_down_without_an_answer_after_the_flush_timeout() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let site = Site::start(&node, plain(|values| values.shutdown_flush_timeout = short()), None, true);
    // Nobody accepts there.
    let silent = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a listener");
    let link = site.associate(&node, silent.local_addr().expect("address").port());
    let connected = send(&site, StreamId::Control, &[b"one"]);
    eventually("no message", || site.told.on(StreamId::Control).len() == 1);
    node.block_on(async { site.transport.shutdown().await.expect("the shutdown") });
    eventually("the connection stays open", || connected.seen() != Seen::Nothing);
    assert!(TcpStream::connect((Ipv4Addr::LOCALHOST, site.port)).is_err(), "{adaptor:?}: it still listens");
    assert!(link.streams().offer(CONTROL, vec![1]).is_err());
    drain(&silent);
  }
}

/// The owner of the transport drops it without a shutdown (`ArteryTransport.scala:499-517`, #3868).
#[test]
fn end_the_connections_of_a_dropped_transport() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let (here, there) = (Site::start(&node, plain(|_| {}), None, true), Site::start(&node, plain(|_| {}), None, true));
    let link = here.associate(&node, there.port);
    link.send(CONTROL, b"one");
    eventually("no message", || there.told.on(StreamId::Control).len() == 1);
    let connected = send(&here, StreamId::Control, &[b"two"]);
    eventually("no message", || here.told.on(StreamId::Control).len() == 1);
    let (port, told, recorder) = (here.port, Arc::clone(&here.told), Arc::clone(&here.recorder));
    drop(here);
    eventually("the connection stays open", || connected.seen() != Seen::Nothing);
    assert!(is_over_in_time(link.streams().streams_completed()), "{adaptor:?}: a stream of the association goes on");
    assert!(link.streams().offer(CONTROL, vec![1]).is_err(), "{adaptor:?}: a stream may start again");
    eventually("the address is taken", || TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok());
    assert_eq!((told.restarts(), told.terminations(), link.restarts()), (vec![], vec![], vec![]), "{adaptor:?}");
    if adaptor == Adaptor::Std {
      assert!(recorder.events().iter().any(|event| event == "transport_stopped:closed"));
    }
  }
}

/// `Association.scala:687-747`.
#[test]
fn stop_idle_streams_until_the_next_message() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let settings = plain(|values| {
      values.tcp.connection_timeout = short();
      values.stop_idle_outbound_after = short();
    });
    let (here, there) = (Site::start(&node, settings.clone(), None, true), Site::start(&node, settings, None, true));
    let link = here.associate(&node, there.port);
    QUEUES.iter().for_each(|(_, queue)| link.send(*queue, b"before"));
    // The control stream only closes its connection.
    eventually("the streams do not stop", || link.restarts().len() == 2);
    assert!(!link.restarts().contains(&StreamId::Control), "{adaptor:?}");
    for (stream, queue) in QUEUES {
      link.send(queue, b"after");
      eventually("no message after the idle stop", || there.told.on(stream) == [b"before".to_vec(), b"after".to_vec()]);
    }
    assert_eq!(link.quarantines(), Vec::<String>::new());
  }
}

/// `Association.scala:695-708`, `655-661`.
#[test]
fn quarantine_a_peer_that_nobody_uses() {
  for (uid_state, after) in [
    // The quarantine stops the streams later.
    (RemoteUidState::UidKnown, RemoteUidState::UidQuarantined),
    // It is ignored without a UID, and the timer stops the streams itself.
    (RemoteUidState::UidUnknown, RemoteUidState::UidUnknown),
  ] {
    let node = Node::start(Adaptor::Std);
    let settings = plain(|values| {
      values.tcp.connection_timeout = short();
      values.stop_idle_outbound_after = short();
      values.quarantine_idle_outbound_after = short() * 2;
      values.stop_quarantined_after_idle = short();
    });
    let (here, there) = (Site::start(&node, settings.clone(), None, true), Site::start(&node, settings, None, true));
    let link = here.associate(&node, there.port);
    link.know_uid(uid_state);
    eventually("the control stream does not stop", || link.restarts().contains(&StreamId::Control));
    assert_eq!(link.quarantines().len(), 1, "the timer of a stopped association goes on");
    assert!(link.quarantines()[0].starts_with("Idle longer than quarantine-idle-outbound-after"));
    assert_eq!(link.uid_state(), after);
  }
}

/// `Association.scala:1210-1262`.
#[test]
fn remove_an_unused_association_unless_its_peer_is_known() {
  for (uid_state, is_removed) in
    [(RemoteUidState::UidKnown, false), (RemoteUidState::UidUnknown, true), (RemoteUidState::UidQuarantined, true)]
  {
    let node = Node::start(Adaptor::Std);
    let settings = plain(|values| values.remove_quarantined_association_after = short());
    let here = Site::start(&node, settings, None, true);
    let link = here.associate(&node, here.port);
    link.know_uid(uid_state);
    if is_removed {
      eventually("the association stays", || link.is_removed());
    } else {
      thread::sleep(short() * 4);
      assert!(!link.is_removed());
    }
    node.block_on(async { here.transport.shutdown().await.expect("the shutdown") });
  }
}

/// Somebody uses the association, or learns the UID of its peer, while the transport looks at it.
#[test]
fn keep_an_association_that_is_used_while_it_is_checked() {
  for learns_uid in [false, true] {
    let node = Node::start(Adaptor::Std);
    let settings = plain(|values| values.remove_quarantined_association_after = short());
    let here = Site::start(&node, settings, None, true);
    let association = Arc::new(UsedDuringCheck { learns_uid, ..UsedDuringCheck::default() });
    here.transport.add_association(Arc::clone(&association) as Arc<dyn TransportAssociation>).expect("running");
    let is_removed = || association.is_removed.load(Ordering::SeqCst);
    eventually("nobody checks the association", || is_removed() || association.checks.load(Ordering::SeqCst) >= 2);
    node.block_on(async { here.transport.shutdown().await.expect("the shutdown") });
    assert!(!is_removed(), "learns the UID: {learns_uid}");
  }
}

/// The scheduler refuses a delay that is too long.
#[test]
fn free_the_address_after_a_failed_start() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let settings = plain(|values| {
      values.remove_quarantined_association_after = Duration::from_secs(1000 * 24 * 60 * 60);
    });
    let (transport, port) = Site::fail_to_start(&node, &settings);
    TcpListener::bind((Ipv4Addr::LOCALHOST, port)).unwrap_or_else(|error| panic!("{adaptor:?}: {error}"));
    drop(transport);
  }
}

#[test]
fn drop_an_association_with_its_transport() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let settings = plain(|values| values.shutdown_flush_timeout = short());
    let site = Site::start(&node, settings, None, true);
    let link = Arc::downgrade(&site.associate(&node, site.port));
    node.block_on(async { site.transport.shutdown().await.expect("the shutdown") });
    drop(site);
    eventually("the association is still referenced", || link.upgrade().is_none());
  }
}
