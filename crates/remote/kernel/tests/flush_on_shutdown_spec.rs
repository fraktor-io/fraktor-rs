// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `FlushOnShutdownSpec.scala` (Pekko v2.0.0) on the [`FlushOnShutdown`] actor and two real associations.
//! The transport between the two systems is missing (#453), so the test carries the messages.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

mod flush_on_shutdown {
  mod replay;
}

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef, error::IllegalArgumentException, supervision::ActorError,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, RoutedSend, RoutedSendOutcome},
  control::{HandshakeRsp, UniqueAddress},
  flush::{FlushCompletion, FlushOnShutdown, FlushedAssociation},
  handshake::HandshakeTransportSettings,
  serialization::artery::ActorSystemTerminatingAck,
};
use fraktor_remote_kernel_domain::association_state::OutboundMessageKind;
use support::TestNode;

fn address(system: &str, port: u16) -> Address {
  Address::with_host_port("pekko", system, "127.0.0.1", port)
}

fn local() -> UniqueAddress {
  UniqueAddress::new(address("local", 25520), 1)
}

/// An association of the registry. Its messages are texts, and `HINT` is the termination hint.
struct Association {
  registry: Arc<Mutex<AssociationRegistry<&'static str>>>,
  id: u32,
}

const HINT: &str = "ActorSystemTerminating";

impl FlushedAssociation for Association {
  fn send_termination_hint(&self, _reply_to: &ActorRef) -> Result<u32, ActorError> {
    let mut registry = self.registry.lock().expect("registry");
    Ok(registry.association_mut(self.id).expect("association").send_termination_hint(&HINT))
  }

  fn unique_remote_address(&self) -> Option<UniqueAddress> {
    self.registry.lock().expect("registry").association(self.id).expect("association").unique_remote_address()
  }
}

fn send(
  registry: &mut AssociationRegistry<&'static str>,
  to: &Address,
  path: &str,
  payload_len: usize,
  message: &'static str,
) {
  let kind = OutboundMessageKind::UserMessage;
  let send = RoutedSend { kind, path, path_uid: 0, selection: &[], payload_len, message };
  assert!(matches!(registry.send_routed(to.clone(), send, 1), Ok(RoutedSendOutcome::Queued(_))));
}

#[test]
fn flush_messages_enqueued_before_shutdown() {
  let peer = UniqueAddress::new(address("remote", 25521), 2);
  let mut registry = AssociationRegistry::new(local(), HandshakeTransportSettings::DEFAULT.control_lane());
  let id = registry.ensure_association(peer.address().clone(), 0);
  registry.receive_handshake_rsp(&HandshakeRsp::new(peer.clone()), 0);
  for message in ["msg1", "msg2", "msg3"] {
    send(&mut registry, peer.address(), "/user/receiver", 4, message);
  }
  let registry = Arc::new(Mutex::new(registry));

  let mut node = TestNode::driven("local");
  let done = FlushCompletion::new();
  let association = Arc::new(Association { registry: Arc::clone(&registry), id });
  let props = FlushOnShutdown::props(done.clone(), Duration::from_secs(1), vec![association]).expect("an association");
  let flush = node.system.system_actor_of(props, "remoteFlushOnShutdown").expect("a free name");
  node.system.run_until_idle();

  let queued = registry.lock().expect("registry").association_mut(id).expect("association").router_mut().drain_all();
  assert_eq!(queued.iter().filter(|message| **message != HINT).collect::<Vec<_>>(), [&"msg1", &"msg2", &"msg3"]);
  assert_eq!(queued.last(), Some(&HINT), "the hint follows the messages on their lane");
  let hints = queued.iter().filter(|message| **message == HINT).count();
  for hint in 1..=hints {
    assert_eq!(done.outcome(), None, "{hint} of {hints} hints are not acknowledged");
    flush.tell(ActorSystemTerminatingAck::new(peer.clone()), node.system.dead_letters());
    node.system.run_until_idle();
  }
  assert_eq!(done.outcome(), Some(Ok(())));
}

// `Association.scala:530-546`: a quarantined association gets no hint, so nobody waits for its peer.
#[test]
fn a_quarantined_association_is_not_waited_for() {
  let peer = UniqueAddress::new(address("remote", 25521), 2);
  let mut registry = AssociationRegistry::new(local(), HandshakeTransportSettings::DEFAULT.control_lane());
  let id = registry.ensure_association(peer.address().clone(), 0);
  registry.receive_handshake_rsp(&HandshakeRsp::new(peer.clone()), 0);
  registry.quarantine_uid(id, peer.uid(), false);
  let association = Arc::new(Association { registry: Arc::new(Mutex::new(registry)), id });

  let mut node = TestNode::driven("local");
  let done = FlushCompletion::new();
  let props = FlushOnShutdown::props(done.clone(), Duration::from_secs(1), vec![association]).expect("an association");
  node.system.system_actor_of(props, "remoteFlushOnShutdown").expect("a free name");
  node.system.run_until_idle();
  assert_eq!(done.outcome(), Some(Ok(())));
}

// `FlushOnShutdown.scala:31-34`.
#[test]
fn a_flush_needs_an_association() {
  let refused = FlushOnShutdown::props(FlushCompletion::new(), Duration::from_secs(1), Vec::new()).err();
  assert_eq!(refused, Some(IllegalArgumentException::new("requirement failed".to_owned())));
}
