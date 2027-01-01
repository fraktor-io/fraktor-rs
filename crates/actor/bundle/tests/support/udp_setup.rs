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
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the tests of the two UDP extensions share.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_adaptor_std::dns::SystemNetworkInterfaces;
use fraktor_actor_adaptor_std::id::RandomIdGenerator;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  bytes::byte_string::ByteString,
  io::dns::client::{Answer, DnsQuestion},
  io::dns::resolver::AsyncDnsResolver,
  io::dns::settings::{
    DnsSettingsConfig, DnsSettingsValues, NameserversSetting, NdotsSetting, SearchDomainsSetting, TtlSetting,
  },
  io::dns::SimpleDnsCache,
  io::manager_ref,
  io::udp::protocol::{Bind, Send, UdpCommand, UdpEvent},
  io::udp::{UdpExtensionId, UdpSettings, UdpSettingsConfig},
  io::DnsExtensionId,
  message::Message,
  sync::SpinLockFactory,
};
use fraktor_actor_port::dns::{resolv_conf::ResolvConf, HostDnsConfiguration};
use fraktor_actor_port::id::IdGeneratorPolicy;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use super::UdpNet;

pub fn wait() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

pub fn address(port: u16) -> SocketAddr {
  (Ipv4Addr::LOCALHOST, port).into()
}

pub fn bytes(text: &str) -> ByteString {
  ByteString::from_string(text)
}

/// The host is not read, because the configuration names every value.
struct NoHost;

impl HostDnsConfiguration for NoHost {
  fn name_servers(&self) -> Option<Vec<SocketAddr>> {
    None
  }

  fn resolv_conf(&self) -> Option<ResolvConf> {
    None
  }
}

/// A name server that knows no name.
struct NoNames;

impl Actor for NoNames {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let question = message.downcast_ref::<DnsQuestion>().expect("a resolver only asks");
    context.sender().tell(Answer::new(question.id(), Vec::new()), context.self_ref());
    Ok(())
  }
}

/// The asynchronous resolver, whose only name server knows no name.
pub fn dns() -> DnsExtensionId {
  let config = DnsSettingsConfig::new(
    NameserversSetting::List(vec!["192.0.2.1".into()]),
    wait(),
    SearchDomainsSetting::List(Vec::new()),
    NdotsSetting::Value(1),
    TtlSetting::Forever,
    TtlSetting::Never,
    "thread-local-random",
  );
  let settings = DnsSettingsValues::new(&config, &NoHost).expect("the configuration names every value");
  let cache = Arc::new(SimpleDnsCache::new(Arc::new(SystemClock::new()), &SpinLockFactory));
  let ids = RandomIdGenerator::new(IdGeneratorPolicy::ThreadLocalRandom).expect("the policy needs no seed");
  let ask = |context: &mut ActorContext<'_>, _: &[SocketAddr]| {
    vec![context.actor_of(Props::new(|| NoNames), "client").expect("the resolver has no other child of the name")]
  };
  let resolver = AsyncDnsResolver::props(
    Arc::new(settings),
    Arc::clone(&cache),
    ask,
    Arc::new(ids),
    Arc::new(SystemNetworkInterfaces),
  );
  DnsExtensionId::new(cache, resolver)
}

/// The settings of `config`.
pub fn settings(config: UdpSettingsConfig) -> UdpSettings {
  UdpSettings::try_from(config).expect("the test has valid settings")
}

/// UDP on a network in memory.
pub struct UdpSetup {
  pub spec: FraktorSpec,
  pub net: UdpNet,
  pub io: ActorRef,
}

impl UdpSetup {
  pub fn new(name: &str, settings: UdpSettings) -> Self {
    let mut spec = FraktorSpec::new(name);
    let net = UdpNet::default();
    net.state().is_running = true;
    let id = UdpExtensionId::new(settings, Box::new(net.clone())).with_dns(dns());
    let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
    Self { spec, net, io }
  }

  pub fn probe(&mut self) -> TestProbe {
    TestProbe::new(self.spec.system_mut())
  }

  /// Binds `address` for `handler`, and returns the address and the listener. Mirrors `bindUdp`.
  pub fn bind(&mut self, address: SocketAddr, handler: &TestProbe) -> (SocketAddr, ActorRef) {
    let mut commander = self.probe();
    commander.send(&self.io, UdpCommand::Bind(Bind::new(handler.ref_handle(), address)));
    let answer = commander.receive_one(wait()).expect("a bind is answered");
    match answer.message().downcast_ref::<UdpEvent>() {
      | Some(UdpEvent::Bound(local)) => (*local, answer.sender().clone()),
      | other => panic!("{other:?} is no bound listener"),
    }
  }
}

pub fn send(payload: &ByteString, target: SocketAddr) -> UdpCommand {
  UdpCommand::Send(Send::new(payload.clone(), target))
}

/// Expects a datagram with `payload`, and returns who sent it.
pub fn expect_received(handler: &mut TestProbe, payload: &ByteString) -> SocketAddr {
  match handler.expect_msg_type_within::<UdpEvent>(wait()) {
    | UdpEvent::Received { data, sender } => {
      assert_eq!(data, *payload);
      sender
    },
    | other => panic!("{other:?} is no datagram"),
  }
}

/// Unbinds a listener, and waits until its socket is closed.
pub fn unbind(listener: &ActorRef, commander: &mut TestProbe) {
  commander.send(listener, UdpCommand::Unbind);
  let answer = commander.expect_msg_type_within::<UdpEvent>(wait());
  assert!(matches!(answer, UdpEvent::Unbound), "{answer:?}");
}
