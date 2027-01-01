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

//! A real `AsyncDnsResolver` that a replay runs one step at a time.
//!
//! Every task runs in place and the walk moves the clock, so a step is over when its call returns. The DNS
//! clients only note what they get, and the walk replies in their name.

use std::mem::take;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::io::dns::dns_protocol::Resolve;
use fraktor_actor_kernel::kernel::io::dns::resolver::AsyncDnsResolver;
use fraktor_actor_kernel::kernel::io::dns::settings::{
  DnsSettingsConfig, DnsSettingsValues, NameserversSetting, NdotsSetting, SearchDomainsSetting, TtlSetting,
};
use fraktor_actor_kernel::kernel::io::dns::SimpleDnsCache;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::dns::{resolv_conf::ResolvConf, HostDnsConfiguration, NetworkInterfaces};
use fraktor_actor_port::id::IdGenerator;
use fraktor_actor_port::Clock;

use super::stepped_scheduler::SteppedScheduler;
use super::system_in_place::system_in_place;

const RESOLVE_TIMEOUT: Duration = Duration::from_millis(300);

struct NoHost;

impl HostDnsConfiguration for NoHost {
  fn name_servers(&self) -> Option<Vec<SocketAddr>> {
    None
  }

  fn resolv_conf(&self) -> Option<ResolvConf> {
    None
  }
}

/// The interfaces of `dns_resolution_contract.qnt`, each with its index. `every` has the address last that a
/// site-local literal needs.
struct ModelInterfaces;

impl NetworkInterfaces for ModelInterfaces {
  fn ipv6_addresses(&self, name: &str) -> Vec<(Ipv6Addr, u32)> {
    let link_local = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 9);
    let site_local = Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 9);
    let other = Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 9);
    match name {
      | "link" => vec![(link_local, 11)],
      | "site" => vec![(site_local, 12)],
      | "other" => vec![(other, 13)],
      | "every" => vec![(other, 14), (link_local, 14), (site_local, 14)],
      | _ => Vec::new(),
    }
  }
}

/// How the resolver of a walk is configured.
pub struct WalkSettings {
  pub servers: usize,
  pub search_domains: Vec<String>,
  pub positive_ttl: TtlSetting,
  pub negative_ttl: TtlSetting,
}

/// A message that a DNS client got.
pub struct Asked {
  pub server: usize,
  pub message: Message,
  pub sender: ActorRef,
}

type Inbox<T> = Arc<Mutex<Vec<T>>>;

/// The system, the resolver and everybody around it.
pub struct DnsResolverWalk {
  system: ActorSystem,
  scheduler: Arc<SteppedScheduler>,
  resolver: ActorRef,
  pub cache: Arc<SimpleDnsCache>,
  asked: Inbox<Asked>,
  /// The askers by name, each with what it was told.
  askers: Vec<(&'static str, ActorRef, Inbox<Message>)>,
}

impl DnsResolverWalk {
  pub fn new(settings: WalkSettings, askers: &[&'static str], ids: Arc<dyn IdGenerator>) -> Self {
    let scheduler = SteppedScheduler::new();
    let mut system = system_in_place("DnsResolverWalk", &scheduler);
    let asked = Inbox::<Asked>::default();
    let clients: Vec<_> = (0..settings.servers)
      .map(|server| {
        let asked = Arc::clone(&asked);
        system.function_ref("client", move |sender: Option<&ActorRef>, message| {
          let sender = sender.expect("a DNS client is asked").clone();
          asked.lock().unwrap().push(Asked { server, message, sender });
        })
      })
      .collect();
    let askers = askers
      .iter()
      .map(|name| {
        let told = Inbox::<Message>::default();
        let inbox = Arc::clone(&told);
        let asker = system.function_ref(name, move |_: Option<&ActorRef>, message| inbox.lock().unwrap().push(message));
        (*name, asker, told)
      })
      .collect();
    let clock: Arc<dyn Clock> = Arc::<SteppedScheduler>::clone(&scheduler);
    let cache = Arc::new(SimpleDnsCache::new(clock, &SpinLockFactory));
    let (settings, interfaces) = (Arc::new(values(settings)), Arc::new(ModelInterfaces));
    let props = AsyncDnsResolver::props(settings, Arc::clone(&cache), move |_, _| clients.clone(), ids, interfaces);
    let resolver = system.actor_of(props);
    system.run_until_idle();
    Self { system, scheduler, resolver, cache, asked, askers }
  }

  /// Forgets what the step before showed, and returns what the clients got since then.
  pub fn take_asked(&self) -> Vec<Asked> {
    take(&mut self.asked.lock().unwrap())
  }

  /// Returns what `asker` was told since the last call.
  pub fn take_told(&self, asker: &str) -> Vec<Message> {
    take(&mut self.asker(asker).2.lock().unwrap())
  }

  pub fn resolve(&mut self, asker: &str, request: Resolve) {
    self.resolver.tell(request, self.asker(asker).1.clone());
    self.system.run_until_idle();
  }

  /// Replies to a question in the name of its DNS client.
  pub fn reply(&mut self, to: &ActorRef, reply: impl Send + Sync + 'static) {
    to.tell(reply, self.system.dead_letters());
    self.system.run_until_idle();
  }

  /// Lets `1 / parts` of the resolve timeout pass.
  pub fn let_time_pass(&mut self, parts: u32) {
    self.scheduler.advance_until(self.scheduler.monotonic() + RESOLVE_TIMEOUT / parts);
    self.system.run_until_idle();
  }

  fn asker(&self, name: &str) -> &(&'static str, ActorRef, Inbox<Message>) {
    self.askers.iter().find(|(known, ..)| *known == name).expect("an asker of the walk")
  }
}

fn values(settings: WalkSettings) -> DnsSettingsValues {
  let server =
    |place: usize| IpAddr::V4(Ipv4Addr::new(192, 0, 2, u8::try_from(place).expect("few servers"))).to_string();
  let config = DnsSettingsConfig::new(
    NameserversSetting::List((1..=settings.servers).map(server).collect()),
    RESOLVE_TIMEOUT,
    SearchDomainsSetting::List(settings.search_domains),
    NdotsSetting::Value(1),
    settings.positive_ttl,
    settings.negative_ttl,
    "thread-local-random",
  );
  DnsSettingsValues::new(&config, &NoHost).expect("the configuration names every value")
}
