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
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::scheduler::{Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::io::dns::dns_protocol::Resolve;
use fraktor_actor_kernel::kernel::io::dns::resolver::AsyncDnsResolver;
use fraktor_actor_kernel::kernel::io::dns::settings::{
  DnsSettingsConfig, DnsSettingsValues, NameserversSetting, NdotsSetting, SearchDomainsSetting, TtlSetting,
};
use fraktor_actor_kernel::kernel::io::dns::SimpleDnsCache;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::dns::{resolv_conf::ResolvConf, HostDnsConfiguration};
use fraktor_actor_port::id::IdGenerator;
use fraktor_actor_port::{Clock, ExecutionFailure};

use super::stepped_scheduler::SteppedScheduler;

const RESOLVE_TIMEOUT: Duration = Duration::from_millis(300);

/// Runs each task at once.
struct InPlace;

impl TaskExecutor for InPlace {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

struct NoHost;

impl HostDnsConfiguration for NoHost {
  fn name_servers(&self) -> Option<Vec<SocketAddr>> {
    None
  }

  fn resolv_conf(&self) -> Option<ResolvConf> {
    None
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
    let mut system = system_in_place(&scheduler);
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
    let props =
      AsyncDnsResolver::props(Arc::new(values(settings)), Arc::clone(&cache), move |_, _| clients.clone(), ids);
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

fn system_in_place(scheduler: &Arc<SteppedScheduler>) -> ActorSystem {
  let supplied = Arc::clone(scheduler);
  // The guardians run in place too: from a thread of their own they would start the resolver during the walk.
  let mut dispatchers = DispatchSettings::new();
  dispatchers.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty()
    .with_setup(dispatchers)
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InPlace)))
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::<SteppedScheduler>::clone(&supplied) as Arc<dyn Scheduler>));
  ActorSystem::with_setup("DnsResolverWalk", Arc::new(ChannelBoundary::new()), setup)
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
