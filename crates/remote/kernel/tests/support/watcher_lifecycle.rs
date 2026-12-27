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

//! Real actor and scheduler replay of remote_watcher_actor_lifecycle_contract.qnt.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  dead_letter::DeadLetter,
  setup::{ActorSystemSetup, SchedulerSetup},
  ActorContext, Props, Terminated,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_remote_kernel::kernel::{
  failure_detector::{DeadlineFailureDetector, FailureDetector, FailureDetectorRegistry},
  remote_watcher::{
    HeartbeatTick, ReapUnreachableTick, RemoteWatcherActor, RemoteWatcherSettings, WatchRemote, WatcherEffect,
    WatcherEffectSink, WatcherStats, WatcherStatsQuery,
  },
  serialization::artery::ArteryHeartbeatRsp,
};
use fraktor_remote_port::RemoteClockPort;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use super::{
  quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed},
  test_node::TestNode,
  test_time::TestTime,
  watcher_scheduler::{Fault, WatchScheduler},
};

#[derive(Clone, Default)]
struct Clock(Arc<AtomicU64>);

impl Clock {
  fn expire(&self) {
    self.0.store(2_000_000_000, Ordering::SeqCst);
  }
}

impl RemoteClockPort for Clock {
  fn now_nanos(&self) -> u64 {
    self.0.load(Ordering::SeqCst)
  }
}

#[derive(Debug)]
enum Event {
  Probe,
  Sample,
  Reply,
  Quarantine,
  Report,
  Warning,
  LateTick,
  Stopped,
}

struct Detector {
  inner: DeadlineFailureDetector<Clock>,
  events: Sender<Event>,
}

impl FailureDetector for Detector {
  fn is_available(&self) -> bool {
    self.inner.is_available()
  }
  fn is_monitoring(&self) -> bool {
    self.inner.is_monitoring()
  }
  fn heartbeat(&mut self) {
    self.inner.heartbeat();
    self.events.send(Event::Sample).unwrap();
  }
}

#[derive(Clone)]
struct Sink {
  events: Sender<Event>,
  child: ActorRef,
}

impl WatcherEffectSink for Sink {
  fn apply(&self, context: &mut ActorContext<'_>, effect: WatcherEffect) {
    let event = match effect {
      | WatcherEffect::SendWatch { watchee } => {
        assert_eq!(watchee, (&self.child).into());
        context.watch(&self.child).expect("watch registration");
        return;
      },
      | WatcherEffect::SendHeartbeat { .. } => Event::Probe,
      | WatcherEffect::ReWatch { .. } => Event::Reply,
      | WatcherEffect::Quarantine { uid: None, harmless: false, .. } => Event::Quarantine,
      | WatcherEffect::PublishAddressTerminated { .. } => Event::Report,
      | other => panic!("unexpected effect {other:?}"),
    };
    self.events.send(event).unwrap();
  }

  fn warn_disabled(&self, _: &ActorRef, _: &ActorRef, watching: bool) {
    assert!(watching, "only a WatchRemote command is issued");
    self.events.send(Event::Warning).unwrap();
  }
}

struct Monitor {
  node: TestNode,
  actor: ActorRef,
  child: ActorRef,
  client: ActorRef,
  stats: Receiver<WatcherStats>,
  events: Receiver<Event>,
  clock: Clock,
}

impl Monitor {
  fn start(mut node: TestNode, settings: RemoteWatcherSettings) -> Self {
    let (send, events) = mpsc::channel();
    let (report, stats) = mpsc::channel();
    let child = node.system.actor_of(Props::empty());
    let sink = Sink { events: send.clone(), child: child.clone() };
    let clock = Clock::default();
    let time = clock.clone();
    let samples = send.clone();
    let props = RemoteWatcherActor::props(
      settings,
      move || {
        let time = time.clone();
        let samples = samples.clone();
        FailureDetectorRegistry::new(move || Detector {
          inner: DeadlineFailureDetector::new(Duration::ZERO, Duration::from_secs(1), time.clone()).unwrap(),
          events: samples.clone(),
        })
      },
      sink,
    );
    let actor = node.system.system_actor_of(props, "remote-watcher").unwrap();
    let target = actor.clone();
    let client = node.system.function_ref("observer", move |_, message| {
      if let Some(value) = message.downcast_ref::<WatcherStats>() {
        report.send(*value).unwrap();
      } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        let tick = letter.message().is::<HeartbeatTick>() || letter.message().is::<ReapUnreachableTick>();
        if letter.recipient() == &target && tick {
          send.send(Event::LateTick).unwrap();
        }
      } else if message.is::<Terminated>() {
        send.send(Event::Stopped).unwrap();
      }
    });
    assert!(node.system.event_stream().subscribe(Some(client.clone()), EventClass::of::<DeadLetter>()));
    node.system.watch(&client, &actor);
    Self { node, actor, child, client, stats, events, clock }
  }

  fn watch(&self) {
    self.actor.tell(WatchRemote { watchee: self.child.clone(), watcher: self.client.clone() }, self.client.clone());
  }

  fn stop(&mut self) {
    self.node.system.stop(&self.actor);
  }
}

#[derive(Default)]
struct Seen {
  probes: usize,
  samples: usize,
  replies: usize,
  quarantines: usize,
  reports: usize,
  warnings: usize,
  late: usize,
}

impl Seen {
  fn record(&mut self, event: Event) {
    match event {
      | Event::Probe => self.probes += 1,
      | Event::Sample => self.samples += 1,
      | Event::Reply => self.replies += 1,
      | Event::Quarantine => self.quarantines += 1,
      | Event::Report => self.reports += 1,
      | Event::Warning => self.warnings += 1,
      | Event::LateTick => self.late += 1,
      | Event::Stopped => *self = Self::default(),
    }
  }

  fn view(&self, running: bool, periodic: usize, watches: usize, timers: usize) -> Value {
    json!({"state":{
      "running":running,"periodic":periodic,"watches":watches,"timers":timers,
      "probes":self.probes,"samples":self.samples,"replies":self.replies,
      "quarantines":self.quarantines,"reports":self.reports,"warnings":self.warnings,"lateTicks":self.late,
    }})
  }
}

struct Host {
  monitor: Monitor,
  wheel: TestNode,
  scheduler: Arc<WatchScheduler>,
  seen: Seen,
  watches: usize,
}

impl Host {
  fn new(cluster: bool, allow: bool, fault: Option<Fault>) -> Self {
    // The wheel owner supplies a real scheduler with a movable clock. Its messages
    // are dispatched by the monitored system using the actor's own dispatcher.
    let wheel = TestNode::driven("wheel");
    let scheduler = Arc::new(WatchScheduler::new(wheel.system.scheduler(), fault));
    let installed = scheduler.clone();
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSetup::new(move |_, _, _| installed.clone()));
    let settings = RemoteWatcherSettings {
      heartbeat_interval: Duration::from_millis(150),
      unreachable_reaper_interval: Duration::from_millis(250),
      heartbeat_expected_response_after: Duration::from_millis(40),
      has_cluster: cluster,
      use_unsafe_remote_features_outside_cluster: allow || fault == Some(Fault::PermitUnsafeWatch),
    };
    let monitor = Monitor::start(TestNode::driven_with("watched", setup), settings);
    Self { monitor, wheel, scheduler, seen: Seen::default(), watches: 0 }
  }

  fn running(&self) -> bool {
    !self.monitor.node.system.is_actor_terminated(&self.monitor.actor)
  }

  fn advance(&mut self) {
    let millis = if !self.running() {
      500
    } else if self.seen.probes == 0 {
      170
    } else if self.seen.replies == 0 {
      self.monitor.clock.expire();
      50
    } else {
      120
    };
    self.wheel.advance(Duration::from_millis(millis));
  }

  fn drain(&mut self) {
    self.monitor.node.system.run_until_idle();
    self.watches = if self.running() {
      self.monitor.actor.tell(WatcherStatsQuery, self.monitor.client.clone());
      self.monitor.node.system.run_until_idle();
      self.monitor.stats.try_recv().expect("actor replied to stats query").watching()
    } else {
      0
    };
    for event in self.monitor.events.try_iter() {
      self.seen.record(event);
    }
  }

  fn view(&self) -> Value {
    let running = self.running();
    let timers = if running { self.scheduler.timers() } else { 0 };
    self.seen.view(running, self.scheduler.periodic(running), self.watches, timers)
  }
}

impl Drop for Host {
  fn drop(&mut self) {
    // Traces can end mid-watch. Stop the monitor before the watched child is torn down.
    if self.running() {
      self.monitor.stop();
      self.monitor.node.system.run_until_idle();
    }
  }
}

struct Lifecycle {
  fault: Option<Fault>,
  host: Option<Host>,
}

impl Replayed for Lifecycle {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => {
        self.host = None;
        return;
      },
      | "start" => self.host = Some(Host::new(picks.get("cluster"), picks.get("unsafeOverride"), self.fault)),
      | other => {
        let host = self.host.as_mut().expect("running system");
        match other {
          | "watchRemote" => host.monitor.watch(),
          | "advancePeriodicTick" => host.advance(),
          | "receiveHeartbeatRsp" => host.monitor.actor.tell(ArteryHeartbeatRsp::new(17), host.monitor.child.clone()),
          | "firstHeartbeatTimeout" => host.wheel.advance(Duration::from_millis(60)),
          | "stop" => host.monitor.stop(),
          | unknown => panic!("unexpected action {unknown}"),
        }
      },
    }
    self.host.as_mut().unwrap().drain();
  }

  fn observe(&self) -> Value {
    self.host.as_ref().map_or_else(|| Seen::default().view(false, 0, 0, 0), Host::view)
  }
}

fn config() -> Config<RunConfig> {
  Config {
    test_name: "remote_watcher_actor_lifecycle".into(),
    gen_config: RunConfig {
      spec: "specs/interface/remote_watcher_actor_lifecycle_contract.qnt".into(),
      main: None,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(6),
      max_steps: Some(19),
      seed: "0x2804".into(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_watcher_actor_lifecycle_matches_quint_spec() {
  let (driver, log) = drive("lifecycle", Lifecycle { fault: None, host: None });
  let result = if is_cache_mode() {
    replay_cached(driver, "remote_watcher_actor_lifecycle_contract/init")
  } else {
    run_test(driver, config())
  };
  let actions = log.assert_followed(result);
  let expected =
    ["init", "start", "watchRemote", "advancePeriodicTick", "firstHeartbeatTimeout", "receiveHeartbeatRsp", "stop"];
  assert_eq!(actions, expected.map(str::to_owned).into());

  let (driver, log) = drive("threaded lifecycle", Background::default());
  let result = if is_cache_mode() {
    replay_cached(driver, "remote_watcher_actor_lifecycle_contract/backgroundStep")
  } else {
    let mut walk = config();
    walk.gen_config.step = Some("backgroundStep".into());
    walk.gen_config.max_samples = Some(1);
    walk.gen_config.max_steps = Some(7);
    run_test(driver, walk)
  };
  let threaded = ["init", "startCluster", "watchRemote", "advancePeriodicTick", "firstHeartbeatTimeout", "stopReaped"];
  assert_eq!(log.assert_followed(result), threaded.map(str::to_owned).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_watcher_actor_lifecycle_rejects_each_mutant() {
  for (fault, action, fields) in [
    (Fault::LoseHeartbeatCancellation, "advancePeriodicTick", vec![("lateTicks", 0, 1)]),
    (Fault::LoseReaperCancellation, "advancePeriodicTick", vec![("lateTicks", 0, 1)]),
    (Fault::CancelGraceTimer, "firstHeartbeatTimeout", vec![("samples", 1, 0)]),
    (Fault::SkipGraceTimer, "advancePeriodicTick", vec![("timers", 1, 0)]),
    (Fault::PermitUnsafeWatch, "watchRemote", vec![("watches", 0, 1), ("warnings", 1, 0)]),
  ] {
    let (driver, log) = drive("mutant", Lifecycle { fault: Some(fault), host: None });
    let result = if is_cache_mode() {
      replay_cached(driver, "remote_watcher_actor_lifecycle_contract/init")
    } else {
      run_test(driver, config())
    };
    let paths: Vec<_> = fields.iter().map(|(field, _, _)| format!("state.{field}")).collect();
    log.assert_rejected(result, &[action], &paths.iter().map(String::as_str).collect::<Vec<_>>());
    let (first, expected, actual) = log.first_mismatch.take().expect("first divergence");
    assert_eq!(first, action, "first action for {fault:?}");
    for (field, want, observed) in fields {
      assert_eq!(&expected["state"][field], &json!(want), "{action} expected {field}");
      assert_eq!(&actual["state"][field], &json!(observed), "{action} observed {field}");
    }
  }
}

/// The threaded walk waits for the real dispatcher and wheel. Its observations are
/// messages, detector calls and termination, without access to scheduler internals.
#[derive(Default)]
struct Background {
  monitor: Option<Monitor>,
  seen: Seen,
  watches: usize,
  stopped: bool,
}

impl Background {
  fn receive(&mut self) {
    let monitor = self.monitor.as_ref().unwrap();
    let event = monitor.events.recv_timeout(TestTime::dilated(Duration::from_secs(3))).expect("scheduler event");
    self.stopped = matches!(event, Event::Stopped);
    self.seen.record(event);
  }

  fn tick(&mut self) {
    let monitor = self.monitor.as_ref().unwrap();
    if self.stopped {
      let wait = TestTime::dilated(Duration::from_millis(600));
      match monitor.events.recv_timeout(wait) {
        | Ok(event) => self.seen.record(event),
        | Err(RecvTimeoutError::Timeout) => {},
        | Err(error) => panic!("watch event channel closed: {error}"),
      }
    } else if self.seen.samples == 0 {
      self.receive();
    } else {
      monitor.clock.expire();
      self.receive();
      self.receive();
    }
  }
}

impl Replayed for Background {
  fn apply(&mut self, action: &str, _: &Picks<'_>) {
    match action {
      | "init" => *self = Self::default(),
      | "startCluster" | "watchRemote" => {
        if action == "startCluster" {
          let settings = RemoteWatcherSettings {
            has_cluster: true,
            heartbeat_interval: Duration::from_millis(500),
            heartbeat_expected_response_after: Duration::from_millis(80),
            unreachable_reaper_interval: Duration::from_millis(100),
            ..Default::default()
          };
          self.monitor = Some(Monitor::start(TestNode::threaded("background"), settings));
        }
        let monitor = self.monitor.as_ref().unwrap();
        if action == "watchRemote" {
          monitor.watch();
        }
        monitor.actor.tell(WatcherStatsQuery, monitor.client.clone());
        self.watches =
          monitor.stats.recv_timeout(TestTime::dilated(Duration::from_secs(3))).expect("dispatcher reply").watching();
      },
      | "advancePeriodicTick" => self.tick(),
      | "firstHeartbeatTimeout" => self.receive(),
      | "stopReaped" => {
        self.monitor.as_mut().unwrap().stop();
        self.receive();
        self.watches = 0;
      },
      | other => panic!("unexpected threaded action {other}"),
    }
  }

  fn observe(&self) -> Value {
    json!({"state":{
      "running":self.monitor.is_some() && !self.stopped,
      "watches":self.watches,"samples":self.seen.samples,"probes":self.seen.probes,
      "quarantines":self.seen.quarantines,"reports":self.seen.reports,"lateTicks":self.seen.late,
    }})
  }
}
