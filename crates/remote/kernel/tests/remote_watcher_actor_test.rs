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

//! RemoteWatcher.scala:142-203 on the actor system scheduler.

extern crate fraktor_remote_testkit;

mod support {
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, dead_letter::DeadLetter, ActorContext, Props},
  event::EventClass,
};
use fraktor_remote_kernel::kernel::{
  failure_detector::{DeadlineFailureDetector, FailureDetectorRegistry},
  remote_watcher::{
    HeartbeatTick, ReapUnreachableTick, RemoteWatcherActor, RemoteWatcherSettings, UnwatchRemote, WatchRemote,
    WatcherEffect, WatcherEffectSink, WatcherStats, WatcherStatsQuery,
  },
  serialization::artery::{ArteryHeartbeat, ArteryHeartbeatRsp},
};
use fraktor_remote_port::RemoteClockPort;
use support::{TestNode, TestTime};

#[derive(Clone, Default)]
struct Clock(Arc<AtomicU64>);

impl RemoteClockPort for Clock {
  fn now_nanos(&self) -> u64 {
    self.0.load(Ordering::SeqCst)
  }
}

#[derive(Clone)]
struct Sink {
  output: Sender<WatcherEffect>,
  warn: Sender<bool>,
  child: ActorRef,
}

impl WatcherEffectSink for Sink {
  fn apply(&self, context: &mut ActorContext<'_>, effect: WatcherEffect) {
    match &effect {
      | WatcherEffect::SendWatch { watchee } => {
        assert_eq!(*watchee, (&self.child).into());
        context.watch(&self.child).expect("watch registration");
      },
      | WatcherEffect::SendUnwatch { watchee } => {
        assert_eq!(*watchee, (&self.child).into());
        context.unwatch(&self.child);
      },
      | _ => {},
    }
    self.output.send(effect).unwrap();
  }

  fn warn_disabled(&self, _watchee: &ActorRef, _watcher: &ActorRef, watching: bool) {
    self.warn.send(watching).unwrap();
  }
}

struct Fixture {
  node: TestNode,
  actor: ActorRef,
  child: ActorRef,
  probe: ActorRef,
  effects: Receiver<WatcherEffect>,
  warnings: Receiver<bool>,
  stats: Receiver<WatcherStats>,
  answers: Receiver<u64>,
  clock: Clock,
}

impl Fixture {
  fn new(mut node: TestNode, settings: RemoteWatcherSettings) -> Self {
    let (output, effects) = mpsc::channel();
    let (warn, warnings) = mpsc::channel();
    let child = node.system.actor_of(Props::empty());
    let sink = Sink { output, warn, child: child.clone() };
    let clock = Clock::default();
    let time = clock.clone();
    let props = RemoteWatcherActor::props(
      settings,
      move || {
        let time = time.clone();
        FailureDetectorRegistry::new(move || {
          DeadlineFailureDetector::new(Duration::ZERO, Duration::from_secs(1), time.clone()).unwrap()
        })
      },
      sink,
    );
    let actor = node.system.system_actor_of(props, "remote-watcher").unwrap();
    let (report, stats) = mpsc::channel();
    let (reply, answers) = mpsc::channel();
    let probe = node.system.function_ref("client", move |_, message| {
      if let Some(value) = message.downcast_ref::<WatcherStats>() {
        report.send(*value).unwrap();
      } else {
        reply.send(message.downcast_ref::<ArteryHeartbeatRsp>().unwrap().uid()).unwrap();
      }
    });
    Self { node, actor, child, probe, effects, warnings, stats, answers, clock }
  }

  fn watch(&self) {
    self.actor.tell(WatchRemote { watchee: self.child.clone(), watcher: self.probe.clone() }, self.probe.clone());
  }

  fn unwatch(&self) {
    self.actor.tell(UnwatchRemote { watchee: self.child.clone(), watcher: self.probe.clone() }, self.probe.clone());
  }

  fn counts(&mut self) -> WatcherStats {
    self.actor.tell(WatcherStatsQuery, self.probe.clone());
    self.node.system.run_until_idle();
    self.stats.try_recv().expect("watcher stats")
  }

  fn expire(&self) {
    self.clock.0.store(2_000_000_000, Ordering::SeqCst);
  }
}

fn enabled() -> RemoteWatcherSettings {
  RemoteWatcherSettings { use_unsafe_remote_features_outside_cluster: true, ..Default::default() }
}

#[test]
fn watches_heartbeat_reply_and_last_unwatch() {
  let mut f = Fixture::new(TestNode::driven("watch"), enabled());
  f.watch();
  f.watch();
  let other = f.node.system.actor_of(Props::empty());
  f.actor.tell(WatchRemote { watchee: f.child.clone(), watcher: other.clone() }, other.clone());
  assert_eq!(f.counts(), WatcherStats::counts(2, 1));
  assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendWatch { .. })));
  f.actor.tell(ArteryHeartbeat, f.probe.clone());
  f.actor.tell(HeartbeatTick, f.probe.clone());
  f.actor.tell(ArteryHeartbeatRsp::new(42), f.child.clone());
  f.unwatch();
  assert_eq!(f.counts(), WatcherStats::counts(1, 1));
  assert_eq!(f.answers.try_recv().unwrap(), f.node.system.uid().cast_unsigned());
  assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendHeartbeat { .. })));
  assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::ReWatch { .. })));
  f.actor.tell(UnwatchRemote { watchee: f.child.clone(), watcher: other.clone() }, other);
  assert_eq!(f.counts(), WatcherStats::EMPTY);
  assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendUnwatch { .. })));
  f.node.advance(Duration::from_secs(3));
  assert!(f.effects.try_recv().is_err());
}

#[test]
fn disabled_by_default_rejects_both_commands_with_warnings() {
  let mut f = Fixture::new(TestNode::driven("disabled"), RemoteWatcherSettings::default());
  f.watch();
  f.unwatch();
  assert_eq!(f.counts(), WatcherStats::EMPTY);
  assert_eq!(f.warnings.try_iter().collect::<Vec<_>>(), [true, false]);
  assert!(f.effects.try_recv().is_err());
}

#[test]
fn unanswered_first_heartbeat_starts_detection_then_reaps_once() {
  let mut f = Fixture::new(TestNode::driven("silent"), enabled());
  f.watch();
  assert_eq!(f.counts(), WatcherStats::counts(1, 1));
  f.node.advance(Duration::from_millis(1100));
  assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendWatch { .. })));
  assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendHeartbeat { .. })));
  f.node.advance(Duration::from_millis(1100));
  f.expire();
  f.node.advance(Duration::from_millis(1100));
  f.actor.tell(ReapUnreachableTick, f.probe.clone());
  f.node.system.run_until_idle();
  let effects: Vec<_> = f.effects.try_iter().filter(|e| !matches!(e, WatcherEffect::SendHeartbeat { .. })).collect();
  assert!(
    matches!(
      effects.as_slice(),
      [WatcherEffect::Quarantine { uid: None, harmless: false, .. }, WatcherEffect::PublishAddressTerminated { .. }]
    ),
    "{effects:?}"
  );
}

#[test]
fn threaded_scheduler_sends_heartbeats_until_stop() {
  let settings = RemoteWatcherSettings { heartbeat_interval: Duration::from_millis(50), ..enabled() };
  let mut f = Fixture::new(TestNode::threaded("threaded"), settings);
  f.watch();
  assert!(matches!(
    f.effects.recv_timeout(TestTime::dilated(Duration::from_secs(3))),
    Ok(WatcherEffect::SendWatch { .. })
  ));
  assert!(matches!(
    f.effects.recv_timeout(TestTime::dilated(Duration::from_secs(3))),
    Ok(WatcherEffect::SendHeartbeat { .. })
  ));
  f.node.system.stop(&f.actor);
  drop(f.node.system.terminate());
}

#[test]
fn stopping_cancels_both_periodic_tasks_before_the_next_delivery() {
  let mut f = Fixture::new(TestNode::driven("stop"), enabled());
  let (send, recv) = mpsc::channel();
  let listener = f.node.system.function_ref("late", move |_, message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if letter.message().is::<HeartbeatTick>() || letter.message().is::<ReapUnreachableTick>() {
        send.send(letter.recipient().clone()).unwrap();
      }
    }
  });
  assert!(f.node.system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  assert_eq!(f.counts(), WatcherStats::EMPTY);
  f.node.system.stop(&f.actor);
  f.node.system.run_until_idle();
  assert!(f.node.system.is_actor_terminated(&f.actor));
  f.node.advance(Duration::from_secs(4));
  assert!(recv.try_recv().is_err(), "periodic tick reached the stopped watcher");
  f.actor.tell(HeartbeatTick, f.probe.clone());
  f.node.system.run_until_idle();
  assert_eq!(recv.try_recv().unwrap(), f.actor, "late ticks are observable");
}

#[test]
fn cluster_watch_records_uid_and_forwards_only_individual_terminations() {
  for address_terminated in [true, false] {
    let mut f =
      Fixture::new(TestNode::driven("cluster"), RemoteWatcherSettings { has_cluster: true, ..Default::default() });
    f.watch();
    f.actor.tell(ArteryHeartbeatRsp::new(77), f.child.clone());
    assert_eq!(f.counts(), WatcherStats::counts(1, 1));
    assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendWatch { .. })));
    assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::ReWatch { .. })));
    if address_terminated {
      f.expire();
      f.actor.tell(ReapUnreachableTick, f.probe.clone());
      f.node.system.run_until_idle();
      assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::Quarantine { uid: Some(77), .. })));
      assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::PublishAddressTerminated { .. })));
    }
    f.actor.send_death_watch_notification(&f.child, false, address_terminated);
    f.node.system.run_until_idle();
    assert_eq!(f.counts(), WatcherStats::EMPTY);
    if !address_terminated {
      assert_eq!(
        f.effects.try_recv().unwrap(),
        WatcherEffect::NotifyTerminated {
          existence_confirmed: false,
          address_terminated: false,
          watcher: (&f.probe).into(),
          watchee: (&f.child).into(),
        }
      );
    }
    assert!(f.effects.try_recv().is_err());
  }
}

#[test]
fn watch_and_unwatch_follow_provider_settings() {
  for (has_cluster, allow_unsafe, expected) in [(false, false, 0), (true, false, 1), (false, true, 1), (true, true, 1)]
  {
    let settings = RemoteWatcherSettings {
      has_cluster,
      use_unsafe_remote_features_outside_cluster: allow_unsafe,
      ..Default::default()
    };
    let mut f = Fixture::new(TestNode::driven("provider"), settings);
    f.watch();
    assert_eq!(f.counts(), WatcherStats::counts(expected, expected));
    f.node.advance(Duration::from_millis(1100));
    f.unwatch();
    assert_eq!(f.counts(), WatcherStats::EMPTY);
    if expected == 0 {
      assert_eq!(f.warnings.try_iter().collect::<Vec<_>>(), [true, false]);
      assert!(f.effects.try_recv().is_err());
    } else {
      assert!(f.warnings.try_recv().is_err());
      assert!(matches!(
        f.effects.try_iter().collect::<Vec<_>>().as_slice(),
        [WatcherEffect::SendWatch { .. }, WatcherEffect::SendHeartbeat { .. }, WatcherEffect::SendUnwatch { .. }]
      ));
    }
  }
}

#[test]
fn first_response_grace_delays_detection_until_the_configured_deadline() {
  for (grace, reaper, expected) in [(100, 500, true), (900, 500, false), (100, 900, false)] {
    let settings = RemoteWatcherSettings {
      heartbeat_interval: Duration::from_secs(5),
      heartbeat_expected_response_after: Duration::from_millis(grace),
      unreachable_reaper_interval: Duration::from_millis(reaper),
      ..enabled()
    };
    let mut f = Fixture::new(TestNode::driven("grace"), settings);
    f.watch();
    f.actor.tell(HeartbeatTick, f.probe.clone());
    assert_eq!(f.counts(), WatcherStats::counts(1, 1));
    assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendWatch { .. })));
    assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::SendHeartbeat { .. })));
    f.node.advance(Duration::from_millis(250));
    f.expire();
    f.node.advance(Duration::from_millis(350));
    if expected {
      assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::Quarantine { uid: None, .. })));
      assert!(matches!(f.effects.try_recv(), Ok(WatcherEffect::PublishAddressTerminated { .. })));
    }
    assert!(f.effects.try_recv().is_err(), "unexpected effect at 600 ms for grace {grace}, reaper {reaper}");
  }
}
