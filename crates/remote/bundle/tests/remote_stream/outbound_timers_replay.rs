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

//! Replay of `crates/remote/kernel/specs/boundary/outbound_timers_boundary.qnt` on a real actor system (#2802).

use std::{
  collections::BTreeSet,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, Weak,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_remote_domain::{association_state::RemoteUidState, framing::StreamId};
use fraktor_remote_kernel::kernel::artery::{
  outbound::{OutboundListener, OutboundStreams, OutboundTransport, TimedAssociation, TransportKillSwitch},
  tcp::ConnectionFlows,
};
use fraktor_remote_port::{tcp::RemoteTcpConnectorPort, RemoteClockPort};
use fraktor_stream_kernel::kernel::error::StreamError;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use super::{
  super::remote_tls::{drive, drive_broken_watched, is_cache_mode, patience, replay_cached, Picks, Replayed, Watch},
  node::settings,
  outbound_replay::Variant,
  outbound_starts::{encode, Message, Streams, CONTROL_QUEUE, ORDINARY_QUEUE},
  outbound_wire::Wire,
  Adaptor, Node,
};

const STREAMS: [StreamId; 2] = [StreamId::Control, StreamId::Ordinary];
/// `stop-idle-outbound-after`. A peer is forgotten after twice the time.
const IDLE: Duration = Duration::from_secs(60);

fn index(stream: StreamId) -> usize {
  usize::from(stream != StreamId::Control)
}

/// A task that runs when the walk says so.
struct Booking {
  task: Arc<dyn SchedulerTask>,
  repeats: bool,
  is_over: AtomicBool,
}

impl Booking {
  fn is_active(&self) -> bool {
    !self.is_over.load(Ordering::SeqCst)
  }
}

impl Cancellable for Booking {
  fn cancel(&self) -> bool {
    !self.is_over.swap(true, Ordering::SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    !self.is_active()
  }
}

#[derive(Default)]
struct Timers(Mutex<Vec<Arc<Booking>>>);

impl Timers {
  fn book(&self, task: Arc<dyn SchedulerTask>, repeats: bool) -> Arc<dyn Cancellable> {
    let booking = Arc::new(Booking { task, repeats, is_over: AtomicBool::new(false) });
    self.0.lock().expect("timers").push(Arc::clone(&booking));
    booking
  }

  /// The timers that wait. Only the idle timer repeats.
  fn waiting(&self, repeats: bool) -> Vec<Arc<Booking>> {
    let bookings = self.0.lock().expect("timers");
    bookings.iter().filter(|booking| booking.repeats == repeats && booking.is_active()).cloned().collect()
  }

  fn fire(&self, repeats: bool) {
    let waiting = self.waiting(repeats);
    let [booking] = &waiting[..] else { panic!("{} timers wait", waiting.len()) };
    booking.is_over.store(!repeats, Ordering::SeqCst);
    booking.task.run();
  }
}

impl Scheduler for Timers {
  fn schedule_once(
    &self,
    _: Duration,
    task: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(self.book(task, false))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    // `Association.scala:691-692`.
    assert_eq!((initial_delay, delay), (IDLE + Duration::from_secs(1), IDLE / 2));
    Ok(self.book(task, true))
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    panic!("no timer of an association has a fixed rate");
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

#[derive(Clone, Default)]
struct WalkClock(Arc<AtomicU64>);

impl RemoteClockPort for WalkClock {
  fn now_nanos(&self) -> u64 {
    self.0.load(Ordering::SeqCst)
  }
}

struct Association {
  clock: WalkClock,
  last_used: AtomicU64,
  uid: Mutex<RemoteUidState>,
  quarantines: Mutex<Vec<String>>,
  starts: Mutex<[usize; 2]>,
  restarts: Mutex<[usize; 2]>,
  streams: Mutex<Weak<OutboundStreams<Message>>>,
}

impl OutboundListener<Message> for Association {
  fn dropped(&self, _: StreamId, _: Vec<Message>) {}

  fn restarts(&self, stream: StreamId, _: Option<&StreamError>) {
    self.restarts.lock().expect("association")[index(stream)] += 1;
  }

  fn quarantine(&self, reason: String) {
    panic!("a stream quarantines the peer: {reason}");
  }

  fn terminate(&self, _: StreamId, cause: &StreamError) {
    panic!("a stream terminates the system: {cause}");
  }
}

impl TimedAssociation for Association {
  fn last_used_nanos(&self) -> u64 {
    self.last_used.load(Ordering::SeqCst)
  }

  fn uid_state(&self) -> RemoteUidState {
    *self.uid.lock().expect("association")
  }

  fn quarantine(&self, reason: String) {
    self.quarantines.lock().expect("association").push(reason);
    if self.uid_state() == RemoteUidState::UidKnown {
      *self.uid.lock().expect("association") = RemoteUidState::UidQuarantined;
      self.streams.lock().expect("association").upgrade().expect("the streams").stop_quarantined_later();
    }
  }
}

struct Walk {
  streams: Streams,
  association: Arc<Association>,
  timers: Arc<Timers>,
  switch: TransportKillSwitch,
}

impl Walk {
  fn new(node: &Node) -> Self {
    let (clock, timers, switch) = (WalkClock::default(), Arc::new(Timers::default()), TransportKillSwitch::new());
    let association = Arc::new(Association {
      clock: clock.clone(),
      last_used: AtomicU64::new(0),
      uid: Mutex::new(RemoteUidState::UidUnknown),
      quarantines: Mutex::default(),
      starts: Mutex::default(),
      restarts: Mutex::default(),
      streams: Mutex::default(),
    });
    let settings = settings(false, |values| {
      values.tcp.connection_timeout = IDLE / 2;
      values.stop_idle_outbound_after = IDLE;
      values.quarantine_idle_outbound_after = IDLE * 2;
    });
    let connector = Arc::new(Wire::default()) as Arc<dyn RemoteTcpConnectorPort>;
    let flows = ConnectionFlows::new(connector, None, settings.clone()).expect("plain TCP");
    let started = Arc::clone(&association);
    let streams = OutboundStreams::new(
      OutboundTransport::new(flows, settings, "127.0.0.1", 1),
      switch.clone(),
      move |stream| {
        started.starts.lock().expect("association")[index(stream)] += 1;
        encode(|_| true)
      },
      Arc::clone(&association) as Arc<dyn OutboundListener<Message>>,
      (node.materializer().clone(), node.system().execution_context()),
      clock,
      false,
    );
    *association.streams.lock().expect("association") = Arc::downgrade(&streams);
    let timed: Weak<Association> = Arc::downgrade(&association);
    streams.use_timers(Arc::clone(&timers) as Arc<dyn Scheduler>, timed);
    Self { streams, association, timers, switch }
  }

  fn send(&self, stream: StreamId) {
    self.association.last_used.store(self.association.clock.now_nanos(), Ordering::SeqCst);
    let queue = if stream == StreamId::Control { CONTROL_QUEUE } else { ORDINARY_QUEUE };
    self.streams.offer(queue, Message::Counted).expect("the queue takes the message");
  }

  fn observer(&self) -> impl Fn() -> Value {
    let (association, timers) = (Arc::clone(&self.association), Arc::clone(&self.timers));
    move || {
      let (starts, restarts) =
        (*association.starts.lock().expect("association"), *association.restarts.lock().expect("association"));
      let lane = |lane: usize| json!({ "starts": starts[lane], "restarts": restarts[lane] });
      json!({ "state": {
        "control": lane(0),
        "ordinary": lane(1),
        "isIdleBooked": !timers.waiting(true).is_empty(),
        "isStopBooked": !timers.waiting(false).is_empty(),
        "quarantines": association.quarantines.lock().expect("association").len(),
      } })
    }
  }
}

impl Drop for Walk {
  fn drop(&mut self) {
    assert!(self.switch.begin_shutdown());
    self.switch.abort_streams();
  }
}

/// The walk ends before the node under it.
struct Harness {
  walk: Walk,
  node: Node,
}

impl Harness {
  fn new() -> Self {
    let node = Node::start(Adaptor::Std);
    Self { walk: Walk::new(&node), node }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    let walk = &self.walk;
    match action {
      | "init" => self.walk = Walk::new(&self.node),
      | "associate" => walk.streams.associate().expect("running streams"),
      | "send" => {
        let tag = picks.get::<Variant>("name").tag;
        walk.send(*STREAMS.iter().find(|stream| format!("{stream:?}") == tag).expect("a stream"));
      },
      | "mutantRestartWithoutTimer" => walk.send(StreamId::Control),
      | "passTime" => {
        let idle = u64::try_from(IDLE.as_nanos()).expect("a time");
        walk.association.clock.0.fetch_add(idle, Ordering::SeqCst);
      },
      | "learnUid" | "mutantKeepStopTimer" => {
        *walk.association.uid.lock().expect("association") = RemoteUidState::UidKnown;
        walk.streams.keep_running();
      },
      | "tickIdle" | "mutantStopInUse" | "mutantQuarantineTwice" | "mutantKeepStreamsWithoutUid" => {
        walk.timers.fire(true)
      },
      | "tickStop" | "mutantKeepIdleTimer" => walk.timers.fire(false),
      | "remove" | "mutantTickAfterRemoval" => walk.streams.remove(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    self.walk.observer()()
  }

  /// The ends of the streams arrive on other threads.
  fn watch(&self) -> Option<Watch> {
    Some(Watch::new(self.walk.observer(), patience()))
  }
}

/// The walks of a replay, and of the replay of a mutant.
const WALKS: usize = 200;
const BROKEN_WALKS: usize = 20;

fn config(step: &str, walks: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("outbound_timers {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/boundary/outbound_timers_boundary.qnt".into(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(walks),
      max_steps: Some(20),
      seed: "0x2802".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn outbound_timers_match_quint_spec() {
  let expected: BTreeSet<String> =
    ["associate", "init", "learnUid", "passTime", "remove", "send", "tickIdle", "tickStop"].map(str::to_owned).into();
  let (driver, log) = drive("step", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "outbound_timers_boundary/step")
  } else {
    run_test(driver, config("step", WALKS))
  };
  assert_eq!(log.assert_followed(outcome), expected);
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on what the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn outbound_timers_reject_each_mutant() {
  let stops: &[&str] = &["state.control.restarts", "state.ordinary.restarts", "state.isIdleBooked"];
  let rows: [(&str, &str, &[&str]); 7] = [
    ("mutantStepStopInUse", "mutantStopInUse", &["state.ordinary.restarts"]),
    ("mutantStepQuarantineTwice", "mutantQuarantineTwice", &["state.quarantines", "state.ordinary.restarts"]),
    ("mutantStepKeepStreamsWithoutUid", "mutantKeepStreamsWithoutUid", stops),
    ("mutantStepKeepIdleTimer", "mutantKeepIdleTimer", &["state.isIdleBooked"]),
    ("mutantStepKeepStopTimer", "mutantKeepStopTimer", &["state.isStopBooked"]),
    ("mutantStepRestartWithoutTimer", "mutantRestartWithoutTimer", &["state.isIdleBooked"]),
    ("mutantStepTickAfterRemoval", "mutantTickAfterRemoval", &["state.isIdleBooked"]),
  ];
  for (step, action, governed) in rows {
    let (driver, log) = drive_broken_watched(step, Harness::new(), action, governed);
    let entry_id = format!("outbound_timers_boundary/{step}");
    let outcome =
      if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step, BROKEN_WALKS)) };
    log.assert_rejected(outcome, BROKEN_WALKS, &[action], governed);
  }
}
