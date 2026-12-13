// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Replays the runs of `specs/actor_timers.qnt` (#1540) from the fixture
// `actor_timers_traces.json` (written by scripts/quint_run_fixtures.py) on a
// real `ActorSystem` with a clock the test moves.
//
// The spec's actions other than `fireTimer` and `deliverNext` happen while
// the actor handles a message, before the messages already queued for it. The
// replay sends them as control messages to an actor with a control-aware
// mailbox, so they go ahead of the timer messages already in the mailbox:
// - `startSingle(k, p)`, `startRepeating(k, p)`, `cancelTimer(k)`: the actor
//   calls its `timers()` (a repeating timer has a fixed delay).
// - `triggerRestart`: the actor panics, and a further control message lets
//   the restart finish before any queued timer message is handled.
// - `deliverTimerAndFail`: the actor is told to panic on the next payload,
//   and the next message, a timer message, is handled.
// - `stopActor`: the actor stops itself.
// - `enterStashing`, `stopStashingAndUnstashAll`: the actor stashes each
//   payload until it unstashes them all.
// Pekko's `Stash` needs a deque-based mailbox, so a run that stashes uses one;
// none of its commands has to pass a queued message. A control message could
// not pass the stash a restart puts back at the front of the mailbox either,
// so in a run that restarts while it stashes the actor first stashes a marker
// it ignores, and the drive that finishes the restart hands over the marker.
// - `fireTimer(k)`: the clock moves past the delay of the timer, so it puts
//   its message into the mailbox. Only one timer is active at that point.
// - `deliverNext`: the system hands one message to the actor.
//
// After each step the test compares the payloads the actor's receive took,
// whether it is alive, its active timer keys, and what `pre_restart` and
// `post_stop` saw. The spec keeps each of these records as their number and
// the latest one, and so does the test: a step adds at most one, so comparing
// them after every step compares the whole records.
// The queued-single run drains the mailbox after the second clock advance.
// The timeout runs sample `ReceiveTimeout` at its original deadline and, if
// rearmed, at its new deadline. These observations end the replay.
//
// The negative control replays the runs of each broken mode of the spec, the
// spec started in that mode, and of a copy whose restart drops the stash. The system must reject each at the step where the
// mode changes what the actor shows.

use core::time::Duration;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, NotInfluenceReceiveTimeout, PoisonPill, Props, ReceiveTimeout, ReceiveTimeoutSetting,
  SchedulerSettings,
};
use fraktor_actor_kernel::kernel::dispatch::ControlMessage;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::LoggingSettings;
const TICK: Duration = Duration::from_millis(10);
/// The delay of every timer, a multiple of the tick.
const DELAY: Duration = Duration::from_millis(200);
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(1);
const KEYS: [&str; 2] = ["A", "T"];
const CONTROL_AWARE: &str = "pekko.actor.mailbox.unbounded-control-aware-queue-based";
const DEQUE: &str = "pekko.actor.mailbox.unbounded-deque-based";

#[derive(Clone, Default)]
struct ControlledClock(Arc<AtomicU64>);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// A payload of the spec other than `PoisonPill`, which the timer sends as
/// the system's `PoisonPill`.
#[derive(Clone, Debug)]
enum Payload {
  Tick(u32),
  TickWithoutTimeout,
  Scheduled,
}

impl Payload {
  fn name(&self) -> String {
    match self {
      | Self::Tick(n) => format!("Tick({n})"),
      | Self::TickWithoutTimeout => String::from("TickWithoutTimeout"),
      | Self::Scheduled => String::from("Scheduled"),
    }
  }

  fn message(&self) -> Message {
    match self {
      | Self::TickWithoutTimeout => Message::new(TickWithoutTimeout),
      | payload => Message::new(payload.clone()),
    }
  }

  fn from_message(message: &Message) -> Option<Self> {
    message
      .downcast_ref::<Self>()
      .cloned()
      .or_else(|| message.is::<TickWithoutTimeout>().then_some(Self::TickWithoutTimeout))
  }
}

#[derive(Clone, Copy, Debug)]
struct TickWithoutTimeout;

impl NotInfluenceReceiveTimeout for TickWithoutTimeout {}

/// The spec's actions that the actor takes while it handles a message.
#[derive(Clone, Debug)]
enum Command {
  StartSingle(String, Option<Payload>),
  StartRepeating(String, Payload),
  Cancel(String),
  Throw,
  FailOnNextPayload,
  Stop,
  EnterStashing,
  UnstashAll,
  /// Lets the system finish a restart before a queued timer message.
  Settle,
}

impl ControlMessage for Command {}
impl NotInfluenceReceiveTimeout for Command {}

/// A message the actor stashes ahead of the timer messages in a run that
/// restarts while it stashes, and ignores otherwise.
#[derive(Clone, Copy, Debug)]
struct Marker;

/// How many records were kept and the latest of them; the fixture leaves out
/// `latest` while there is none.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Latest<T> {
  count: usize,
  #[serde(default)]
  latest: Option<T>,
}

impl<T> Latest<T> {
  fn push(&mut self, record: T) {
    self.count += 1;
    self.latest = Some(record);
  }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Observed {
  delivered: Latest<String>,
  alive: bool,
  timers: Vec<String>,
  pre_restart: Latest<(bool, bool)>,
  post_stop: Latest<bool>,
  timeouts: usize,
}

struct TimerActor {
  observed: Arc<Mutex<Observed>>,
  stashing: bool,
  fail_on_payload: bool,
  with_timeout: bool,
}

impl TimerActor {
  fn active(context: &mut ActorContext<'_>) -> Vec<String> {
    KEYS.iter().filter(|key| context.timers().is_timer_active(key)).map(|key| String::from(*key)).collect()
  }

  fn command(&mut self, context: &mut ActorContext<'_>, command: &Command) {
    match command {
      | Command::StartSingle(key, Some(payload)) => context.timers().start_single_timer(key, payload.message(), DELAY),
      | Command::StartSingle(key, None) => context.timers().start_single_timer(key, Message::new(PoisonPill), DELAY),
      | Command::StartRepeating(key, payload) => {
        context.timers().start_timer_with_fixed_delay(key, payload.message(), DELAY)
      },
      | Command::Cancel(key) => context.timers().cancel(key),
      | Command::Throw => panic!("the spec's triggerRestart"),
      | Command::FailOnNextPayload => self.fail_on_payload = true,
      | Command::Stop => {
        let self_ref = context.self_ref();
        context.stop(&self_ref);
      },
      | Command::EnterStashing => self.stashing = true,
      | Command::UnstashAll => {
        self.stashing = false;
        context.unstash_all();
      },
      | Command::Settle => {},
    }
  }
}

impl Actor for TimerActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.with_timeout {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(RECEIVE_TIMEOUT));
    }
    self.observed.lock().unwrap().timers = Self::active(context);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<Command>() {
      self.command(context, command);
    } else if message.is::<Marker>() {
      if self.stashing {
        context.stash();
      }
    } else if message.is::<ReceiveTimeout>() {
      self.observed.lock().unwrap().timeouts += 1;
    } else if let Some(payload) = Payload::from_message(&message) {
      assert!(!self.fail_on_payload, "the spec's deliverTimerAndFail");
      if self.stashing {
        context.stash();
      } else {
        self.observed.lock().unwrap().delivered.push(payload.name());
      }
    }
    self.observed.lock().unwrap().timers = Self::active(context);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let active = !Self::active(context).is_empty();
    // The failing message must reach `pre_restart` as the payload the timer
    // carried (or the command that threw); a timer message the actor did not
    // unwrap is of a type the test does not know, and a missing one is wrong too.
    let unwrapped = message.is_some_and(|message| {
      message.is::<Payload>() || matches!(message.downcast_ref::<Command>(), Some(Command::Throw))
    });
    self.observed.lock().unwrap().pre_restart.push((active, unwrapped));
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.observed.lock().unwrap().timers = Self::active(context);
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let timers = Self::active(context);
    let mut observed = self.observed.lock().unwrap();
    observed.post_stop.push(!timers.is_empty());
    observed.timers = timers;
    observed.alive = false;
    Ok(())
  }
}

#[derive(Deserialize)]
struct State {
  delivered: Latest<String>,
  alive: bool,
  timers: Vec<String>,
  #[serde(rename = "preRestart")]
  pre_restart: Latest<(bool, bool)>,
  #[serde(rename = "postStop")]
  post_stop: Latest<bool>,
  queued: usize,
  #[serde(rename = "timerDeadlineRearms")]
  timer_deadline_rearms: usize,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  w: State,
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  single_timer_fires_once_and_stops_test: Option<Vec<Row>>,
  single_task_cannot_fire_again_while_queued_test: Option<Vec<Row>>,
  single_task_can_fire_after_replacing_queued_generation_test: Option<Vec<Row>>,
  non_influencing_timer_keeps_deadline_test: Option<Vec<Row>>,
  influencing_timer_rearms_deadline_test: Option<Vec<Row>>,
  discarded_non_influencing_timer_keeps_deadline_test: Option<Vec<Row>>,
  discarded_influencing_timer_rearms_deadline_test: Option<Vec<Row>>,
  repeating_timer_fires_multiple_times_test: Option<Vec<Row>>,
  repeating_task_can_fire_again_while_queued_test: Option<Vec<Row>>,
  replace_timer_discards_enqueued_old_gen_test: Option<Vec<Row>>,
  cancel_timer_discards_enqueued_timer_test: Option<Vec<Row>>,
  restart_cancels_active_timers_test: Option<Vec<Row>>,
  restart_discards_old_incarnation_same_key_same_gen_alt1_test: Option<Vec<Row>>,
  restart_discards_old_incarnation_after_bump_alt2_test: Option<Vec<Row>>,
  stop_cancels_active_timers_test: Option<Vec<Row>>,
  auto_received_poison_pill_stops_actor_test: Option<Vec<Row>>,
  supervision_passes_unwrapped_timer_msg_to_pre_restart_test: Option<Vec<Row>>,
  stash_unstashes_unwrapped_timer_message_test: Option<Vec<Row>>,
  restart_unstashes_stashed_timer_message_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the actor timers traces");
  [
    ("singleTimerFiresOnceAndStopsTest", runs.single_timer_fires_once_and_stops_test),
    ("singleTaskCannotFireAgainWhileQueuedTest", runs.single_task_cannot_fire_again_while_queued_test),
    (
      "singleTaskCanFireAfterReplacingQueuedGenerationTest",
      runs.single_task_can_fire_after_replacing_queued_generation_test,
    ),
    ("nonInfluencingTimerKeepsDeadlineTest", runs.non_influencing_timer_keeps_deadline_test),
    ("influencingTimerRearmsDeadlineTest", runs.influencing_timer_rearms_deadline_test),
    ("discardedNonInfluencingTimerKeepsDeadlineTest", runs.discarded_non_influencing_timer_keeps_deadline_test),
    ("discardedInfluencingTimerRearmsDeadlineTest", runs.discarded_influencing_timer_rearms_deadline_test),
    ("repeatingTimerFiresMultipleTimesTest", runs.repeating_timer_fires_multiple_times_test),
    ("repeatingTaskCanFireAgainWhileQueuedTest", runs.repeating_task_can_fire_again_while_queued_test),
    ("replaceTimerDiscardsEnqueuedOldGenTest", runs.replace_timer_discards_enqueued_old_gen_test),
    ("cancelTimerDiscardsEnqueuedTimerTest", runs.cancel_timer_discards_enqueued_timer_test),
    ("restartCancelsActiveTimersTest", runs.restart_cancels_active_timers_test),
    (
      "restartDiscardsOldIncarnationSameKeySameGenAlt1Test",
      runs.restart_discards_old_incarnation_same_key_same_gen_alt1_test,
    ),
    ("restartDiscardsOldIncarnationAfterBumpAlt2Test", runs.restart_discards_old_incarnation_after_bump_alt2_test),
    ("stopCancelsActiveTimersTest", runs.stop_cancels_active_timers_test),
    ("autoReceivedPoisonPillStopsActorTest", runs.auto_received_poison_pill_stops_actor_test),
    (
      "supervisionPassesUnwrappedTimerMsgToPreRestartTest",
      runs.supervision_passes_unwrapped_timer_msg_to_pre_restart_test,
    ),
    ("stashUnstashesUnwrappedTimerMessageTest", runs.stash_unstashes_unwrapped_timer_message_test),
    ("restartUnstashesStashedTimerMessageTest", runs.restart_unstashes_stashed_timer_message_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

/// The name of an action and its arguments, without quotes.
fn parse(action: &str) -> (&str, Vec<&str>) {
  match action.split_once('(') {
    | Some((name, rest)) => {
      let inner = rest.strip_suffix(')').unwrap_or_else(|| panic!("`{action}` is not closed"));
      (name, inner.split(", ").map(|argument| argument.trim_matches('"')).collect())
    },
    | None => (action, Vec::new()),
  }
}

/// `Tick(n)` or `Scheduled`; `None` stands for `PoisonPill`.
fn payload(argument: &str) -> Option<Payload> {
  match argument {
    | "TickWithoutTimeout" => Some(Payload::TickWithoutTimeout),
    | "Scheduled" => Some(Payload::Scheduled),
    | "PoisonPill" => None,
    | tick => {
      let n = tick.strip_prefix("Tick(").and_then(|rest| rest.strip_suffix(')'));
      Some(Payload::Tick(n.and_then(|n| n.parse().ok()).unwrap_or_else(|| panic!("unknown payload `{tick}`"))))
    },
  }
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  actor: ActorRef,
  observed: Arc<Mutex<Observed>>,
  /// Whether the mailbox is the deque-based one of a run that stashes.
  deque: bool,
  /// Whether the run restarts while the actor stashes.
  marker: bool,
}

impl World {
  fn new(mailbox: &str, marker: bool, with_timeout: bool) -> Self {
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32))
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
      .with_setup(
        LoggersSetup::defaults()
          .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
      );
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "ActorTimers",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let clock = ControlledClock::default();
    system.set_clock(Arc::new(clock.clone()));
    system.register_control_message::<Command>();
    system.register_not_influence_receive_timeout::<Command>();
    system.register_not_influence_receive_timeout::<TickWithoutTimeout>();
    let observed = Arc::new(Mutex::new(Observed { alive: true, ..Observed::default() }));
    let shared = Arc::clone(&observed);
    let props = Props::new(move || TimerActor {
      observed: Arc::clone(&shared),
      stashing: false,
      fail_on_payload: false,
      with_timeout,
    })
    .with_mailbox(mailbox);
    let actor = system.actor_of(props);
    system.run_until_idle();
    Self { system, clock, actor, observed, deque: mailbox == DEQUE, marker }
  }

  /// Sends a command and has the actor handle it.
  fn command(&mut self, command: Command) {
    self.actor.tell(command, self.system.dead_letters());
    assert!(self.system.run_one(), "the actor handles the command");
  }

  fn drain_ticks(&self) {
    while let TickOutcome::Advanced = self.system.advance_scheduler_tick() {}
  }

  /// Moves the clock by a tick-aligned duration, after the wheel has
  /// taken the timers started at the current time.
  fn elapse(&self, mut left: Duration) {
    self.drain_ticks();
    while !left.is_zero() {
      self.clock.0.fetch_add(TICK.as_nanos() as u64, Ordering::SeqCst);
      left -= TICK;
      self.drain_ticks();
    }
  }

  fn apply(&mut self, action: &str) {
    let (name, arguments) = parse(action);
    match name {
      | "init" => {},
      | "startSingle" => self.command(Command::StartSingle(arguments[0].into(), payload(arguments[1]))),
      | "startRepeating" => {
        let repeated = payload(arguments[1]).unwrap_or_else(|| panic!("`{action}` repeats a PoisonPill"));
        self.command(Command::StartRepeating(arguments[0].into(), repeated));
      },
      | "cancelTimer" => self.command(Command::Cancel(arguments[0].into())),
      | "fireTimer" => {
        assert_eq!(self.observed.lock().unwrap().timers, vec![arguments[0]], "`{action}` fires the only timer");
        self.elapse(DELAY);
      },
      | "deliverNext" => assert!(self.system.run_one(), "`{action}` hands a message to the actor"),
      | "deliverTimerAndFail" => {
        self.command(Command::FailOnNextPayload);
        assert!(self.system.run_one(), "`{action}` hands the timer message to the actor");
        self.command(Command::Settle);
      },
      | "triggerRestart" => {
        self.command(Command::Throw);
        if self.deque {
          // A control message cannot pass the stash the restart puts back to
          // the front of the mailbox; the drive that finishes the restart
          // hands over the marker stashed ahead of the timer messages.
          self.system.run_one();
        } else {
          self.command(Command::Settle);
        }
      },
      | "stopActor" => {
        self.command(Command::Stop);
        self.system.run_until_idle();
      },
      | "enterStashing" => {
        self.command(Command::EnterStashing);
        if self.marker {
          self.actor.tell(Marker, self.system.dead_letters());
          assert!(self.system.run_one(), "the actor stashes the marker");
        }
      },
      | "stopStashingAndUnstashAll" => self.command(Command::UnstashAll),
      | other => panic!("unexpected step `{other}`"),
    }
  }

  fn observe(&self) -> Observed {
    let observed = self.observed.lock().unwrap();
    Observed {
      delivered: observed.delivered.clone(),
      alive: observed.alive,
      timers: observed.timers.clone(),
      pre_restart: observed.pre_restart.clone(),
      post_stop: observed.post_stop.clone(),
      timeouts: observed.timeouts,
    }
  }

  fn queued_deliveries(&mut self) -> usize {
    let mut count = 0;
    while self.system.run_one() {
      count += 1;
    }
    count
  }

  fn deadline_rearmed(&mut self) -> bool {
    let last_delivery = self.clock.monotonic();
    self.elapse(RECEIVE_TIMEOUT - last_delivery);
    self.system.run_until_idle();
    let rearmed = self.observed.lock().unwrap().timeouts == 0;
    if rearmed {
      self.elapse(last_delivery - TICK);
      self.system.run_until_idle();
      assert_eq!(self.observed.lock().unwrap().timeouts, 0, "the rearmed deadline is still one tick away");
      self.elapse(TICK);
      self.system.run_until_idle();
    }
    assert_eq!(self.observed.lock().unwrap().timeouts, 1, "the original or rearmed deadline must fire exactly once");
    rearmed
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first step at which the system differs from the run, with the action,
/// what the run expects, and what the system shows.
#[derive(Debug, PartialEq, Eq)]
enum Observation {
  Actor(Observed),
  Queued(usize),
  DeadlineRearmed(bool),
}

type Departure = Box<(usize, String, Observation, Observation)>;

fn replay(run: &str, rows: Vec<Row>) -> Result<(), Departure> {
  let stashes = rows.iter().any(|row| row.action == "enterStashing");
  let restarts = rows.iter().any(|row| row.action == "triggerRestart");
  let checks_deadline = matches!(
    run,
    "nonInfluencingTimerKeepsDeadlineTest"
      | "influencingTimerRearmsDeadlineTest"
      | "discardedNonInfluencingTimerKeepsDeadlineTest"
      | "discardedInfluencingTimerRearmsDeadlineTest"
  );
  let last_index = rows.len().checked_sub(1).expect("a run has an initial state");
  let mut world = World::new(if stashes { DEQUE } else { CONTROL_AWARE }, stashes && restarts, checks_deadline);
  for (index, row) in rows.into_iter().enumerate() {
    world.apply(&row.action);
    let observed = world.observe();
    let expected = Observed {
      delivered: row.w.delivered,
      alive: row.w.alive,
      timers: row.w.timers,
      pre_restart: row.w.pre_restart,
      post_stop: row.w.post_stop,
      timeouts: 0,
    };
    if observed != expected {
      return Err(Box::new((index, row.action, Observation::Actor(expected), Observation::Actor(observed))));
    }
    if index == last_index {
      let check = match run {
        | "singleTaskCannotFireAgainWhileQueuedTest" => {
          Some((Observation::Queued(row.w.queued), Observation::Queued(world.queued_deliveries())))
        },
        | _ if checks_deadline => Some((
          Observation::DeadlineRearmed(row.w.timer_deadline_rearms > 0),
          Observation::DeadlineRearmed(world.deadline_rearmed()),
        )),
        | _ => None,
      };
      if let Some((expected, actual)) = check.filter(|(expected, actual)| expected != actual) {
        return Err(Box::new((index, row.action, expected, actual)));
      }
    }
  }
  Ok(())
}

#[test]
fn actor_timers_replays_the_runs() {
  let runs = runs(include_str!("actor_timers_traces.json"));
  assert_eq!(runs.len(), 19, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(run, rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn actor_timers_rejects_each_mutant() {
  // Each broken mode with the step at which it departs from the system.
  for (mutant, json, step) in [
    ("BugIgnoreOwner", include_str!("actor_timers_BugIgnoreOwner_traces.json"), "deliverNext"),
    ("BugIgnoreGen", include_str!("actor_timers_BugIgnoreGen_traces.json"), "deliverNext"),
    ("BugKeepSingleActive", include_str!("actor_timers_BugKeepSingleActive_traces.json"), "deliverNext"),
    ("BugSkipCancelOnRestart", include_str!("actor_timers_BugSkipCancelOnRestart_traces.json"), "triggerRestart"),
    ("BugSkipCancelOnStop", include_str!("actor_timers_BugSkipCancelOnStop_traces.json"), "stopActor"),
    ("BugPassWrappedOnFail", include_str!("actor_timers_BugPassWrappedOnFail_traces.json"), "deliverTimerAndFail"),
    ("BugStashWrappedTimer", include_str!("actor_timers_BugStashWrappedTimer_traces.json"), "deliverNext"),
    ("BugRefireSingleTask", include_str!("actor_timers_BugRefireSingleTask_traces.json"), "fireTimer(\"T\")"),
    ("BugLoseTimeoutMarker", include_str!("actor_timers_BugLoseTimeoutMarker_traces.json"), "deliverNext"),
    // The system hands the stashed message to the new incarnation, which the
    // copy that drops the stash on a restart never delivers.
    ("RestartDropsStash", include_str!("actor_timers_RestartDropsStash_traces.json"), "stopActor"),
  ] {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      let Err(departure) = replay(run, rows) else {
        panic!("{mutant} {run}: the system follows the mutant");
      };
      assert_eq!(departure.1, step, "{mutant} {run}: departs elsewhere: {departure:?}");
      if mutant == "BugRefireSingleTask" {
        assert_eq!((departure.2, departure.3), (Observation::Queued(2), Observation::Queued(1)), "{mutant} {run}");
      } else if mutant == "BugLoseTimeoutMarker" {
        assert_eq!(
          (departure.2, departure.3),
          (Observation::DeadlineRearmed(true), Observation::DeadlineRearmed(false)),
          "{mutant} {run}"
        );
      }
    }
  }
}
