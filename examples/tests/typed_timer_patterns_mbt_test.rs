// SPDX-License-Identifier: Apache-2.0

//! Replay Quint traces using the example behaviors and the real typed scheduler.
//! Each step drains the system and checks the messages observed so far.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_examples::{
  typed_mini_rate_limiter::{rate_limiter, Command as LimiterCommand, Permit, Request},
  typed_tail_chopping::{tail_chopping, Lookup, Outcome},
  typed_timer_buncher::{buncher, Command as BuncherCommand},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::{de::DeserializeOwned, Deserialize};

const UNIT: Duration = Duration::from_millis(100);
const TICK: Duration = Duration::from_millis(10);
// Observe a single-shot deadline inside the second model unit, leaving room
// for the scheduler wheel to round the reservation to a tick.
const SINGLE_DELAY: Duration = Duration::from_millis(180);
const BUNCHER: &str = include_str!("fixtures/typed_timer_buncher_example_traces.json");
const TAIL_CHOPPING: &str = include_str!("fixtures/typed_tail_chopping_example_traces.json");
const LIMITER: &str = include_str!("fixtures/typed_mini_rate_limiter_example_traces.json");

#[derive(Clone, Default)]
struct ReplayClock(Arc<AtomicU64>);

impl Clock for ReplayClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct System {
  kit: ActorTestKit,
  clock: ReplayClock,
}

impl System {
  fn new() -> Self {
    let clock = ReplayClock::default();
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64))
      .with_setup(ClockSetup::new(Arc::new(clock.clone())))
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let kit = ActorTestKit::with_setup("TimerExampleReplay", setup);
    Self { kit, clock }
  }

  fn drain(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }

  fn advance(&self) {
    for _ in 0..UNIT.as_nanos() / TICK.as_nanos() {
      self.clock.0.fetch_add(TICK.as_nanos() as u64, Ordering::SeqCst);
      while let TickOutcome::Advanced = self.kit.system().classic().advance_scheduler_tick() {}
      self.drain();
    }
  }

  fn record<M, E>(&self, output: &Arc<Mutex<Vec<E>>>, map: impl Fn(M) -> E + Send + Sync + 'static) -> ActorRef<M>
  where
    M: Send + 'static,
    E: Send + 'static,
  {
    let output = Arc::clone(output);
    self.kit.spawn(Behaviors::receive_message(move |message| {
      let event = map(message);
      output.lock().expect("recorded messages").push(event);
      Behaviors::same()
    }))
  }
}

impl Drop for System {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Deserialize)]
struct Row<E> {
  action: String,
  seen: Vec<E>,
}

#[derive(Debug, PartialEq, Eq)]
struct Difference<E> {
  run: String,
  index: usize,
  action: String,
  expected: Vec<E>,
  actual: Vec<E>,
}

fn replay<E, Step>(fixtures: &str, new_run: impl Fn() -> Step) -> Result<(), Difference<E>>
where
  E: DeserializeOwned + PartialEq,
  Step: FnMut(&str) -> Vec<E>,
{
  let runs: BTreeMap<String, Vec<Row<E>>> = serde_json::from_str(fixtures).expect("decode Quint example traces");
  for (run, rows) in runs {
    let mut step = new_run();
    for (index, row) in rows.into_iter().enumerate() {
      let actual = step(&row.action);
      if row.seen != actual {
        return Err(Difference { run, index, action: row.action, expected: row.seen, actual });
      }
    }
  }
  Ok(())
}

fn parameter<'a>(action: &'a str, prefix: &str) -> Option<&'a str> {
  action.strip_prefix(prefix)?.strip_suffix(')')
}

fn buncher_run() -> impl FnMut(&str) -> Vec<Vec<String>> {
  let system = System::new();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let mut actor = None;
  move |action| {
    if let Some(size) = parameter(action, "start(") {
      let target = system.record(&seen, |batch| batch);
      actor = Some(system.kit.spawn(buncher(target, size.parse().expect("batch size"), SINGLE_DELAY)));
    } else if let Some(item) = parameter(action, "add(") {
      actor.as_ref().expect("started buncher").tell(BuncherCommand::Add(item.trim_matches('"').to_owned()));
    } else if action == "tick" {
      system.advance();
    } else {
      panic!("unknown Buncher action {action}");
    }
    system.drain();
    seen.lock().expect("recorded batches").clone()
  }
}

fn tail_chopping_run() -> impl FnMut(&str) -> Vec<String> {
  let system = System::new();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let primary_reply = Arc::new(Mutex::new(None));
  let backup_reply = Arc::new(Mutex::new(None));
  let primary = lookup_target(&system, &seen, &primary_reply, "primary");
  let backup = lookup_target(&system, &seen, &backup_reply, "backup");
  move |action| {
    match action {
      | "init" => {
        let outcomes = system.record(&seen, |outcome| match outcome {
          | Outcome::Found(reply) => reply.to_owned(),
          | Outcome::TimedOut => "timeout".to_owned(),
        });
        system.kit.spawn(tail_chopping(primary.clone(), backup.clone(), SINGLE_DELAY, SINGLE_DELAY, outcomes));
      },
      | "tick" => system.advance(),
      | "reply(\"primary\")" => reply_from(&primary_reply, "primary-reply"),
      | "reply(\"backup\")" => reply_from(&backup_reply, "backup-reply"),
      | _ => panic!("unknown TailChopping action {action}"),
    }
    system.drain();
    seen.lock().expect("recorded lookups and outcomes").clone()
  }
}

fn lookup_target(
  system: &System,
  seen: &Arc<Mutex<Vec<String>>>,
  reply: &Arc<Mutex<Option<ActorRef<&'static str>>>>,
  name: &'static str,
) -> ActorRef<Lookup> {
  let reply = Arc::clone(reply);
  system.record(seen, move |lookup: Lookup| {
    *reply.lock().expect("lookup reply address") = Some(lookup.reply_to);
    name.to_owned()
  })
}

fn reply_from(reply: &Mutex<Option<ActorRef<&'static str>>>, value: &'static str) {
  let address = reply.lock().expect("lookup reply address").clone().expect("lookup was sent");
  address.tell(value);
}

fn limiter_run() -> impl FnMut(&str) -> Vec<[u32; 2]> {
  let system = System::new();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let reply_to = system.record(&seen, |permit| match permit {
    | Permit::Granted(id) => [1, id],
    | Permit::QueueFull(id) => [0, id],
  });
  let actor = system.kit.spawn(rate_limiter(UNIT));
  move |action| {
    if let Some(item) = parameter(action, "acquire(") {
      let id = item.parse().expect("permit ID");
      actor.tell(LimiterCommand::Acquire(Request { id, reply_to: reply_to.clone() }));
    } else {
      match action {
        | "init" => {},
        | "tick" => system.advance(),
        | _ => panic!("unknown rate limiter action {action}"),
      }
    }
    system.drain();
    seen.lock().expect("recorded permits").clone()
  }
}

#[test]
fn typed_timer_buncher_replays() {
  replay(BUNCHER, buncher_run).expect("the real Buncher matches each Quint step");
}

#[test]
fn typed_tail_chopping_replays() {
  replay(TAIL_CHOPPING, tail_chopping_run).expect("real TailChopping matches each Quint step");
}

#[test]
fn typed_mini_rate_limiter_replays() {
  replay(LIMITER, limiter_run).expect("the real rate limiter matches each Quint step");
}

#[test]
fn typed_timer_buncher_rejects_mutant() {
  let fixture = include_str!("fixtures/typed_timer_buncher_example_early_first_flush_traces.json");
  let difference = replay(fixture, buncher_run).expect_err("the real actor holds the first item");
  assert_eq!(
    (difference.run.as_str(), difference.index, difference.action.as_str()),
    ("maxSizeOneTest", 1, "add(\"one\")")
  );
  assert_eq!(difference.expected, vec![vec!["one".to_owned()]]);
  assert!(difference.actual.is_empty());
}

#[test]
fn typed_tail_chopping_rejects_mutant() {
  let fixture = include_str!("fixtures/typed_tail_chopping_example_reply_after_stop_traces.json");
  let difference = replay(fixture, tail_chopping_run).expect_err("the real actor stops on the first reply");
  assert_eq!(
    (difference.run.as_str(), difference.index, difference.action.as_str()),
    ("backupTest", 4, "reply(\"primary\")")
  );
  assert_eq!(difference.expected, ["primary", "backup", "backup-reply", "primary-reply"]);
  assert_eq!(difference.actual, ["primary", "backup", "backup-reply"]);
}

#[test]
fn typed_mini_rate_limiter_rejects_mutant() {
  let fixture = include_str!("fixtures/typed_mini_rate_limiter_example_third_waiter_traces.json");
  let difference = replay(fixture, limiter_run).expect_err("the real actor rejects the third waiter");
  assert_eq!((difference.run.as_str(), difference.index, difference.action.as_str()), ("refillTest", 5, "acquire(4)"));
  assert_eq!(difference.expected, [[1, 1]]);
  assert_eq!(difference.actual, [[1, 1], [0, 4]]);
}
