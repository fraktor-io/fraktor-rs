// SPDX-License-Identifier: Apache-2.0

//! Replay primary and backup races on the Classic scheduler with a virtual clock.

use std::{
  collections::BTreeMap,
  sync::{
    mpsc::{self, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef, actor_system::ActorSystem, logging::LogLevel, setup::ActorSystemSetup, LoggingSettings, Props,
  SchedulerSettings,
};
use fraktor_examples::{
  classic_tail_chopping::{Lookup, Outcome, Reply, TailChopping},
  no_std_minimal::NoStdClock,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);

#[derive(Deserialize)]
struct Step {
  action: String,
  seen: Vec<String>,
  stopped: bool,
}

fn replica(system: &mut ActorSystem, name: &'static str, events: Sender<(ActorRef, &'static str)>) -> ActorRef {
  system.function_ref(name, move |sender, message| {
    assert!(message.downcast_ref::<Lookup>().is_some());
    events.send((sender.unwrap().clone(), name)).unwrap();
  })
}

fn replay(steps: &[Step]) -> Vec<Vec<&'static str>> {
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-race", Arc::new(ChannelBoundary::new()), setup);
  let clock = NoStdClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let (events, log) = mpsc::channel();
  let primary = replica(&mut system, "primary", events.clone());
  let backup = replica(&mut system, "backup", events.clone());
  let requester = system.function_ref("requester", move |sender, message| {
    let event = match message.downcast_ref::<Outcome>().unwrap() {
      | Outcome::Found(value) => *value,
      | Outcome::TimedOut => "timeout",
    };
    events.send((sender.unwrap().clone(), event)).unwrap();
  });
  // Allow one wheel tick of rounding within each 100 ms model interval.
  let targets = (primary.clone(), backup.clone());
  let actor = system.actor_of(Props::new(move || {
    TailChopping::new(
      targets.0.clone(),
      targets.1.clone(),
      Duration::from_millis(180),
      Duration::from_millis(280),
      requester.clone(),
    )
  }));
  let mut seen = Vec::new();
  let mut states = Vec::new();
  for step in steps {
    match step.action.as_str() {
      | "init" => assert!(states.is_empty()),
      | "tick" => {
        for _ in 0..10 {
          clock.advance(TICK);
          system.run_until_idle();
        }
      },
      | r#"reply("primary")"# => actor.tell(Reply("primary-reply"), primary.clone()),
      | r#"reply("backup")"# => actor.tell(Reply("backup-reply"), backup.clone()),
      | other => panic!("unknown action {other}"),
    }
    system.run_until_idle();
    for (sender, event) in log.try_iter() {
      assert_eq!(sender, actor);
      seen.push(event);
    }
    assert_eq!(system.is_actor_terminated(&actor), step.stopped, "{}", step.action);
    states.push(seen.clone());
  }
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).unwrap();
  states
}

#[test]
fn classic_tail_chopping_replays() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_tail_chopping_example_traces.json")).unwrap();
  assert_eq!(traces.len(), 4);
  for (name, steps) in traces {
    for (step, observed) in steps.iter().zip(replay(&steps)) {
      assert_eq!(observed, step.seen, "{name}: {}", step.action);
    }
  }
}

#[test]
fn classic_tail_chopping_rejects_reply_after_stop() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_tail_chopping_example_reply_after_stop_traces.json")).unwrap();
  let steps = &traces["backupTest"];
  let observed = replay(steps);
  let first = steps.iter().zip(&observed).position(|(step, actual)| step.seen != *actual).unwrap();
  assert_eq!(steps[first].action, r#"reply("primary")"#);
  assert_eq!(steps[first].seen, ["primary", "backup", "backup-reply", "primary-reply"]);
  assert_eq!(observed[first], ["primary", "backup", "backup-reply"]);
}
