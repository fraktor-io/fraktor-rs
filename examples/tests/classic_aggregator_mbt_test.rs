// SPDX-License-Identifier: Apache-2.0

//! Replay hotel replies and receive timeouts against a Classic aggregator.

use std::{
  collections::BTreeMap,
  sync::{
    mpsc::{self, Sender},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_examples::{
  classic_aggregator::{AggregatedQuotes, Aggregator, Quote, RequestQuote},
  no_std_minimal::NoStdClock,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
const IDLE: Duration = Duration::from_millis(180);

#[derive(Deserialize)]
struct Step {
  action: String,
  results: Vec<Vec<String>>,
}

fn setup() -> (ActorSystem, NoStdClock) {
  let clock = NoStdClock::new();
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64))
    .with_setup(ClockSetup::new(Arc::new(clock.clone())))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system = ActorSystem::with_setup("classic-quotes", Arc::new(ChannelBoundary::new()), setup);
  (system, clock)
}

fn advance(system: &mut ActorSystem, clock: &NoStdClock) {
  for _ in 0..10 {
    clock.advance(TICK);
    system.run_until_idle();
  }
}

fn hotel(system: &mut ActorSystem, name: &'static str, requests: Sender<(&'static str, ActorRef)>) -> ActorRef {
  system.function_ref(name, move |sender, message| {
    assert!(message.downcast_ref::<RequestQuote>().is_some());
    requests.send((name, sender.unwrap().clone())).unwrap();
  })
}

fn replay(steps: &[Step]) -> Vec<Vec<Vec<String>>> {
  let (mut system, clock) = setup();
  let (tx, requests) = mpsc::channel();
  let first = hotel(&mut system, "first", tx.clone());
  let second = hotel(&mut system, "second", tx);
  let (results, rx) = mpsc::channel();
  let requester = system.function_ref("requester", move |sender, message| {
    let aggregate = message.downcast_ref::<AggregatedQuotes>().unwrap();
    results.send((sender.unwrap().clone(), aggregate.clone())).unwrap();
  });
  let hotels = [first.clone(), second.clone()];
  let actor = system.actor_of(Props::new(move || Aggregator::hotels(hotels.clone(), requester.clone(), IDLE)));
  let mut states = Vec::new();
  let mut observed = Vec::new();
  for step in steps {
    match step.action.as_str() {
      | "init" => {
        system.run_until_idle();
        let calls = requests.try_iter().collect::<Vec<_>>();
        assert_eq!(calls.len(), 2);
        assert!(calls.contains(&("first", actor.clone())));
        assert!(calls.contains(&("second", actor.clone())));
      },
      | "tick" => advance(&mut system, &clock),
      | r##"quote("#1")"## => actor.tell(Quote { hotel: "#1".into(), price: 100 }, first.clone()),
      | r##"quote("#2")"## => actor.tell(Quote { hotel: "#2".into(), price: 95 }, second.clone()),
      | other => panic!("unknown action {other}"),
    }
    system.run_until_idle();
    assert!(requests.try_recv().is_err());
    for (sender, aggregate) in rx.try_iter() {
      assert_eq!(sender, actor);
      observed.push(
        aggregate
          .quotes
          .into_iter()
          .map(|quote| {
            assert_eq!(quote.price, if quote.hotel == "#1" { 100 } else { 95 });
            quote.hotel
          })
          .collect::<Vec<_>>(),
      );
    }
    assert_eq!(system.is_actor_terminated(&actor), !observed.is_empty());
    states.push(observed.clone());
  }
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
  states
}

#[test]
fn classic_aggregator_replays() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_aggregator_example_traces.json")).unwrap();
  assert_eq!(traces.len(), 3);
  for (name, steps) in traces {
    for (step, actual) in steps.iter().zip(replay(&steps)) {
      assert_eq!(actual, step.results, "{name}: {}", step.action);
    }
  }
}

#[test]
fn classic_aggregator_rejects_early_timeout() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_aggregator_example_early_timeout_traces.json")).unwrap();
  let steps = &traces["emptyTest"];
  let observed = replay(steps);
  assert_eq!(steps[1].results, vec![Vec::<String>::new()]);
  assert!(observed[1].is_empty());
  assert_eq!(observed[2], steps[1].results);
}

#[test]
fn classic_aggregator_rejects_a_second_result_after_timeout() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_aggregator_example_late_reply_traces.json")).unwrap();
  let steps = &traces["partialTest"];
  let observed = replay(steps);
  assert_eq!(steps.len(), 6);
  assert_eq!(observed.len(), steps.len());
  for (step, actual) in steps[..5].iter().zip(&observed[..5]) {
    assert_eq!(&step.results, actual, "unexpected divergence at {}", step.action);
  }
  assert_eq!(steps[4].action, "tick");
  assert_eq!(observed[4], vec![vec!["#1"]]);
  assert_eq!(steps[5].action, r##"quote("#2")"##);
  assert_eq!(steps[5].results.len(), 2);
  assert_eq!(steps[5].results, vec![vec!["#1"], vec!["#2", "#1"]]);
  assert_eq!(observed[5].len(), 1);
  assert_eq!(observed[5], observed[4]);
}

#[test]
fn classic_aggregator_preserves_arrival_order_until_the_count_or_timeout() {
  for (expected, replies) in [(3, vec!["a", "b", "c"]), (3, vec!["a", "c"]), (0, vec!["a"]), (0, vec![])] {
    let (mut system, clock) = setup();
    let (tx, rx) = mpsc::channel();
    let requester = system.function_ref("requester", move |_, message| {
      tx.send(message.downcast_ref::<Vec<&'static str>>().unwrap().clone()).unwrap();
    });
    let input = replies.clone();
    let actor = system.actor_of(Props::new(move || {
      let input = input.clone();
      Aggregator::new(
        move |collector| {
          for reply in &input {
            collector.tell(*reply, collector.no_sender());
          }
        },
        expected,
        requester.clone(),
        |values: Vec<&'static str>| values,
        IDLE,
      )
    }));
    system.run_until_idle();
    if expected == 0 || replies.len() < expected {
      advance(&mut system, &clock);
      assert!(rx.try_recv().is_err());
      assert!(!system.is_actor_terminated(&actor));
      advance(&mut system, &clock);
    }
    assert_eq!(rx.try_recv().unwrap(), replies);
    assert!(system.is_actor_terminated(&actor));
    assert!(rx.try_recv().is_err());
    let terminated = system.terminate();
    system.run_until_idle();
    terminated.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
  }
}
