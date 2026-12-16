// SPDX-License-Identifier: Apache-2.0

//! Replay interleaved deliveries against two live children of one Home.

use std::{
  collections::BTreeMap,
  sync::{
    mpsc::{self, Receiver, RecvTimeoutError},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::ActorSystem, Props};
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_examples::classic_per_session_child::{Fetch, Home, Keys, LeaveHome, ReadyToLeaveHome, Wallet};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

#[derive(Deserialize)]
struct Step {
  action: String,
  alice: SessionState,
  bobby: SessionState,
}

#[derive(Deserialize)]
struct SessionState {
  done: bool,
}

struct Caller {
  who: &'static str,
  child: ActorRef,
  replies: Receiver<(ActorRef, ReadyToLeaveHome)>,
  replied: bool,
}

impl Caller {
  fn start(
    system: &mut ActorSystem,
    home: &ActorRef,
    who: &'static str,
    requests: &Receiver<(ActorRef, Fetch)>,
  ) -> Self {
    let (tx, replies) = mpsc::channel();
    let requester = system.function_ref(who, move |sender, message| {
      tx.send((sender.unwrap().clone(), message.downcast_ref::<ReadyToLeaveHome>().unwrap().clone())).unwrap();
    });
    home.tell(LeaveHome(who.into()), requester);
    system.run_until_idle();
    let queries = requests.try_iter().collect::<Vec<_>>();
    assert_eq!(queries.len(), 2);
    let child = queries[0].0.clone();
    assert!(queries.contains(&(child.clone(), Fetch::Keys(who.into()))));
    assert!(queries.contains(&(child.clone(), Fetch::Wallet(who.into()))));
    assert_eq!(child.path().parent(), home.path());
    Self { who, child, replies, replied: false }
  }

  fn observe(&mut self, system: &ActorSystem) -> bool {
    for (sender, ready) in self.replies.try_iter() {
      assert!(!self.replied, "duplicate reply for {}", self.who);
      assert_eq!(sender, self.child);
      assert_eq!(
        ready,
        ReadyToLeaveHome { who: self.who.into(), keys: Keys(self.who.into()), wallet: Wallet(self.who.into()) }
      );
      self.replied = true;
    }
    assert_eq!(system.is_actor_terminated(&self.child), self.replied);
    self.replied
  }
}

fn replay(steps: &[Step]) -> Vec<(bool, bool)> {
  let mut system = ActorSystem::new("classic-session", Arc::new(ChannelBoundary::new()));
  let (tx, requests) = mpsc::channel();
  let cabinet = system.function_ref("cabinet", {
    let tx = tx.clone();
    move |sender, message| {
      let fetch = message.downcast_ref::<Fetch>().unwrap();
      assert!(matches!(fetch, Fetch::Keys(_)));
      tx.send((sender.unwrap().clone(), fetch.clone())).unwrap();
    }
  });
  let drawer = system.function_ref("drawer", move |sender, message| {
    let fetch = message.downcast_ref::<Fetch>().unwrap();
    assert!(matches!(fetch, Fetch::Wallet(_)));
    tx.send((sender.unwrap().clone(), fetch.clone())).unwrap();
  });
  let props = Props::new(move || Home::new(cabinet.clone(), drawer.clone()));
  let home = system.actor_of_named(props, "home").unwrap();
  let mut alice = Caller::start(&mut system, &home, "Alice", &requests);
  let mut bobby = Caller::start(&mut system, &home, "Bobby", &requests);
  assert_ne!(alice.child, bobby.child);
  let factor = TestTimeFactor::from_env();
  let mut states = Vec::new();
  for step in steps {
    match step.action.as_str() {
      | "init" => assert!(states.is_empty()),
      | "waitForAlice" => {
        let limit = factor.dilated(Duration::from_millis(20));
        assert_eq!(alice.replies.recv_timeout(limit), Err(RecvTimeoutError::Timeout));
      },
      | r#"deliver("Alice", "keys")"# => alice.child.tell(Keys("Alice".into()), alice.child.no_sender()),
      | r#"deliver("Alice", "wallet")"# => alice.child.tell(Wallet("Alice".into()), alice.child.no_sender()),
      | r#"deliver("Bobby", "keys")"# => bobby.child.tell(Keys("Bobby".into()), bobby.child.no_sender()),
      | r#"deliver("Bobby", "wallet")"# => bobby.child.tell(Wallet("Bobby".into()), bobby.child.no_sender()),
      | other => panic!("unknown action {other}"),
    }
    system.run_until_idle();
    assert!(!system.is_actor_terminated(&home));
    assert!(requests.try_recv().is_err());
    states.push((alice.observe(&system), bobby.observe(&system)));
  }
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(factor.dilated(Duration::from_secs(5))).unwrap();
  states
}

#[test]
fn classic_per_session_child_replays() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_per_session_child_example_traces.json")).unwrap();
  assert_eq!(traces.len(), 2);
  for steps in traces.values() {
    assert_eq!(replay(steps), steps.iter().map(|s| (s.alice.done, s.bobby.done)).collect::<Vec<_>>());
  }
}

#[test]
fn classic_per_session_child_rejects_first_reply() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_per_session_child_example_first_reply_traces.json")).unwrap();
  let steps = &traces["duplicateTest"];
  assert!(steps[1].alice.done);
  assert_eq!(replay(steps)[1], (false, false));
}

#[test]
fn classic_per_session_child_survives_the_callers_wait_timeout() {
  let factor = TestTimeFactor::from_env();
  let limit = factor.dilated(Duration::from_secs(5));
  let mut system = ActorSystem::new("late-wallet", Arc::new(ChannelBoundary::new()));
  let cabinet = system.function_ref("cabinet", |sender, message| {
    let child = sender.unwrap();
    let Fetch::Keys(who) = message.downcast_ref::<Fetch>().unwrap() else { panic!("expected keys request") };
    child.tell(Keys(who.clone()), child.no_sender());
  });
  let (tx, requests) = mpsc::channel();
  let drawer = system.function_ref("drawer", move |sender, message| {
    let Fetch::Wallet(who) = message.downcast_ref::<Fetch>().unwrap() else { panic!("expected wallet request") };
    tx.send((sender.unwrap().clone(), Wallet(who.clone()))).unwrap();
  });
  let props = Props::new(move || Home::new(cabinet.clone(), drawer.clone()));
  let home = system.actor_of_named(props, "home").unwrap();
  let reply = home.ask(LeaveHome("Alice".into()));
  system.run_until_idle();
  let (child, wallet) = requests.recv_timeout(limit).unwrap();
  let short_wait = factor.dilated(Duration::from_millis(20));
  assert!(matches!(reply.try_await_result(short_wait), Err(AskError::WaitTimedOut)));
  assert!(!system.is_actor_terminated(&child));

  child.tell(wallet, child.no_sender());
  system.run_until_idle();
  let message = reply.try_await_result(limit).unwrap();
  assert_eq!(message.downcast_ref::<ReadyToLeaveHome>().unwrap().who, "Alice");
  assert!(system.is_actor_terminated(&child));
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(limit).unwrap();
}
