// SPDX-License-Identifier: Apache-2.0

//! Replays `mailbox_throughput.qnt` against two actors on a dispatcher with one thread.

use std::{sync::mpsc::Sender, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, dispatch_settings::DispatchSettings},
  dispatch::Throughput,
};
use quint_connect::Result;

use crate::{
  cast::{Command, Event, House, Pool, Work, Worker, GENEROUS, SHORT},
  replay::{assert_each_is_caught, Broken, Observation, Picks, Stage, Walks},
};

const ONE_THREAD: &str = "one-thread";
const THROUGHPUT: u32 = 2;

/// The actors in the order in which they began to handle a message.
impl Observation for Vec<String> {
  fn differences(&self, other: &Self) -> Vec<&'static str> {
    if self == other {
      Vec::new()
    } else {
      vec!["began"]
    }
  }
}

struct Pair {
  control: Option<Sender<Command>>,
  actors: [(&'static str, ActorRef); 2],
  house: House,
}

struct SharedThread {
  pool: Pool,
  limit: Duration,
  began: Vec<String>,
  pair: Option<Pair>,
}

impl SharedThread {
  fn new(pool: Pool, limit: Duration) -> Self {
    Self { pool, limit, began: Vec::new(), pair: None }
  }
}

impl Stage for SharedThread {
  type Observation = Vec<String>;

  fn start(&mut self) -> Result<()> {
    self.began.clear();
    self.pair = None;
    let one_thread = self.pool.factory(1);
    let dispatchers = self.pool.dispatchers().with_executor(ONE_THREAD, one_thread, Throughput::new(THROUGHPUT));
    let mut house = House::open(dispatchers, DispatchSettings::new(), self.limit);
    let props = Worker::props(&house.reports).with_dispatcher(ONE_THREAD);
    let actors = ["a", "b"].map(|name| (name, house.system.actor_of(props.clone())));
    self.pair = Some(Pair { control: None, actors, house });
    Ok(())
  }

  fn perform(&mut self, action: &str, picks: Picks<'_>) -> Result<()> {
    let pair = self.pair.as_mut().expect("a walk starts with `init`");
    match action {
      | "sendMessage" => {
        let name = picks.name("receiver");
        let (_, actor) = pair.actors.iter().find(|(actor, _)| *actor == name).expect("the receiver exists");
        actor.tell(Work { name, nth: 0 }, actor.no_sender());
      },
      | "messageBegins" | "turnBugHasNoLimit" => {
        let began = pair.house.pick_event(|event| matches!(event, Event::Began { .. }));
        if let Some(Event::Began { work, control, .. }) = began {
          self.began.push(work.name);
          pair.control = Some(control);
        }
      },
      | "handlerReturns" => pair.control.take().expect("a handler runs").send(Command::Return)?,
      // Nothing shows where a turn begins or ends, except which actor handles the next message.
      | "turnBegins" | "turnEnds" | "turnBugForgetsActor" => {},
      | other => panic!("no actor performs `{other}`"),
    }
    Ok(())
  }

  fn observation(&self) -> Vec<String> {
    self.began.clone()
  }
}

const WALKS: Walks = Walks { spec: "mailbox_throughput", init: "init", step: "settledStep", count: 150, steps: 30 };
const ACTIONS: [&str; 6] = ["init", "sendMessage", "handlerReturns", "turnBegins", "messageBegins", "turnEnds"];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_on_one_fork_join_thread_take_turns() {
  WALKS.assert_agreement(SharedThread::new(Pool::ForkJoin, GENEROUS), &ACTIONS);
}

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_on_one_pool_thread_take_turns() {
  WALKS.assert_agreement(SharedThread::new(Pool::ThreadPool, GENEROUS), &ACTIONS);
}

const BROKEN: [Broken; 2] = [
  Broken { init: "init", step: "any { settledStep, turnBugHasNoLimit }", caught: &[("turnBugHasNoLimit", &["began"])] },
  Broken { init: "init", step: "any { settledStep, turnBugForgetsActor }", caught: &[("messageBegins", &["began"])] },
];

#[test]
#[ignore = "requires the repository's pinned quint on PATH"]
fn two_actors_on_one_thread_differ_from_each_broken_turn() {
  assert_each_is_caught(WALKS, &BROKEN, || SharedThread::new(Pool::ThreadPool, SHORT));
}
