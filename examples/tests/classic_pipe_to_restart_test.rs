// SPDX-License-Identifier: Apache-2.0

//! A restarted repository must never consume a slot on behalf of an older operation.

use std::{
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Kill, Props, Status,
  },
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_examples::classic_pipe_to::{CustomerRepository, Update, UpdateResult};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct Parent {
  store: ActorRef,
  timeout: Timeout,
  restart: bool,
}

impl Actor for Parent {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    if self.restart {
      SupervisorStrategy::one_for_one(1)
    } else {
      SupervisorStrategy::default_strategy()
    }
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let store = self.store.clone();
    let timeout = self.timeout;
    let child = ctx.actor_of_anonymous(Props::new(move || CustomerRepository::new(store.clone(), timeout)));
    let caller = ctx.sender();
    ctx.tell(&caller, child);
    Ok(())
  }
}

pub(super) fn spawn(system: &mut ActorSystem, store: ActorRef, restart: bool) -> ActorRef {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let parent =
    system.actor_of(Props::new(move || Parent { store: store.clone(), timeout: Timeout::new(limit), restart }));
  let child = parent.ask(());
  system.run_until_idle();
  child.try_await_result(limit).unwrap().downcast_ref::<ActorRef>().unwrap().clone()
}

pub(super) fn shutdown(system: &mut ActorSystem) {
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).unwrap();
}

#[test]
fn classic_pipe_to_default_supervision_stops_on_kill() {
  let mut system = ActorSystem::new("stop", Arc::new(ChannelBoundary::new()));
  let store = system.function_ref("store", |_, _| {});
  let repository = spawn(&mut system, store, false);
  repository.tell(Kill, repository.no_sender());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&repository));
  shutdown(&mut system);
}

fn restart_with_outstanding_update(queued: bool) {
  let mut system = ActorSystem::new("restart", Arc::new(ChannelBoundary::new()));
  let (tx, requests) = mpsc::channel();
  let store = system.function_ref("store", move |sender, message| {
    tx.send((*message.downcast_ref::<Update>().unwrap(), sender.unwrap().clone())).unwrap();
  });
  let repository = spawn(&mut system, store, true);
  let (tx, replies) = mpsc::channel();
  let old = system.function_ref("old", {
    let tx = tx.clone();
    move |_, msg| tx.send(("old", msg.downcast_ref::<UpdateResult>().unwrap().clone())).unwrap()
  });
  let current = system.function_ref("current", move |_, msg| {
    tx.send(("current", msg.downcast_ref::<UpdateResult>().unwrap().clone())).unwrap();
  });
  repository.tell(Update(7), old);
  system.run_until_idle();
  let (original, stale) = requests.try_recv().unwrap();
  assert_eq!(original, Update(7));
  repository.tell(Kill, repository.no_sender());
  for id in 7..17 {
    repository.tell(Update(id), current.clone());
  }
  if !queued {
    system.run_until_idle();
  }
  stale.tell(Status::success(()), stale.no_sender());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&repository));
  let active = requests.try_iter().collect::<Vec<_>>();
  assert_eq!(active.len(), 10);
  assert_eq!(active[0].0, original);
  repository.tell(Update(17), current.clone());
  system.run_until_idle();
  assert!(requests.try_recv().is_err(), "stale completion freed the reused slot");
  assert_eq!(
    replies.try_iter().collect::<Vec<_>>(),
    [("current", UpdateResult::Failed(17, "Max 10 concurrent operations supported".into()))]
  );
  let live = &active[0].1;
  live.tell(Status::success(()), live.no_sender());
  system.run_until_idle();
  assert_eq!(replies.try_iter().collect::<Vec<_>>(), [("current", UpdateResult::Saved(7))]);
  repository.tell(Update(18), current);
  system.run_until_idle();
  assert_eq!(requests.try_recv().unwrap().0, Update(18));
  assert!(replies.try_recv().is_err());
  shutdown(&mut system);
}

#[test]
fn classic_pipe_to_queued_completion_cannot_release_a_reused_slot() {
  restart_with_outstanding_update(true);
}

#[test]
fn classic_pipe_to_late_storage_reply_cannot_release_a_reused_slot() {
  restart_with_outstanding_update(false);
}
