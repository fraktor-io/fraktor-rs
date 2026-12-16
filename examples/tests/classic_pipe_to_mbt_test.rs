// SPDX-License-Identifier: Apache-2.0

//! Compare every observed admission and reply to the Quint trace, stopping at the first difference.

use std::{
  collections::BTreeMap,
  io,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::ActorSystem, Kill, Status};
use fraktor_examples::classic_pipe_to::{Update, UpdateResult};
use serde::Deserialize;

use super::classic_pipe_to_restart_test::{shutdown, spawn};

#[derive(Deserialize)]
struct Step {
  action: String,
  event: String,
  pending: usize,
}

#[derive(Debug, PartialEq, Eq)]
struct Difference<'a> {
  index: usize,
  action: &'a str,
  model: (&'a str, usize),
  observed: (&'static str, usize),
}

struct Repository {
  system: ActorSystem,
  actor: ActorRef,
  storage: Receiver<(Update, ActorRef)>,
  responses: Sender<(usize, UpdateResult)>,
  replies: Receiver<(usize, UpdateResult)>,
  active: Vec<(usize, ActorRef)>,
  old: Option<(usize, ActorRef)>,
}

impl Repository {
  fn new() -> Self {
    let mut system = ActorSystem::new("pipe-test", Arc::new(ChannelBoundary::new()));
    let (requests, storage) = mpsc::channel();
    let store = system.function_ref("store", move |sender, message| {
      requests.send((*message.downcast_ref::<Update>().unwrap(), sender.unwrap().clone())).unwrap();
    });
    let actor = spawn(&mut system, store, true);
    let (responses, replies) = mpsc::channel();
    Self { system, actor, storage, responses, replies, active: Vec::new(), old: None }
  }

  fn update(&mut self, id: usize) -> &'static str {
    let send = self.responses.clone();
    let requester = self.system.function_ref(&format!("caller-{id}"), move |_, message| {
      send.send((id, message.downcast_ref::<UpdateResult>().unwrap().clone())).unwrap();
    });
    self.actor.tell(Update(id), requester);
    self.system.run_until_idle();
    if let Ok((update, reply_to)) = self.storage.try_recv() {
      assert_eq!(update, Update(id));
      self.active.push((id, reply_to));
      "started"
    } else {
      assert_eq!(
        self.replies.try_recv().unwrap(),
        (id, UpdateResult::Failed(id, "Max 10 concurrent operations supported".into()))
      );
      "rejected"
    }
  }

  fn complete(&mut self, status: Status) -> &'static str {
    let (id, reply_to) = self.active.pop().unwrap();
    reply_to.tell(status, reply_to.no_sender());
    self.system.run_until_idle();
    let (caller, result) = self.replies.try_recv().unwrap();
    assert_eq!(caller, id);
    match result {
      | UpdateResult::Saved(customer) if customer == id => "saved",
      | UpdateResult::Failed(customer, reason) if customer == id && reason == "offline" => "failed",
      | UpdateResult::Failed(customer, reason) if customer == id && reason == "Unexpected storage reply" => {
        "unexpected"
      },
      | other => panic!("wrong reply for customer {id}: {other:?}"),
    }
  }

  fn act(&mut self, index: usize, action: &str) -> &'static str {
    match action {
      | "init" => "idle",
      | "update" => self.update(index),
      | r#"complete("unit")"# => self.complete(Status::success(())),
      | r#"complete("failure")"# => self.complete(Status::failure(io::Error::other("offline"))),
      | r#"complete("other")"# => self.complete(Status::success("not unit")),
      | "restart" => {
        assert_eq!(self.active.len(), 1);
        self.old = self.active.pop();
        self.actor.tell(Kill, self.actor.no_sender());
        self.system.run_until_idle();
        assert!(!self.system.is_actor_terminated(&self.actor));
        "restarted"
      },
      | "completeOld" => {
        let (id, reply_to) = self.old.take().unwrap();
        reply_to.tell(Status::success(()), reply_to.no_sender());
        self.system.run_until_idle();
        if let Ok(response) = self.replies.try_recv() {
          assert_eq!(response, (id, UpdateResult::Saved(id)));
          "old-reply"
        } else {
          "ignored"
        }
      },
      | other => panic!("unknown action {other}"),
    }
  }
}

impl Drop for Repository {
  fn drop(&mut self) {
    shutdown(&mut self.system);
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference<'_>> {
  let mut repository = Repository::new();
  for (index, step) in steps.iter().enumerate() {
    let event = repository.act(index, &step.action);
    assert!(repository.replies.try_recv().is_err(), "extra reply at step {index}");
    assert!(repository.storage.try_recv().is_err(), "extra storage request at step {index}");
    let observed = (event, repository.active.len());
    let model = (step.event.as_str(), step.pending);
    if model != observed {
      return Err(Difference { index, action: &step.action, model, observed });
    }
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Step>> {
  serde_json::from_str(json).unwrap()
}

#[test]
fn classic_pipe_to_replays() {
  let runs = traces(include_str!("fixtures/classic_pipe_to_example_traces.json"));
  for name in ["capacityTest", "refillTest", "repliesTest", "restartTest"] {
    replay(&runs[name]).unwrap();
  }
}

fn assert_admissions(steps: &[Step], count: usize) {
  assert_eq!(steps[0].action, "init");
  for (index, step) in steps.iter().enumerate().take(count + 1).skip(1) {
    assert_eq!((step.action.as_str(), step.event.as_str(), step.pending), ("update", "started", index));
  }
}

#[test]
fn classic_pipe_to_rejects_over_capacity() {
  let runs = traces(include_str!("fixtures/classic_pipe_to_example_over_capacity_traces.json"));
  assert_admissions(&runs["capacityTest"], 10);
  assert_eq!(
    replay(&runs["capacityTest"]),
    Err(Difference { index: 11, action: "update", model: ("started", 11), observed: ("rejected", 10) })
  );
}

#[test]
fn classic_pipe_to_rejects_early_rejection() {
  let runs = traces(include_str!("fixtures/classic_pipe_to_example_early_rejection_traces.json"));
  assert_admissions(&runs["capacityTest"], 9);
  assert_eq!(
    replay(&runs["capacityTest"]),
    Err(Difference { index: 10, action: "update", model: ("rejected", 9), observed: ("started", 10) })
  );
}

#[test]
fn classic_pipe_to_rejects_stale_completion() {
  let runs = traces(include_str!("fixtures/classic_pipe_to_example_stale_completion_traces.json"));
  assert_eq!(
    replay(&runs["restartTest"]),
    Err(Difference { index: 4, action: "completeOld", model: ("old-reply", 0), observed: ("ignored", 1) })
  );
}
