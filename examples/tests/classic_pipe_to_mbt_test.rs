// SPDX-License-Identifier: Apache-2.0

//! Drive the repository with held storage asks, completing the newest request first.

use std::{
  collections::BTreeMap,
  io,
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, Props, Status},
  timing::timeout::Timeout,
};
use fraktor_examples::classic_pipe_to::{CustomerRepository, Update, UpdateResult};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

#[derive(Deserialize)]
struct Step {
  action: String,
  event: String,
}

fn replay(steps: &[Step]) -> Vec<String> {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let mut system = ActorSystem::new("pipe-test", Arc::new(ChannelBoundary::new()));
  let (requests, storage) = mpsc::channel();
  let store = system.function_ref("store", move |sender, message| {
    requests.send((*message.downcast_ref::<Update>().unwrap(), sender.unwrap().clone())).unwrap();
  });
  let repository = system
    .actor_of_named(Props::new(move || CustomerRepository::new(store.clone(), Timeout::new(timeout))), "repository")
    .unwrap();
  let (responses, replies) = mpsc::channel();
  let mut pending = Vec::new();
  let mut events = Vec::new();
  for (id, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "init" => events.push("idle".to_owned()),
      | "update" => {
        let send = responses.clone();
        let requester = system.function_ref(&format!("caller-{id}"), move |_, message| {
          send.send((id, message.downcast_ref::<UpdateResult>().unwrap().clone())).unwrap();
        });
        repository.tell(Update(id), requester);
        system.run_until_idle();
        if let Ok((update, reply_to)) = storage.try_recv() {
          assert_eq!(update, Update(id));
          pending.push((id, reply_to));
          events.push("started".to_owned());
        } else {
          assert_eq!(
            replies.recv_timeout(timeout).unwrap(),
            (id, UpdateResult::Failed(id, "Max 10 concurrent operations supported".into()))
          );
          events.push("rejected".to_owned());
        }
      },
      | action @ ("complete(true)" | "complete(false)") => {
        let (customer, reply_to) = pending.pop().unwrap();
        let (status, expected, event) = if action == "complete(true)" {
          (Status::success(()), UpdateResult::Saved(customer), "saved")
        } else {
          (Status::failure(io::Error::other("offline")), UpdateResult::Failed(customer, "offline".into()), "failed")
        };
        reply_to.tell(status, reply_to.no_sender());
        system.run_until_idle();
        assert_eq!(replies.recv_timeout(timeout).unwrap(), (customer, expected));
        events.push(event.to_owned());
      },
      | other => panic!("unknown action {other}"),
    }
    assert!(replies.try_recv().is_err());
    assert!(storage.try_recv().is_err());
  }
  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(timeout).unwrap();
  events
}

#[test]
fn classic_pipe_to_replays() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_pipe_to_example_traces.json")).unwrap();
  assert_eq!(traces.len(), 2);
  for steps in traces.values() {
    assert_eq!(replay(steps), steps.iter().map(|step| step.event.as_str()).collect::<Vec<_>>());
  }
}

#[test]
fn classic_pipe_to_rejects_over_capacity() {
  let traces: BTreeMap<String, Vec<Step>> =
    serde_json::from_str(include_str!("fixtures/classic_pipe_to_example_over_capacity_traces.json")).unwrap();
  let steps = &traces["capacityTest"];
  assert_eq!(steps[11].event, "started");
  assert_eq!(replay(steps)[11], "rejected");
}
