// SPDX-License-Identifier: Apache-2.0
//! Replays every state of the `specs/wasm_instance_slot.qnt` runs on the real
//! `InstanceSlot`, each generation a real `ActorSystem` on its own fake host,
//! comparing the slot's phase and counts after each step. Regenerate the
//! fixtures with `cargo run --example quint_trace`.
#[path = "support/clock.rs"]
mod clock;
mod support;

use std::{collections::HashMap, sync::Arc};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use serde_json::{json, Value};
use support::FakeHost;
use wasm_browser_prototype::{Entry, HostBoundary, HostWakeSignal, InstanceSlot, Phase, Pumped};

const FIELDS: [&str; 5] = ["phase", "active", "stale", "refused", "terminated"];

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   String,
  field:    &'static str,
  expected: Value,
  actual:   Value,
}

fn run(fixture: &str, name: &str) -> Vec<Value> {
  let traces: Value = serde_json::from_str(fixture).unwrap();
  traces[name].as_array().unwrap_or_else(|| panic!("run {name} is missing")).clone()
}

/// Pumps a stopping generation until it terminates, firing its host's timers
/// whenever it waits. Returns whether it terminated.
fn drain(slot: &mut InstanceSlot<()>, id: u32, host: &FakeHost) -> bool {
  for _ in 0..10_000 {
    if !clock::take_pump_request(host) {
      for token in clock::advance_to_next_deadline(host) {
        assert!(host.fire(token));
        assert_ne!(slot.on_timer(id, token), Entry::Stale, "generation {id} lost its slot while draining");
      }
      continue;
    }
    match slot.pump(id) {
      | Entry::Accepted(Pumped::Pending) => {},
      | Entry::Accepted(Pumped::Terminated(())) => {
        assert_eq!(host.armed(), Vec::<u32>::new(), "generation {id} left a host timer armed");
        return true;
      },
      | Entry::Stale => return false,
    }
  }
  false
}

/// Takes each action of `states` on a real slot and returns the first field
/// whose observed value differs from the model's state after that action.
fn replay(states: &[Value]) -> Result<(), Divergence> {
  let mut slot = InstanceSlot::new();
  let mut hosts: HashMap<u32, Arc<FakeHost>> = HashMap::new();
  let (mut refused, mut terminated) = (0, 0);
  for (step, model) in states.iter().enumerate() {
    let action = model["action"].as_str().unwrap();
    let id = u32::try_from(model["generation"].as_i64().unwrap()).unwrap();
    match action {
      | "init" => {},
      | "create" => {
        let host = Arc::new(FakeHost::default());
        let signal = Arc::new(HostWakeSignal::new(host.clone()));
        let system = ActorSystem::new("slot-replay", Arc::new(HostBoundary::new(host.clone(), Arc::clone(&signal))));
        match slot.create(id, system, signal, host.clone(), ()) {
          | Ok(()) => {
            hosts.insert(id, host);
          },
          | Err(_) => refused += 1,
        }
      },
      | "requestStop" => {
        slot.request_stop(id);
      },
      | "pump" if slot.phase() == Phase::Stopping(id) => terminated += usize::from(drain(&mut slot, id, &hosts[&id])),
      | "pump" => {
        slot.pump(id);
      },
      | "timer" => {
        slot.on_timer(id, 0);
      },
      | other => panic!("step {step}: unknown action {other}"),
    }
    let (phase, active) = match slot.phase() {
      | Phase::Empty => ("empty", 0),
      | Phase::Running(id) => ("running", id),
      | Phase::Stopping(id) => ("stopping", id),
    };
    let observed = json!({
      "phase": phase,
      "active": active,
      "stale": slot.stale_rejections(),
      "refused": refused,
      "terminated": terminated,
    });
    for field in FIELDS {
      if observed[field] != model[field] {
        return Err(Divergence {
          step,
          action: action.to_owned(),
          field,
          expected: model[field].clone(),
          actual: observed[field].clone(),
        });
      }
    }
  }
  Ok(())
}

#[test]
fn replays_every_instance_slot_run() {
  let runs: Value = serde_json::from_str(include_str!("instance_slot_traces.json")).unwrap();
  assert_eq!(runs.as_object().unwrap().len(), 3);
  for (name, states) in runs.as_object().unwrap() {
    assert_eq!(replay(states.as_array().unwrap()), Ok(()), "run {name}");
  }
}

#[test]
fn rejects_a_model_that_lets_a_stale_timer_callback_through() {
  let states = run(include_str!("instance_slot_accepts_stale_callback_traces.json"), "stopAndRecreateTest");
  assert_eq!(
    replay(&states),
    Err(Divergence {
      step:     6,
      action:   "timer".to_owned(),
      field:    "stale",
      expected: json!(0),
      actual:   json!(1),
    })
  );
}

#[test]
fn rejects_a_model_that_reuses_a_generation() {
  let states = run(include_str!("instance_slot_reuses_generation_traces.json"), "refusesBusyAndOldCreatesTest");
  assert_eq!(
    replay(&states),
    Err(Divergence {
      step:     5,
      action:   "create".to_owned(),
      field:    "phase",
      expected: json!("running"),
      actual:   json!("empty"),
    })
  );
}
