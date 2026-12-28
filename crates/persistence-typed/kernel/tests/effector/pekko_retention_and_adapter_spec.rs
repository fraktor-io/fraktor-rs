// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported Apache Pekko v2.0.0 `persistence-typed-tests` specifications covering
//! `EventSourcedBehaviorRetentionSpec`, `EventSourcedEventAdapterSpec`, and
//! `EventSourcedSequenceNumberSpec`.

use std::{
  marker::PhantomData,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_kernel::{journal::JournalSettings, snapshot::SnapshotStoreSettings};
use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_typed_kernel::{
  signal::{DeletionTarget, EffectorSignal, EventSourcedSignal},
  EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig,
};

use crate::{
  aggregate_fixture::{run_until_idle, Event, State},
  four_phase_pekko_spec::{base_config, build_kit, simple_behavior, Cmd, MemJournal, MemSnapshotStore},
};

#[derive(Clone, Debug)]
enum BatchCmd {
  AddBatch(Vec<u64>),
  Read(Arc<Mutex<Vec<u64>>>),
}

fn batch_behavior(config: EventSourcedEffectorConfig<State, Event>) -> Behavior<BatchCmd> {
  EventSourcedEffector::behavior(config, |_, _, effector| {
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<BatchCmd>, cmd: BatchCmd| match cmd {
      | BatchCmd::AddBatch(values) => {
        let events = values.into_iter().map(|v| Event(v, PhantomData)).collect();
        effector.persist_events(ctx, events, |_, _| Ok(Behaviors::same()))
      },
      | BatchCmd::Read(out) => {
        *out.lock().expect("out") = effector.with_state(|s| s.0.clone())?;
        Ok(Behaviors::same())
      },
    }))
  })
}

/// `EventSourcedBehaviorRetentionSpec.scala:182-210,241-269`:
/// `persist_events` snapshots at the end of the batch when either `RetentionCriteria` or
/// `snapshot_when` matches any event inside the batch.
#[test]
fn should_snapshot_every_n_events_and_check_all_events_in_persist_events_batch() {
  // Case 1: RetentionCriteria snapshotEvery(2, 2) with a 3-event batch -> snapshot at seqNr 3.
  {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("BatchRetention", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
    let saved = Arc::new(Mutex::new(Vec::new()));
    let saved_ref = Arc::clone(&saved);
    let cfg = base_config("batch-ret")
      .with_retention(RetentionCriteria::snapshot_every(2, 2, false).expect("valid"))
      .with_signal_handler(move |_, sig| {
        if let EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(meta)) = sig {
          saved_ref.lock().expect("saved").push(meta.sequence_nr);
        }
        Ok(true)
      });
    let actor = kit.spawn(batch_behavior(cfg));
    run_until_idle(&kit);

    actor.tell(BatchCmd::AddBatch(vec![1, 2, 3]));
    run_until_idle(&kit);
    assert_eq!(*saved.lock().expect("saved"), [3]);

    let out = Arc::new(Mutex::new(Vec::new()));
    let recovered = kit.spawn(batch_behavior(base_config("batch-ret")));
    recovered.tell(BatchCmd::Read(Arc::clone(&out)));
    run_until_idle(&kit);
    assert_eq!(*out.lock().expect("out"), [1, 2, 3]);
  }

  // Case 2: snapshot_when matches middle event (state len == 2 before 3rd event) -> snapshot at seqNr
  // 3.
  {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("BatchPredicate", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);
    let saved = Arc::new(Mutex::new(Vec::new()));
    let saved_ref = Arc::clone(&saved);
    let cfg = base_config("batch-pred").with_snapshot_when(|state, _, _| state.0.len() == 2).with_signal_handler(
      move |_, sig| {
        if let EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(meta)) = sig {
          saved_ref.lock().expect("saved").push(meta.sequence_nr);
        }
        Ok(true)
      },
    );
    let actor = kit.spawn(batch_behavior(cfg));
    run_until_idle(&kit);

    actor.tell(BatchCmd::AddBatch(vec![10, 20, 30]));
    run_until_idle(&kit);
    assert_eq!(*saved.lock().expect("saved"), [3]);
  }
}

/// `EventSourcedBehaviorRetentionSpec.scala:363-402`:
/// combining `snapshot_when` and `RetentionCriteria` saves snapshots for both, while only
/// retention-triggered snapshots trigger older snapshot deletion.
#[test]
fn should_combine_snapshot_when_and_retention_criteria_without_deleting_on_predicate() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit =
    build_kit("ComboNoDelEv", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);

  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let cfg = base_config("combo-no-del")
    .with_snapshot_when(|_, _, seq_nr| seq_nr == 3 || seq_nr == 13)
    .with_retention(RetentionCriteria::snapshot_every(5, 1, false).expect("valid"))
    .with_signal_handler(move |_, sig| {
      if let EffectorSignal::Persistence(es) = sig {
        match es {
          | EventSourcedSignal::SnapshotCompleted(meta) => {
            sigs.lock().expect("sigs").push(format!("snap:{}", meta.sequence_nr));
          },
          | EventSourcedSignal::DeleteSnapshotsCompleted(DeletionTarget::Criteria(c)) => {
            sigs.lock().expect("sigs").push(format!("del-snap:{}", c.max_sequence_nr()));
          },
          | EventSourcedSignal::DeleteEventsCompleted { to_sequence_nr } => {
            sigs.lock().expect("sigs").push(format!("del-ev:{to_sequence_nr}"));
          },
          | _ => {},
        }
      }
      Ok(true)
    });

  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);

  for v in 1..=16 {
    actor.tell(Cmd::Add(v));
    run_until_idle(&kit);
  }

  assert_eq!(
    *signals.lock().expect("sigs"),
    ["snap:3", "snap:5", "snap:10", "del-snap:5", "snap:13", "snap:15", "del-snap:10",]
  );
}

/// `EventSourcedBehaviorRetentionSpec.scala:404-477`:
/// combining `snapshot_when` and `RetentionCriteria` with `delete_events_on_snapshot = true` runs
/// off-by-one snapshot deletion after event deletion on retention boundaries and never deletes on
/// `snapshot_when` snapshots.
#[test]
fn should_combine_snapshot_when_and_retention_criteria_with_delete_events_on_snapshot() {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("ComboDelEv", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);

  let signals = Arc::new(Mutex::new(Vec::new()));
  let sigs = Arc::clone(&signals);
  let cfg = base_config("combo-del-ev")
    .with_snapshot_when(|_, _, seq_nr| seq_nr == 3 || seq_nr == 13)
    .with_retention(RetentionCriteria::snapshot_every(2, 3, true).expect("valid"))
    .with_signal_handler(move |_, sig| {
      if let EffectorSignal::Persistence(es) = sig {
        match es {
          | EventSourcedSignal::SnapshotCompleted(meta) => {
            sigs.lock().expect("sigs").push(format!("snap:{}", meta.sequence_nr));
          },
          | EventSourcedSignal::DeleteEventsCompleted { to_sequence_nr } => {
            sigs.lock().expect("sigs").push(format!("del-ev:{to_sequence_nr}"));
          },
          | EventSourcedSignal::DeleteSnapshotsCompleted(DeletionTarget::Criteria(c)) => {
            sigs.lock().expect("sigs").push(format!("del-snap:{}", c.max_sequence_nr()));
          },
          | _ => {},
        }
      }
      Ok(true)
    });

  let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
  run_until_idle(&kit);

  for v in 1..=14 {
    actor.tell(Cmd::Add(v));
    run_until_idle(&kit);
  }

  assert_eq!(
    *signals.lock().expect("sigs"),
    [
      "snap:2",
      "snap:3",
      "snap:4",
      "snap:6",
      "snap:8",
      "del-ev:2",
      "del-snap:1",
      "snap:10",
      "del-ev:4",
      "del-snap:3",
      "snap:12",
      "del-ev:6",
      "del-snap:5",
      "snap:13",
      "snap:14",
      "del-ev:8",
      "del-snap:7",
    ]
  );
}

/// `EventSourcedBehaviorRetentionSpec.scala:479-582`:
/// `snapshot_every(1, 3, false)` and `snapshot_every(1, 3, true)` handle single-event periods
/// (including `delete_events_to = 1` where `snapshots_to_delete_after_events` skips deletion so
/// retention finishes cleanly before event 5).
#[test]
fn should_snapshot_every_event_with_and_without_delete_events_on_snapshot() {
  for delete_events in [false, true] {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let kit =
      build_kit("SnapEvery1", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);

    let signals = Arc::new(Mutex::new(Vec::new()));
    let sigs = Arc::clone(&signals);
    let cfg = base_config("snap-every-1")
      .with_retention(RetentionCriteria::snapshot_every(1, 3, delete_events).expect("valid"))
      .with_signal_handler(move |_, sig| {
        if let EffectorSignal::Persistence(es) = sig {
          match es {
            | EventSourcedSignal::SnapshotCompleted(meta) => {
              sigs.lock().expect("sigs").push(format!("snap:{}", meta.sequence_nr));
            },
            | EventSourcedSignal::DeleteEventsCompleted { to_sequence_nr } => {
              sigs.lock().expect("sigs").push(format!("del-ev:{to_sequence_nr}"));
            },
            | EventSourcedSignal::DeleteSnapshotsCompleted(DeletionTarget::Criteria(c)) => {
              sigs.lock().expect("sigs").push(format!("del-snap:{}", c.max_sequence_nr()));
            },
            | _ => {},
          }
        }
        Ok(true)
      });

    let actor = kit.spawn(simple_behavior(cfg, Arc::new(Mutex::new(Vec::new()))));
    run_until_idle(&kit);

    for v in 1..=6 {
      actor.tell(Cmd::Add(v));
      run_until_idle(&kit);
    }

    if delete_events {
      assert_eq!(
        *signals.lock().expect("sigs"),
        [
          "snap:1",
          "snap:2",
          "snap:3",
          "snap:4",
          "del-ev:1",
          "snap:5",
          "del-ev:2",
          "del-snap:1",
          "snap:6",
          "del-ev:3",
          "del-snap:2",
        ]
      );
    } else {
      assert_eq!(
        *signals.lock().expect("sigs"),
        ["snap:1", "snap:2", "snap:3", "snap:4", "del-snap:1", "snap:5", "del-snap:2", "snap:6", "del-snap:3",]
      );
    }
  }
}

/// `EventSourcedEventAdapterSpec.scala:117-245`:
/// event adapters can filter unused events, split one stored event into multiple domain events,
/// round-trip manifests, and combine with `persist_events` and taggers.
#[test]
fn should_filter_split_manifest_and_tag_adapted_events_across_single_and_batch_writes() {
  struct RichAdapter;

  impl EventAdapter<String> for RichAdapter {
    fn adapt_to_journal(&self, event: &String) -> Message {
      Message::new(format!("wrapped:{event}"))
    }

    fn manifest(&self, event: &String) -> String {
      format!("len:{}", event.len())
    }

    fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<String>, ActorError> {
      let raw = payload.downcast_ref::<String>().ok_or_else(|| ActorError::message("expected String"))?;
      let body = raw.strip_prefix("wrapped:").ok_or_else(|| ActorError::message("missing prefix"))?;
      if body == "drop" {
        return Ok(Vec::new());
      }
      if body == "split" {
        return Ok(vec![format!("s1[{manifest}]"), format!("s2[{manifest}]")]);
      }
      Ok(vec![format!("{body}[{manifest}]")])
    }
  }

  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit =
    build_kit("EventAdapter", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);

  let make_cfg = || {
    EventSourcedEffectorConfig::new(
      "adapted-entity",
      Vec::<String>::new,
      |mut state: Vec<String>, event: &String| {
        state.push(event.clone());
        state
      },
      RichAdapter,
    )
    .with_tagger(|ev| vec![format!("tag:{ev}")])
  };

  let make_behavior = |cfg: EventSourcedEffectorConfig<Vec<String>, String>, out: Arc<Mutex<Vec<String>>>| {
    EventSourcedEffector::behavior(cfg, move |_, state: &Vec<String>, effector| {
      *out.lock().expect("out") = state.clone();
      let out = Arc::clone(&out);
      Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Vec<String>>, batch: Vec<String>| {
        let out = Arc::clone(&out);
        let eff = effector.clone();
        effector.persist_events(ctx, batch, move |_, _| {
          *out.lock().expect("out") = eff.with_state(Clone::clone)?;
          Ok(Behaviors::same())
        })
      }))
    })
  };

  let live_out = Arc::new(Mutex::new(Vec::new()));
  let first = kit.spawn(make_behavior(make_cfg(), Arc::clone(&live_out)));
  run_until_idle(&kit);
  first.tell(vec!["a".to_string()]);
  first.tell(vec!["drop".to_string(), "split".to_string()]);
  run_until_idle(&kit);

  assert_eq!(*live_out.lock().expect("live"), ["a", "drop", "split"]);
  let rows = journal.rows.lock().expect("rows").clone();
  assert_eq!(rows.len(), 3);
  assert_eq!(rows[0].adapter_manifest.as_ref(), "len:1");
  assert_eq!(rows[0].tags, ["tag:a"]);
  assert_eq!(rows[2].adapter_manifest.as_ref(), "len:5");
  assert_eq!(rows[2].tags, ["tag:split"]);

  // Replay through the same adapter: "drop" is filtered out, "split" expands into two events,
  // and manifests are preserved.
  let replayed_out = Arc::new(Mutex::new(Vec::new()));
  let _second = kit.spawn(make_behavior(make_cfg(), Arc::clone(&replayed_out)));
  run_until_idle(&kit);
  assert_eq!(*replayed_out.lock().expect("replayed"), ["a[len:1]", "s1[len:5]", "s2[len:5]"]);
}

/// `EventSourcedSequenceNumberSpec.scala:90-175`:
/// `last_sequence_nr` is accessible across `on_recovered`, command handling, `on_persisted`,
/// multi-event batches, user stashing/unstashing, snapshotting, and replay.
#[test]
fn should_expose_last_sequence_nr_across_handlers_replay_unstashing_and_snapshotting() {
  #[derive(Clone, Debug)]
  enum SeqCmd {
    One,
    Three,
    BeginStash,
    Unstash,
    Snap,
  }

  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("SeqNrSpec", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 10, false);

  let make_behavior = |pid: &str, trace: Arc<Mutex<Vec<String>>>| {
    let cfg = base_config(pid).with_snapshot_when(|_, event, _| event.0 == 99);
    EventSourcedEffector::behavior(cfg, move |_, _, effector| {
      trace.lock().expect("trace").push(format!("recovered:{}", effector.last_sequence_nr()));
      let trace = Arc::clone(&trace);
      let eff = effector;
      Ok(Behaviors::with_stash(16, move |stash| {
        let stashing = Arc::new(Mutex::new(false));
        let trace = Arc::clone(&trace);
        let eff = eff.clone();
        Behaviors::try_receive(move |ctx: &mut dyn ActorContext<SeqCmd>, cmd: SeqCmd| {
          if *stashing.lock().expect("stashing") {
            return match cmd {
              | SeqCmd::Unstash => {
                trace.lock().expect("trace").push(format!("unstash:{}", eff.last_sequence_nr()));
                *stashing.lock().expect("stashing") = false;
                let trace = Arc::clone(&trace);
                let eff_cb = eff.clone();
                let stash = stash.clone();
                eff.persist_event(ctx, Event(50, PhantomData), move |ctx, _| {
                  trace.lock().expect("trace").push(format!("unstash-persisted:{}", eff_cb.last_sequence_nr()));
                  Ok(stash.unstash_all(ctx, Behaviors::same()))
                })
              },
              | other => {
                stash.stash(other);
                Ok(Behaviors::same())
              },
            };
          }
          match cmd {
            | SeqCmd::One => {
              trace.lock().expect("trace").push(format!("cmd1:{}", eff.last_sequence_nr()));
              let trace = Arc::clone(&trace);
              let eff_cb = eff.clone();
              eff.persist_event(ctx, Event(1, PhantomData), move |_, _| {
                trace.lock().expect("trace").push(format!("then1:{}", eff_cb.last_sequence_nr()));
                Ok(Behaviors::same())
              })
            },
            | SeqCmd::Three => {
              trace.lock().expect("trace").push(format!("cmd3:{}", eff.last_sequence_nr()));
              let trace = Arc::clone(&trace);
              let eff_cb = eff.clone();
              eff.persist_events(
                ctx,
                vec![Event(2, PhantomData), Event(3, PhantomData), Event(4, PhantomData)],
                move |_, _| {
                  trace.lock().expect("trace").push(format!("then3:{}", eff_cb.last_sequence_nr()));
                  Ok(Behaviors::same())
                },
              )
            },
            | SeqCmd::BeginStash => {
              trace.lock().expect("trace").push(format!("stash:{}", eff.last_sequence_nr()));
              *stashing.lock().expect("stashing") = true;
              eff.persist_event(ctx, Event(40, PhantomData), |_, _| Ok(Behaviors::same()))
            },
            | SeqCmd::Snap => {
              trace.lock().expect("trace").push(format!("snap:{}", eff.last_sequence_nr()));
              let trace = Arc::clone(&trace);
              let eff_cb = eff.clone();
              eff.persist_event(ctx, Event(99, PhantomData), move |_, _| {
                trace.lock().expect("trace").push(format!("then-snap:{}", eff_cb.last_sequence_nr()));
                Ok(Behaviors::same())
              })
            },
            | SeqCmd::Unstash => Ok(Behaviors::same()),
          }
        })
      }))
    })
  };

  let trace1 = Arc::new(Mutex::new(Vec::new()));
  let a1 = kit.spawn(make_behavior("seq-1", Arc::clone(&trace1)));
  a1.tell(SeqCmd::One);
  a1.tell(SeqCmd::Three);
  a1.tell(SeqCmd::BeginStash);
  a1.tell(SeqCmd::One);
  a1.tell(SeqCmd::Unstash);
  a1.tell(SeqCmd::Snap);
  a1.tell(SeqCmd::One);
  run_until_idle(&kit);

  assert_eq!(
    *trace1.lock().expect("t1"),
    [
      "recovered:0",
      "cmd1:0",
      "then1:1",
      "cmd3:1",
      "then3:4",
      "stash:4",
      "unstash:5",
      "unstash-persisted:6",
      "cmd1:6",
      "then1:7",
      "snap:7",
      "then-snap:8",
      "cmd1:8",
      "then1:9",
    ]
  );

  // Recover again -> snapshot at 8 + event 9 -> recovered at sequence number 9.
  let trace2 = Arc::new(Mutex::new(Vec::new()));
  let a2 = kit.spawn(make_behavior("seq-1", Arc::clone(&trace2)));
  a2.tell(SeqCmd::One);
  run_until_idle(&kit);
  assert_eq!(*trace2.lock().expect("t2"), ["recovered:9", "cmd1:9", "then1:10"]);
}
