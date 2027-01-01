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

//! The events of a journal operation, whose drops may panic (#3947).
//!
//! The test kit reads the events back from their bytes for the policy, so it holds the last
//! references to them (`EventStorage.scala:185-226`). A second panic while the first one unwinds
//! aborts the process. So each case runs in a child process of this binary.

use std::{
  env, mem,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, Serializer, SerializerId,
  },
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_persistence_testkit::{
  dilated,
  kit::{
    JournalOperation, PersistenceTestKit, PersistenceTestKitPlugin, ProcessingPolicy, ProcessingResult, TestKitError,
  },
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

const IN_CHILD: &str = "FRAKTOR_LEFTOVER_DROP_CHILD";

static DROPPED: AtomicUsize = AtomicUsize::new(0);

/// A stored event of the user, which is only dropped after it has been read back.
struct Held {
  is_read_back: bool,
}

impl Drop for Held {
  fn drop(&mut self) {
    if self.is_read_back {
      DROPPED.fetch_add(1, Ordering::Relaxed);
      panic!("the drop of an event panics (expected)");
    }
  }
}

struct HeldSerializer;

impl Serializer for HeldSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(3_947)
  }

  fn class_name(&self) -> &str {
    "example.HeldSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(Held { is_read_back: true }))
  }
}

/// Reads its events back, or writes them once it has recovered.
struct Holder {
  writes: bool,
}

impl PersistentActorBehavior for Holder {
  fn persistence_id(&self) -> &str {
    "holder"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, context: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    assert!(self.writes, "the replay fails before any command");
    context.persist_all(events(), |_, _, _| Ok(()))
  }
}

fn events() -> Vec<Message> {
  [(); 2].map(|()| Message::new(Held { is_read_back: false })).into()
}

/// Refuses every operation with events, so that the operation alone has them.
struct NoEvents;

impl ProcessingPolicy<JournalOperation> for NoEvents {
  fn try_process(&self, _: &str, operation: &JournalOperation) -> ProcessingResult {
    match operation {
      | JournalOperation::WriteEvents(events) | JournalOperation::ReadEvents(events) if !events.is_empty() => {
        assert_eq!(events.len(), 2);
        ProcessingResult::StorageFailure(TestKitError::custom("no events"))
      },
      | _ => ProcessingResult::Success,
    }
  }
}

/// The refusal stops the persistent actor, which it does not when the panic of an event hides it.
fn refuse(writes: bool) {
  let serialization = SerializationSetup::new(|cx| {
    let held = cx.types().register::<Held>("example.Held");
    vec![SerializerDetails::new("held", Arc::new(HeldSerializer), vec![held])]
  });
  let setup =
    ActorSystemSetup::empty().with_setup(serialization).with_setup(PersistenceTestKitPlugin::persistence_setup());
  let mut spec = FraktorSpec::with_setup("LeftoverDropSpec", setup);
  let mut kit = PersistenceTestKit::new(spec.system()).expect("the test kit");
  if !writes {
    kit.persist_for_recovery("holder", events());
  }
  kit.with_policy(Arc::new(NoEvents));
  let mut probe = TestProbe::new(spec.system_mut());
  let holder = spec.system_mut().actor_of(EventsourcedActor::props(move || Holder { writes }));
  probe.watch(&holder);
  if writes {
    holder.tell((), holder.no_sender());
  }
  probe.expect_terminated(&holder, dilated(Duration::from_secs(3)));
  assert_eq!(DROPPED.load(Ordering::Relaxed), 2, "each event goes once");
}

fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "the child ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

#[test]
fn a_write_operation_drops_its_events_one_by_one() {
  in_a_child_process("a_write_operation_drops_its_events_one_by_one", || refuse(true));
}

#[test]
fn a_read_operation_drops_its_events_one_by_one() {
  in_a_child_process("a_read_operation_drops_its_events_one_by_one", || refuse(false));
}

/// How the owner of an operation lets its events go.
#[derive(Clone, Copy)]
enum Ending {
  Cleared,
  Assigned,
  Taken,
  Dropped,
}

fn let_go(mut operation: JournalOperation, ending: Ending) {
  let (JournalOperation::WriteEvents(events) | JournalOperation::ReadEvents(events)) = &mut operation else {
    panic!("the operation has no events");
  };
  events.extend([(); 2].map(|()| Message::new(Held { is_read_back: true })));
  assert_eq!(DROPPED.load(Ordering::Relaxed), 0, "the events wait");
  match ending {
    | Ending::Cleared => events.clear(),
    | Ending::Assigned => *events = Default::default(),
    | Ending::Taken => drop(mem::take(events)),
    | Ending::Dropped => drop(operation),
  }
  assert_eq!(DROPPED.load(Ordering::Relaxed), 2, "each event goes once");
}

macro_rules! operation_tests {
  ($($name:ident: $operation:ident, $ending:ident;)*) => {
    $(
      #[test]
      fn $name() {
        in_a_child_process(stringify!($name), || {
          let_go(JournalOperation::$operation(Default::default()), Ending::$ending);
        });
      }
    )*
  };
}

operation_tests! {
  cleared_events_of_a_write_operation: WriteEvents, Cleared;
  assigned_events_of_a_write_operation: WriteEvents, Assigned;
  taken_events_of_a_write_operation: WriteEvents, Taken;
  events_of_a_dropped_write_operation: WriteEvents, Dropped;
  cleared_events_of_a_read_operation: ReadEvents, Cleared;
  assigned_events_of_a_read_operation: ReadEvents, Assigned;
  taken_events_of_a_read_operation: ReadEvents, Taken;
  events_of_a_dropped_read_operation: ReadEvents, Dropped;
}
