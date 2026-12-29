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

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Config, Driver, Result, State, Step};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::fsm::logging::FsmLogEntry;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_rejects_run_mutants;
use crate::kernel::tests::named_mbt_config;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::RunMutant;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/fsm_logging_contract.qnt";
const SEED: &str = "0x2474";

type Entries = Vec<(i32, i32, String)>;
type DebugRecords = Arc<Mutex<Vec<(String, String)>>>;

fn word(event: &Message) -> Option<&'static str> {
  event.downcast_ref::<&'static str>().copied()
}

/// How the machine is made a `LoggingFSM`, if at all.
#[derive(Clone, Copy)]
enum Logging {
  Plain,
  /// `enable_logging_fsm` alone: the default log depth 0, without a reader.
  EnableOnly,
  Depth(usize),
}

fn machine(context: &mut ActorContext<'_>, logging: Logging) -> Fsm<i32, i32> {
  let mut fsm = Fsm::new(context);
  let reader = match logging {
    | Logging::Plain => None,
    | Logging::EnableOnly => {
      fsm.enable_logging_fsm();
      None
    },
    | Logging::Depth(depth) => Some(fsm.with_log_depth(depth)),
  };
  fsm.with_state_display();
  fsm.with_data_display();
  fsm.start_with(1, 0);
  fsm.when(1, move |_: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, count: &i32| {
    let Some(received) = word(event) else {
      return Ok(None);
    };
    match received {
      | "go" => {
        view.start_single_timer("t", Message::with_display(FsmStopReason::Shutdown), Duration::from_millis(1500))?;
        Ok(Some(FsmState::goto(2)))
      },
      | "count" => Ok(Some(FsmState::stay().using(*count + 1))),
      | "log" => Ok(reader.as_ref().map(|reader| FsmState::stay().replying(reader.get_log()))),
      | _ => Ok(None),
    }
  });
  fsm.when(2, |_: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, _: &i32| {
    if word(event) != Some("stop") {
      return Ok(None);
    }
    view.cancel_timer("t");
    Ok(Some(FsmState::stop()))
  });
  fsm
}

struct World {
  system: ActorSystem,
  actor: ActorRef,
  sender: ActorRef,
  debug: DebugRecords,
  entries: Arc<Mutex<Entries>>,
}

impl World {
  fn new(logging: Logging, enabled: bool, level: LogLevel) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_fsm(enabled));
    let mut system = ActorSystem::with_setup("FsmLoggingMbt", Arc::new(ChannelBoundary::new()), setup);
    let stream = system.event_stream();
    stream.set_log_level(level);
    let debug = DebugRecords::default();
    let recorded = debug.clone();
    let recorder = system.function_ref("debug", move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        recorded.lock().push((
          event.log_source().to_string(),
          event.message().expect("a debug event carries a message").to_string(),
        ));
      }
    });
    assert!(stream.subscribe(Some(recorder), EventClass::of::<Debug>()));
    let entries = Arc::new(Mutex::new(Vec::new()));
    let recorded = entries.clone();
    let sender = system.function_ref("sender", move |_: Option<&ActorRef>, message: Message| {
      if let Some(rows) = message.downcast_ref::<Vec<FsmLogEntry<i32, i32>>>() {
        *recorded.lock() = rows
          .iter()
          .map(|row| (*row.state_name(), *row.state_data(), word(row.event()).expect("a text event").to_string()))
          .collect();
      }
    });
    let actor = system.actor_of(Props::with_context(move |context| machine(context, logging)));
    system.run_until_idle();
    Self { system, actor, sender, debug, entries }
  }

  fn send(&mut self, event: &'static str) {
    self.debug.lock().clear();
    self.entries.lock().clear();
    self.actor.send_message(Message::with_display(event), self.sender.clone());
    self.system.run_until_idle();
  }
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoggingState {
  debug_lines: Vec<String>,
  entries: Entries,
}

#[derive(Default)]
struct LoggingDriver {
  world: Option<World>,
}

impl ReplayDriver for LoggingDriver {
  type State = LoggingState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let settings = match action {
      | "Init" => {
        self.world = None;
        return Ok(());
      },
      | "DebugOn" => (Logging::Depth(0), true, LogLevel::Debug),
      | "EnableOnly" => (Logging::EnableOnly, true, LogLevel::Debug),
      | "DebugOff" => (Logging::Depth(0), false, LogLevel::Debug),
      | "PlainFsm" => (Logging::Plain, true, LogLevel::Debug),
      | "InfoLevel" => (Logging::Depth(0), true, LogLevel::Info),
      | "DepthThree" => (Logging::Depth(3), false, LogLevel::Info),
      | "DepthZero" => (Logging::Depth(0), false, LogLevel::Info),
      | "Go" | "Stop" | "Count" | "ReadLog" => {
        let world = self.world.as_mut().ok_or_else(|| io::Error::other("configure the logging FSM first"))?;
        world.send(match action {
          | "Go" => "go",
          | "Stop" => "stop",
          | "Count" => "count",
          | _ => "log",
        });
        return Ok(());
      },
      | _ => return Err(io::Error::other(format!("unknown logging action {action}")).into()),
    };
    self.world = Some(World::new(settings.0, settings.1, settings.2));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LoggingDriver {
  type State = LoggingState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<LoggingDriver> for LoggingState {
  fn from_driver(driver: &LoggingDriver) -> Result<Self> {
    let Some(world) = &driver.world else {
      return Ok(Self::default());
    };
    let path = world.actor.path().to_string();
    let sender = world.sender.to_string();
    let debug_lines = world
      .debug
      .lock()
      .iter()
      .filter(|(source, _)| source == &path)
      .map(|(_, line)| {
        for event in ["go", "stop"] {
          let prefix = format!("processing Event({event},0) from {sender}");
          if let Some(state) = line.strip_prefix(&prefix) {
            return format!("processing {event} from sender{state}");
          }
        }
        line.clone()
      })
      .collect();
    Ok(Self { debug_lines, entries: world.entries.lock().clone() })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_logging_matches_quint_spec() {
  for run in [
    "enabledDebugLinesTest",
    "enableOnlyDebugLinesTest",
    "disabledDebugLinesTest",
    "plainFsmDoesNotLogTest",
    "infoLevelDoesNotPublishDebugTest",
    "rollingLogHandsOutLatestEventsTest",
    "depthZeroRecordsNothingTest",
  ] {
    let config = named_mbt_config(SPEC, run, SEED);
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, LoggingDriver::default())
    } else {
      run_test(LoggingDriver::default(), config)
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_logging_rejects_each_mutant() {
  assert_rejects_run_mutants::<LoggingDriver>(
    SPEC,
    SEED,
    &[
      RunMutant {
        name: "ignore-debug-config",
        from: "action go = debugEvent(0, GoLines, debugEnabled)",
        to: "action go = debugEvent(0, GoLines, true)",
        run: "disabledDebugLinesTest",
        at: "Go",
        differs: |model, rust| model.debug_lines != rust.debug_lines,
      },
      RunMutant {
        name: "enable-only-is-a-plain-fsm",
        from: "val debugEnabled = mode == \"debug\" or mode == \"enableOnly\"",
        to: "val debugEnabled = mode == \"debug\"",
        run: "enableOnlyDebugLinesTest",
        at: "Go",
        differs: |model, rust| model.debug_lines != rust.debug_lines,
      },
      RunMutant {
        name: "return-newest-events-first",
        from: "action readLog = rollingEvent(\"log\", false)",
        to: "action readLog = rollingEvent(\"log\", true)",
        run: "rollingLogHandsOutLatestEventsTest",
        at: "ReadLog",
        differs: |model, rust| model.entries != rust.entries,
      },
    ],
    LoggingDriver::default,
  );
}
