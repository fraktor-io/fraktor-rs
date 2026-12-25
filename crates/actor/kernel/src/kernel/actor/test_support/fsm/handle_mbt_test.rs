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

//! Model-based tests that replay `specs/fsm_handle_reentry.qnt` traces
//! against [`FsmHandle`](super::super::FsmHandle) via `quint-connect`
//! (#1285).
//!
//! Every state and data value the driver makes has a hook of its own, shared
//! by its copies. Before each call the driver arms the hooks of the values
//! the call copies or compares: the values a write is given, or the ones the
//! snapshot holds. Each armed hook is the model's user code: on its value's
//! first `Clone` or `PartialEq` it reports whether the handle's lock is held
//! and, when it is free, reads the handle's state name and data. A write
//! arms both the state's hook and the data's, so the data cloner is observed
//! apart from the state's `Clone`.

use alloc::{boxed::Box, format, vec};
use core::any::Any;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{FsmDataCloner, FsmHandle};
use crate::kernel::{
  sync::Arc,
  tests::{assert_rejects_mutants, pick_value, run_mbt, TraceMutant},
};

use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/fsm_handle_reentry_impl.qnt";

/// What the user code read, recorded when the hook runs.
#[derive(Clone, Copy, Default)]
struct Nested {
  holds_lock: bool,
  name: i64,
  data: i64,
}

type Handle = FsmHandle<Value, Value>;

/// The hook every value shares: armed with the handle, it reads the handle
/// once on the first `Clone` or `PartialEq` and records what it read.
#[derive(Default)]
struct Hook {
  armed: spin::Mutex<Option<Handle>>,
  nested: spin::Mutex<Option<Nested>>,
}

impl Hook {
  fn run(&self) {
    let handle = self.armed.lock().take();
    let Some(handle) = handle else {
      return;
    };
    let holds_lock = handle.shared.try_with(|_| ()).is_none();
    let nested = if holds_lock {
      Nested { holds_lock, ..Nested::default() }
    } else {
      Nested {
        holds_lock,
        name: handle.state_name().map_or(0, |state| state.value),
        data: handle.state_data().map_or(0, |data| data.value),
      }
    };
    *self.nested.lock() = Some(nested);
  }
}

struct Value {
  value: i64,
  hook: Arc<Hook>,
}

impl Clone for Value {
  fn clone(&self) -> Self {
    self.hook.run();
    Self { value: self.value, hook: Arc::clone(&self.hook) }
  }
}

impl PartialEq for Value {
  fn eq(&self, other: &Self) -> bool {
    self.hook.run();
    other.hook.run();
    self.value == other.value
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HandleState {
  snap_name: i64,
  snap_data: i64,
  holds_lock: bool,
  nested_name: i64,
  nested_data: i64,
  last_name: i64,
  last_data: i64,
  last_found: bool,
}

#[derive(Default)]
struct HandleDriver {
  handle: Handle,
  /// The hooks of the state and the data the snapshot holds.
  published: Option<(Arc<Hook>, Arc<Hook>)>,
  nested: Nested,
  last_name: i64,
  last_data: i64,
  last_found: bool,
}

fn cloner() -> FsmDataCloner<Value> {
  Arc::new(|data: &Value| {
    let copy: Box<dyn Any + Send + Sync> = Box::new(data.clone());
    Arc::from(copy)
  })
}

impl HandleDriver {
  fn value(value: i64) -> Value {
    Value { value, hook: Arc::new(Hook::default()) }
  }

  fn published(&self, name: &str) -> Result<(Arc<Hook>, Arc<Hook>)> {
    self.published.clone().ok_or_else(|| io::Error::other(format!("`{name}` before a snapshot")).into())
  }

  /// Runs `call` with `hooks` armed and records what its user code read:
  /// every armed hook must have run, and all must have read the same.
  fn with_user_code<T>(&mut self, name: &str, hooks: &[&Arc<Hook>], call: impl FnOnce(&Self) -> T) -> Result<T> {
    for hook in hooks {
      *hook.nested.lock() = None;
      *hook.armed.lock() = Some(self.handle.clone());
    }
    let answer = call(self);
    let mut read = None;
    for hook in hooks {
      hook.armed.lock().take();
      let nested = hook.nested.lock().take();
      let nested = nested.ok_or_else(|| io::Error::other(format!("`{name}` ran not all its user code")))?;
      match read {
        | None => read = Some(nested),
        | Some(first) if (first.holds_lock, first.name, first.data) == (nested.holds_lock, nested.name, nested.data) =>
          {},
        | Some(_) => return Err(io::Error::other(format!("the user code of `{name}` read different values")).into()),
      }
    }
    self.nested = read.ok_or_else(|| io::Error::other(format!("`{name}` armed no user code")))?;
    Ok(answer)
  }

  fn write(&mut self, name: &str, step: &dyn StepView, install: bool) -> Result {
    let (state, data) = (Self::value(pick_value(step, "s")?), Self::value(pick_value(step, "d")?));
    let hooks = (Arc::clone(&state.hook), Arc::clone(&data.hook));
    self.with_user_code(name, &[&hooks.0, &hooks.1], |driver| {
      if install {
        driver.handle.install(Some((&state, &data)), cloner());
      } else {
        driver.handle.write_snapshot(&state, &data);
      }
    })?;
    if install {
      self.handle.set_state_names(vec![Self::value(1)]);
    }
    self.published = Some(hooks);
    Ok(())
  }
}

impl State<HandleDriver> for HandleState {
  fn from_driver(driver: &HandleDriver) -> Result<Self> {
    let snapshot = driver.handle.shared.try_with(|shared| match &shared.snapshot {
      | Some((state, data)) => (state.value, data.downcast_ref::<Value>().map_or(-1, |data| data.value)),
      | None => (0, 0),
    });
    let Some((snap_name, snap_data)) = snapshot else {
      return Err(io::Error::other("the handle's lock is held between steps").into());
    };
    Ok(Self {
      snap_name,
      snap_data,
      holds_lock: driver.nested.holds_lock,
      nested_name: driver.nested.name,
      nested_data: driver.nested.data,
      last_name: driver.last_name,
      last_data: driver.last_data,
      last_found: driver.last_found,
    })
  }
}

impl ReplayDriver for HandleDriver {
  type State = HandleState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        *self = Self::default();
        Ok(())
      },
      | "install" => self.write("install", step, true),
      | "write" => self.write("write", step, false),
      | "readName" => {
        let (state, _) = self.published("readName")?;
        self.last_name =
          self.with_user_code("readName", &[&state], |driver| driver.handle.state_name())?.map_or(0, |s| s.value);
        Ok(())
      },
      | "readData" => {
        let (_, data) = self.published("readData")?;
        self.last_data =
          self.with_user_code("readData", &[&data], |driver| driver.handle.state_data())?.map_or(0, |d| d.value);
        Ok(())
      },
      | "hasState" => {
        let asked = Self::value(pick_value(step, "s")?);
        let hook = Arc::clone(&asked.hook);
        self.last_found =
          self.with_user_code("hasState", &[&hook], |driver| driver.handle.has_state_function(&asked))?;
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected handle action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for HandleDriver {
  type State = HandleState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_handle_mbt() {
  run_mbt("fsm_handle_mbt", SPEC, None, "0x1285", 50, 12, HandleDriver::default());
}

type Mutant = TraceMutant<'static, HandleState>;

// Negative controls: each mutant states a broken handle, and the real handle
// rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_handle_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "fsm_handle_mbt",
    SPEC,
    None,
    ("0x1285", 50, 12),
    &[
      // The handle before #1285: the user code runs under the lock, and a
      // read of the same handle from it never returns.
      Mutant {
        name: "user-code-under-the-lock",
        from: "    holdsLock' = false,\n    nestedName' = name,",
        to: "    holdsLock' = true,\n    nestedName' = name,",
        differs: |model, rust| model.holds_lock != rust.holds_lock,
      },
      // A write publishes before its user code runs, so the user code reads
      // the values being written.
      Mutant {
        name: "publish-before-user-code",
        from: "    installed,\n    userCodeReads(snapName, snapData),\n    installed' = installed,",
        to: "    installed,\n    userCodeReads(s, d),\n    installed' = installed,",
        differs: |model, rust| (model.nested_name, model.nested_data) != (rust.nested_name, rust.nested_data),
      },
    ],
    HandleDriver::default,
  );
}
