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

// Model-based property tests for `DoubleLinkedList` (not a port of an original
// case; the ledger does not count them).
//
// The properties P1 to P5 are defined in
// docs/design/issue-176-double-linked-list.md §3. Each run drives three
// lists with a generated sequence of `ListOp` values and, after every step,
// compares the target list with a reference model: a `Vec` of (id, value) in
// list order that applies the Pekko semantics of each operation (the I8 table).
//
// Sequences are generated and checked via `fraktor-testkit-pbt` using fixed
// SplitMix64 seeds, delta-debugging + element shrinking on failure, optional
// persistence via `FRAKTOR_PBT_PERSIST_DIR`, and deterministic replay.

use std::{
  any::Any,
  cell::Cell,
  collections::HashSet,
  env,
  fmt::Display,
  fs,
  panic::{self, AssertUnwindSafe},
  path::PathBuf,
  process,
  str::FromStr,
  sync::{
    atomic::{AtomicU64, Ordering},
    Once,
  },
};

use fraktor_actor_kernel::kernel::collections::double_linked_list::{DoubleLinkedList, NodeId};
use fraktor_testkit_pbt::{
  corpus::{FailureRecord, SequenceCodec},
  rng::SplitMix64,
  runner::{PropertyConfig, SequenceRunner},
  shrink::Shrinkable,
};

type Value = (u8, u64);

const ID_PANIC: &str = "the node is in this list";
const CLOSURE_PANIC: &str = "a closure of the caller panicked";
const LISTS: usize = 3;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

thread_local! {
  // Set only while an operation that must panic runs under `catch_unwind`.
  static EXPECTING_PANIC: Cell<bool> = const { Cell::new(false) };
}

fn quiet_expected_panics() {
  static HOOK: Once = Once::new();
  HOOK.call_once(|| {
    let default = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
      if !EXPECTING_PANIC.with(Cell::get) {
        default(info);
      }
    }));
  });
}

fn panic_payload_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
    .unwrap_or_default()
}

fn expect_panic(f: impl FnOnce()) -> Option<String> {
  EXPECTING_PANIC.with(|flag| flag.set(true));
  let outcome = panic::catch_unwind(AssertUnwindSafe(f));
  EXPECTING_PANIC.with(|flag| flag.set(false));
  let payload = outcome.err()?;
  Some(panic_payload_text(payload.as_ref()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ListOp {
  Prepend { list: usize, key: u8 },
  Append { list: usize, key: u8 },
  Remove { list: usize, target: u32 },
  MoveToEnd { list: usize, front: bool, target: u32 },
  EndOrElseInsert { list: usize, front: bool, key: u8, new_key: u8 },
  NeighbourOrElseInsert { list: usize, forward: bool, target: u32, key: u8, new_key: u8 },
  FindOrElseInsert { list: usize, forward: bool, target: u32, bound: u8, key: u8, new_key: u8 },
  WriteValue { list: usize, target: u32, new_key: u8, use_index_mut: bool },
  Stranger { list: usize, stranger: u32, variant: u8 },
  PanickingClosure { list: usize, target: u32, variant: u8 },
}

fn push_shrunk<T: Shrinkable>(values: &T, out: &mut Vec<ListOp>, build: impl Fn(T) -> ListOp) {
  for candidate in values.shrink_candidates() {
    out.push(build(candidate));
  }
}

impl Shrinkable for ListOp {
  fn shrink_candidates(&self) -> Vec<Self> {
    let mut out = Vec::new();
    match *self {
      | Self::Prepend { list, key } => {
        push_shrunk(&list, &mut out, |l| Self::Prepend { list: l, key });
        push_shrunk(&key, &mut out, |k| Self::Prepend { list, key: k });
      },
      | Self::Append { list, key } => {
        push_shrunk(&list, &mut out, |l| Self::Append { list: l, key });
        push_shrunk(&key, &mut out, |k| Self::Append { list, key: k });
      },
      | Self::Remove { list, target } => {
        push_shrunk(&list, &mut out, |l| Self::Remove { list: l, target });
        push_shrunk(&target, &mut out, |t| Self::Remove { list, target: t });
      },
      | Self::MoveToEnd { list, front, target } => {
        push_shrunk(&list, &mut out, |l| Self::MoveToEnd { list: l, front, target });
        push_shrunk(&target, &mut out, |t| Self::MoveToEnd { list, front, target: t });
        push_shrunk(&front, &mut out, |f| Self::MoveToEnd { list, front: f, target });
      },
      | Self::EndOrElseInsert { list, front, key, new_key } => {
        push_shrunk(&list, &mut out, |l| Self::EndOrElseInsert { list: l, front, key, new_key });
        push_shrunk(&key, &mut out, |k| Self::EndOrElseInsert { list, front, key: k, new_key });
        push_shrunk(&new_key, &mut out, |nk| Self::EndOrElseInsert { list, front, key, new_key: nk });
        push_shrunk(&front, &mut out, |f| Self::EndOrElseInsert { list, front: f, key, new_key });
      },
      | Self::NeighbourOrElseInsert { list, forward, target, key, new_key } => {
        push_shrunk(&list, &mut out, |l| Self::NeighbourOrElseInsert { list: l, forward, target, key, new_key });
        push_shrunk(&target, &mut out, |t| Self::NeighbourOrElseInsert { list, forward, target: t, key, new_key });
        push_shrunk(&key, &mut out, |k| Self::NeighbourOrElseInsert { list, forward, target, key: k, new_key });
        push_shrunk(&new_key, &mut out, |nk| Self::NeighbourOrElseInsert { list, forward, target, key, new_key: nk });
      },
      | Self::FindOrElseInsert { list, forward, target, bound, key, new_key } => {
        push_shrunk(&list, &mut out, |l| Self::FindOrElseInsert { list: l, forward, target, bound, key, new_key });
        push_shrunk(&target, &mut out, |t| Self::FindOrElseInsert { list, forward, target: t, bound, key, new_key });
        push_shrunk(&bound, &mut out, |b| Self::FindOrElseInsert { list, forward, target, bound: b, key, new_key });
        push_shrunk(&key, &mut out, |k| Self::FindOrElseInsert { list, forward, target, bound, key: k, new_key });
        push_shrunk(&new_key, &mut out, |nk| Self::FindOrElseInsert { list, forward, target, bound, key, new_key: nk });
      },
      | Self::WriteValue { list, target, new_key, use_index_mut } => {
        push_shrunk(&list, &mut out, |l| Self::WriteValue { list: l, target, new_key, use_index_mut });
        push_shrunk(&target, &mut out, |t| Self::WriteValue { list, target: t, new_key, use_index_mut });
        push_shrunk(&new_key, &mut out, |nk| Self::WriteValue { list, target, new_key: nk, use_index_mut });
      },
      | Self::Stranger { list, stranger, variant } => {
        push_shrunk(&list, &mut out, |l| Self::Stranger { list: l, stranger, variant });
        push_shrunk(&stranger, &mut out, |s| Self::Stranger { list, stranger: s, variant });
        push_shrunk(&variant, &mut out, |v| Self::Stranger { list, stranger, variant: v });
      },
      | Self::PanickingClosure { list, target, variant } => {
        push_shrunk(&list, &mut out, |l| Self::PanickingClosure { list: l, target, variant });
        push_shrunk(&target, &mut out, |t| Self::PanickingClosure { list, target: t, variant });
        push_shrunk(&variant, &mut out, |v| Self::PanickingClosure { list, target, variant: v });
      },
    }
    out
  }
}

fn parse_field<T: FromStr>(raw: &str, name: &str) -> Result<T, String>
where
  T::Err: Display,
{
  raw.parse::<T>().map_err(|err| format!("invalid {name} `{raw}`: {err}"))
}

impl SequenceCodec for ListOp {
  fn encode_line(&self) -> String {
    match *self {
      | Self::Prepend { list, key } => format!("prepend {list} {key}"),
      | Self::Append { list, key } => format!("append {list} {key}"),
      | Self::Remove { list, target } => format!("remove {list} {target}"),
      | Self::MoveToEnd { list, front, target } => format!("move {list} {front} {target}"),
      | Self::EndOrElseInsert { list, front, key, new_key } => format!("end {list} {front} {key} {new_key}"),
      | Self::NeighbourOrElseInsert { list, forward, target, key, new_key } => {
        format!("neighbour {list} {forward} {target} {key} {new_key}")
      },
      | Self::FindOrElseInsert { list, forward, target, bound, key, new_key } => {
        format!("find {list} {forward} {target} {bound} {key} {new_key}")
      },
      | Self::WriteValue { list, target, new_key, use_index_mut } => {
        format!("write {list} {target} {new_key} {use_index_mut}")
      },
      | Self::Stranger { list, stranger, variant } => format!("stranger {list} {stranger} {variant}"),
      | Self::PanickingClosure { list, target, variant } => format!("panic_closure {list} {target} {variant}"),
    }
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    match parts.as_slice() {
      | ["prepend", l, k] => Ok(Self::Prepend { list: parse_field(l, "list")?, key: parse_field(k, "key")? }),
      | ["append", l, k] => Ok(Self::Append { list: parse_field(l, "list")?, key: parse_field(k, "key")? }),
      | ["remove", l, t] => Ok(Self::Remove { list: parse_field(l, "list")?, target: parse_field(t, "target")? }),
      | ["move", l, f, t] => Ok(Self::MoveToEnd {
        list: parse_field(l, "list")?,
        front: parse_field(f, "front")?,
        target: parse_field(t, "target")?,
      }),
      | ["end", l, f, k, nk] => Ok(Self::EndOrElseInsert {
        list: parse_field(l, "list")?,
        front: parse_field(f, "front")?,
        key: parse_field(k, "key")?,
        new_key: parse_field(nk, "new_key")?,
      }),
      | ["neighbour", l, f, t, k, nk] => Ok(Self::NeighbourOrElseInsert {
        list: parse_field(l, "list")?,
        forward: parse_field(f, "forward")?,
        target: parse_field(t, "target")?,
        key: parse_field(k, "key")?,
        new_key: parse_field(nk, "new_key")?,
      }),
      | ["find", l, f, t, b, k, nk] => Ok(Self::FindOrElseInsert {
        list: parse_field(l, "list")?,
        forward: parse_field(f, "forward")?,
        target: parse_field(t, "target")?,
        bound: parse_field(b, "bound")?,
        key: parse_field(k, "key")?,
        new_key: parse_field(nk, "new_key")?,
      }),
      | ["write", l, t, nk, idx] => Ok(Self::WriteValue {
        list: parse_field(l, "list")?,
        target: parse_field(t, "target")?,
        new_key: parse_field(nk, "new_key")?,
        use_index_mut: parse_field(idx, "use_index_mut")?,
      }),
      | ["stranger", l, s, v] => Ok(Self::Stranger {
        list: parse_field(l, "list")?,
        stranger: parse_field(s, "stranger")?,
        variant: parse_field(v, "variant")?,
      }),
      | ["panic_closure", l, t, v] => Ok(Self::PanickingClosure {
        list: parse_field(l, "list")?,
        target: parse_field(t, "target")?,
        variant: parse_field(v, "variant")?,
      }),
      | _ => Err(format!("unknown ListOp line `{line}`")),
    }
  }
}

fn generate_ops(rng: &mut SplitMix64, steps: usize) -> Vec<ListOp> {
  let mut ops = Vec::with_capacity(steps);
  for _ in 0..steps {
    let list = rng.next_usize(LISTS);
    let kind = rng.next_usize(16);
    let op = match kind {
      | 0 => ListOp::Prepend { list, key: rng.next_u64_below(4) as u8 },
      | 1 => ListOp::Append { list, key: rng.next_u64_below(4) as u8 },
      | 2 => ListOp::Remove { list, target: rng.next_u32() },
      | 3 | 4 => ListOp::MoveToEnd { list, front: kind == 3, target: rng.next_u32() },
      | 5 | 6 => ListOp::EndOrElseInsert {
        list,
        front: kind == 5,
        key: rng.next_u64_below(4) as u8,
        new_key: rng.next_u64_below(4) as u8,
      },
      | 7 | 8 => ListOp::NeighbourOrElseInsert {
        list,
        forward: kind == 7,
        target: rng.next_u32(),
        key: rng.next_u64_below(4) as u8,
        new_key: rng.next_u64_below(4) as u8,
      },
      | 9 | 10 => ListOp::FindOrElseInsert {
        list,
        forward: kind == 9,
        target: rng.next_u32(),
        bound: rng.next_u64_below(4) as u8,
        key: rng.next_u64_below(4) as u8,
        new_key: rng.next_u64_below(4) as u8,
      },
      | 11 => ListOp::WriteValue {
        list,
        target: rng.next_u32(),
        new_key: rng.next_u64_below(4) as u8,
        use_index_mut: rng.chance_percent(50),
      },
      | 12 | 13 => ListOp::Stranger { list, stranger: rng.next_u32(), variant: rng.next_u64_below(12) as u8 },
      | _ => ListOp::PanickingClosure { list, target: rng.next_u32(), variant: rng.next_u64_below(10) as u8 },
    };
    ops.push(op);
  }
  ops
}

#[derive(Default)]
struct Model {
  order: Vec<(NodeId, Value)>,
  removed: Vec<NodeId>,
}

impl Model {
  fn index_of(&self, id: NodeId) -> usize {
    self.order.iter().position(|(node, _)| *node == id).expect("the model holds the id")
  }

  fn value_at(&self, i: usize) -> Value {
    self.order[i].1
  }
}

enum Expect {
  Existing(NodeId),
  New,
}

struct Run {
  step: usize,
  lists: Vec<DoubleLinkedList<Value>>,
  models: Vec<Model>,
  issued: HashSet<NodeId>,
  serial: u64,
}

impl Run {
  fn new() -> Self {
    Self {
      step: 0,
      lists: (0..LISTS).map(|_| DoubleLinkedList::new()).collect(),
      models: (0..LISTS).map(|_| Model::default()).collect(),
      issued: HashSet::new(),
      serial: 0,
    }
  }

  fn fresh_value(&mut self, key: u8) -> Value {
    self.serial += 1;
    (key, self.serial)
  }

  fn record_new(&mut self, l: usize, id: NodeId, at: usize, value: Value) -> Result<(), String> {
    if !self.issued.insert(id) {
      return Err(format!("P4: id {id:?} returned twice at step {}", self.step));
    }
    self.models[l].order.insert(at, (id, value));
    Ok(())
  }

  fn live_id(&self, l: usize, pick: u32) -> Option<NodeId> {
    let order = &self.models[l].order;
    if order.is_empty() {
      None
    } else {
      Some(order[(pick as usize) % order.len()].0)
    }
  }

  fn stranger_id(&self, l: usize, pick: u32) -> Option<NodeId> {
    let mut candidates: Vec<NodeId> = self.models[l].removed.clone();
    for (other, model) in self.models.iter().enumerate() {
      if other != l {
        candidates.extend(model.order.iter().map(|(id, _)| *id));
        candidates.extend(model.removed.iter().copied());
      }
    }
    if candidates.is_empty() {
      None
    } else {
      Some(candidates[(pick as usize) % candidates.len()])
    }
  }

  fn check(&self, l: usize) -> Result<(), String> {
    let list = &self.lists[l];
    let model = &self.models[l];
    let ids: Vec<NodeId> = model.order.iter().map(|(id, _)| *id).collect();
    let values: Vec<Value> = model.order.iter().map(|(_, value)| *value).collect();
    let forward: Vec<NodeId> = list.forward_iter().take(ids.len() + 1).collect();
    if forward != ids {
      return Err(format!("P1 forward order of list {l} at step {}: got {forward:?}, want {ids:?}", self.step));
    }
    let backward: Vec<NodeId> = list.backward_iter().take(ids.len() + 1).collect();
    let reversed: Vec<NodeId> = ids.iter().rev().copied().collect();
    if backward != reversed {
      return Err(format!("P1 backward order of list {l} at step {}: got {backward:?}, want {reversed:?}", self.step));
    }
    let read: Vec<Value> = forward.iter().map(|id| list[*id]).collect();
    if read != values {
      return Err(format!("P1 values of list {l} at step {}: got {read:?}, want {values:?}", self.step));
    }
    if list.is_empty() != ids.is_empty() {
      return Err(format!("P2 is_empty of list {l} at step {}", self.step));
    }
    if list.get_first() != ids.first().copied() {
      return Err(format!("P2 first of list {l} at step {}", self.step));
    }
    if list.get_last() != ids.last().copied() {
      return Err(format!("P2 last of list {l} at step {}", self.step));
    }
    for (i, id) in ids.iter().enumerate() {
      let previous = if i == 0 { None } else { Some(ids[i - 1]) };
      if list.get_previous(*id) != previous {
        return Err(format!("P2 previous of {id:?} at step {}", self.step));
      }
      if list.get_next(*id) != ids.get(i + 1).copied() {
        return Err(format!("P2 next of {id:?} at step {}", self.step));
      }
      if list.get(*id) != Some(&values[i]) {
        return Err(format!("P2 get of {id:?} at step {}", self.step));
      }
    }
    Ok(())
  }

  fn apply(&mut self, op: ListOp) -> Result<(), String> {
    let target_list = match op {
      | ListOp::Prepend { list, key } => {
        self.prepend_or_append(list, true, key)?;
        list
      },
      | ListOp::Append { list, key } => {
        self.prepend_or_append(list, false, key)?;
        list
      },
      | ListOp::Remove { list, target } => {
        self.remove(list, target)?;
        list
      },
      | ListOp::MoveToEnd { list, front, target } => {
        self.move_to_end(list, front, target)?;
        list
      },
      | ListOp::EndOrElseInsert { list, front, key, new_key } => {
        self.end_or_else_insert(list, front, key, new_key)?;
        list
      },
      | ListOp::NeighbourOrElseInsert { list, forward, target, key, new_key } => {
        self.neighbour_or_else_insert(list, forward, target, key, new_key)?;
        list
      },
      | ListOp::FindOrElseInsert { list, forward, target, bound, key, new_key } => {
        self.find_or_else_insert(list, forward, target, bound, key, new_key)?;
        list
      },
      | ListOp::WriteValue { list, target, new_key, use_index_mut } => {
        self.write_value(list, target, new_key, use_index_mut);
        list
      },
      | ListOp::Stranger { list, stranger, variant } => {
        self.stranger(list, stranger, variant)?;
        list
      },
      | ListOp::PanickingClosure { list, target, variant } => {
        self.panicking_closure(list, target, variant)?;
        list
      },
    };
    self.check(target_list)
  }

  fn prepend_or_append(&mut self, l: usize, front: bool, key: u8) -> Result<(), String> {
    let value = self.fresh_value(key);
    let id = if front { self.lists[l].prepend(value) } else { self.lists[l].append(value) };
    let at = if front { 0 } else { self.models[l].order.len() };
    self.record_new(l, id, at, value)
  }

  fn remove(&mut self, l: usize, target: u32) -> Result<(), String> {
    let Some(id) = self.live_id(l, target) else { return Ok(()) };
    let got = self.lists[l].remove(id);
    let i = self.models[l].index_of(id);
    let (_, want) = self.models[l].order.remove(i);
    self.models[l].removed.push(id);
    if got != want {
      return Err(format!("P3 removed value at step {}: got {got:?}, want {want:?}", self.step));
    }
    if self.lists[l].get(id).is_some() {
      return Err(format!("P5 get of removed {id:?} returned Some at step {}", self.step));
    }
    Ok(())
  }

  fn move_to_end(&mut self, l: usize, front: bool, target: u32) -> Result<(), String> {
    let Some(id) = self.live_id(l, target) else { return Ok(()) };
    let got = if front { self.lists[l].move_to_front(id) } else { self.lists[l].move_to_back(id) };
    if got != id {
      return Err(format!("P3 moved id at step {}: got {got:?}, want {id:?}", self.step));
    }
    let i = self.models[l].index_of(id);
    let entry = self.models[l].order.remove(i);
    if front {
      self.models[l].order.insert(0, entry);
    } else {
      self.models[l].order.push(entry);
    }
    Ok(())
  }

  fn insert_or_return(
    &mut self,
    l: usize,
    expect: Expect,
    at: usize,
    new_key: u8,
    run: impl FnOnce(&mut DoubleLinkedList<Value>, &mut dyn FnMut() -> Value) -> NodeId,
  ) -> Result<(), String> {
    let value = self.fresh_value(new_key);
    let mut calls = 0;
    let got = run(&mut self.lists[l], &mut || {
      calls += 1;
      value
    });
    match expect {
      | Expect::Existing(want) => {
        if got != want {
          return Err(format!("P3 returned wrong existing node at step {}: got {got:?}, want {want:?}", self.step));
        }
        if calls != 0 {
          return Err(format!("P3 made a new value {calls} times for an existing node at step {}", self.step));
        }
        Ok(())
      },
      | Expect::New => {
        if calls != 1 {
          return Err(format!("P3 made the new value {calls} times instead of 1 at step {}", self.step));
        }
        self.record_new(l, got, at, value)
      },
    }
  }

  fn end_or_else_insert(&mut self, l: usize, front: bool, key: u8, new_key: u8) -> Result<(), String> {
    let model = &self.models[l];
    let end = if front { model.order.first() } else { model.order.last() };
    let (expect, at) = match end {
      | Some((id, value)) if value.0 == key => (Expect::Existing(*id), 0),
      | _ => (Expect::New, if front { 0 } else { model.order.len() }),
    };
    self.insert_or_return(l, expect, at, new_key, |list, new| {
      if front {
        list.get_first_or_else_prepend(|v| v.0 == key, new)
      } else {
        list.get_last_or_else_append(|v| v.0 == key, new)
      }
    })
  }

  fn neighbour_or_else_insert(
    &mut self,
    l: usize,
    forward: bool,
    target: u32,
    key: u8,
    new_key: u8,
  ) -> Result<(), String> {
    let Some(id) = self.live_id(l, target) else { return Ok(()) };
    let i = self.models[l].index_of(id);
    let (expect, at) = self.neighbour_expectation(l, i, forward, key);
    self.insert_or_return(l, expect, at, new_key, |list, new| {
      if forward {
        list.get_next_or_else_insert(id, |v| v.0 == key, new)
      } else {
        list.get_previous_or_else_insert(id, |v| v.0 == key, new)
      }
    })
  }

  fn neighbour_expectation(&self, l: usize, i: usize, forward: bool, key: u8) -> (Expect, usize) {
    let model = &self.models[l];
    if forward {
      if i + 1 < model.order.len() && model.value_at(i + 1).0 == key {
        (Expect::Existing(model.order[i + 1].0), 0)
      } else {
        (Expect::New, i + 1)
      }
    } else if i > 0 && model.value_at(i - 1).0 == key {
      (Expect::Existing(model.order[i - 1].0), 0)
    } else {
      (Expect::New, i)
    }
  }

  fn find_or_else_insert(
    &mut self,
    l: usize,
    forward: bool,
    target: u32,
    bound: u8,
    key: u8,
    new_key: u8,
  ) -> Result<(), String> {
    let Some(id) = self.live_id(l, target) else { return Ok(()) };
    let model = &self.models[l];
    let mut j = model.index_of(id);
    if forward {
      while j + 1 < model.order.len() && model.value_at(j + 1).0 <= bound {
        j += 1;
      }
    } else {
      while j > 0 && model.value_at(j - 1).0 <= bound {
        j -= 1;
      }
    }
    let (expect, at) = self.neighbour_expectation(l, j, forward, key);
    self.insert_or_return(l, expect, at, new_key, |list, new| {
      if forward {
        list.find_next_or_else_insert(id, |v| v.0 <= bound, |v| v.0 == key, new)
      } else {
        list.find_previous_or_else_insert(id, |v| v.0 <= bound, |v| v.0 == key, new)
      }
    })
  }

  fn write_value(&mut self, l: usize, target: u32, new_key: u8, use_index_mut: bool) {
    let Some(id) = self.live_id(l, target) else { return };
    let value = self.fresh_value(new_key);
    if use_index_mut {
      self.lists[l][id] = value;
    } else {
      *self.lists[l].get_mut(id).expect("a live id") = value;
    }
    let i = self.models[l].index_of(id);
    self.models[l].order[i].1 = value;
  }

  fn stranger(&mut self, l: usize, stranger: u32, variant: u8) -> Result<(), String> {
    let Some(id) = self.stranger_id(l, stranger) else { return Ok(()) };
    if self.lists[l].get(id).is_some() {
      return Err(format!("P5 get of stranger {id:?} returned Some at step {}", self.step));
    }
    if self.lists[l].get_mut(id).is_some() {
      return Err(format!("P5 get_mut of stranger {id:?} returned Some at step {}", self.step));
    }
    let list = &mut self.lists[l];
    let text = expect_panic(|| match variant % 12 {
      | 0 => drop(list.remove(id)),
      | 1 => drop(list.move_to_front(id)),
      | 2 => drop(list.move_to_back(id)),
      | 3 => drop(list.get_previous(id)),
      | 4 => drop(list.get_next(id)),
      | 5 => drop(list.get_next_or_else_insert(id, |_| true, || (0, 0))),
      | 6 => drop(list.get_previous_or_else_insert(id, |_| false, || (0, 0))),
      | 7 => drop(list.find_next_or_else_insert(id, |_| true, |_| false, || (0, 0))),
      | 8 => drop(list.find_previous_or_else_insert(id, |_| true, |_| false, || (0, 0))),
      | 9 => {
        let _read: Value = list[id];
      },
      | 10 => list[id] = (0, 0),
      | _ => drop(list.find_next_or_else_insert(id, |_| false, |_| true, || (0, 0))),
    });
    if !text.as_deref().is_some_and(|t| t.contains(ID_PANIC)) {
      return Err(format!("P5 stranger panic message {text:?} at step {}", self.step));
    }
    Ok(())
  }

  fn panicking_closure(&mut self, l: usize, target: u32, variant: u8) -> Result<(), String> {
    let id = self.live_id(l, target);
    let list = &mut self.lists[l];
    let panicking_new = || -> Value { panic!("{CLOSURE_PANIC}") };
    let panicking_check = |_: &Value| -> bool { panic!("{CLOSURE_PANIC}") };
    let text = expect_panic(|| match (variant % 10, id) {
      | (0, _) => drop(list.get_first_or_else_prepend(|_| false, panicking_new)),
      | (1, _) => drop(list.get_last_or_else_append(|_| false, panicking_new)),
      | (2, Some(id)) => drop(list.get_next_or_else_insert(id, |_| false, panicking_new)),
      | (3, Some(id)) => drop(list.find_previous_or_else_insert(id, |_| true, |_| false, panicking_new)),
      | (4, Some(_)) => drop(list.get_first_or_else_prepend(panicking_check, panicking_new)),
      | (5, Some(id)) => drop(list.get_previous_or_else_insert(id, panicking_check, panicking_new)),
      | (6, Some(id)) => drop(list.find_next_or_else_insert(id, panicking_check, |_| false, panicking_new)),
      | (7, Some(id)) => drop(list.find_previous_or_else_insert(id, panicking_check, |_| false, panicking_new)),
      | (8, Some(id)) => drop(list.find_next_or_else_insert(id, |_| false, panicking_check, panicking_new)),
      | (9, Some(id)) => drop(list.find_previous_or_else_insert(id, |_| false, panicking_check, panicking_new)),
      | _ => panic!("{CLOSURE_PANIC}"),
    });
    if !text.as_deref().is_some_and(|t| t.contains(CLOSURE_PANIC)) {
      return Err(format!("P5 closure panic message {text:?} at step {}", self.step));
    }
    Ok(())
  }
}

fn execute_ops(ops: &[ListOp]) -> Result<usize, String> {
  quiet_expected_panics();
  let mut run = Run::new();
  let mut longest = 0;
  for (step, &op) in ops.iter().enumerate() {
    run.step = step;
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| run.apply(op)));
    match outcome {
      | Ok(Ok(())) => {},
      | Ok(Err(err)) => return Err(err),
      | Err(payload) => {
        return Err(format!("unexpected panic at step {step}: {}", panic_payload_text(payload.as_ref())))
      },
    }
    longest = longest.max(run.models.iter().map(|m| m.order.len()).max().unwrap_or(0));
  }
  for l in 0..LISTS {
    run.check(l)?;
  }
  Ok(longest)
}

// P1 to P5 over 64 fixed seeds of 400 steps each.
#[test]
fn random_operations_match_the_model() {
  let config = PropertyConfig::new("double_linked_list_model", 0xD0B1_E000)
    .with_cases(64)
    .with_steps_per_case(400)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);
  if let Err(outcome) = runner.run_and_persist(generate_ops, |ops| execute_ops(ops).map(|_| ())) {
    panic!("{outcome}");
  }
}

// P1 to P5 on long lists: inserts outnumber removals, so the lists grow to
// hundreds of nodes.
#[test]
fn long_random_operations_match_the_model() {
  const DEFAULT_SEED: u64 = 0x10A6_0000;
  const DEFAULT_CASES: usize = 4;
  const DEFAULT_STEPS: usize = 3_000;

  let config = PropertyConfig::new("double_linked_list_long_model", DEFAULT_SEED)
    .with_cases(DEFAULT_CASES)
    .with_steps_per_case(DEFAULT_STEPS)
    .with_env_overrides();
  let using_defaults =
    config.base_seed() == DEFAULT_SEED && config.cases() == DEFAULT_CASES && config.steps_per_case() == DEFAULT_STEPS;
  let runner = SequenceRunner::new(config);
  let mut min_longest = usize::MAX;
  if let Err(outcome) = runner.run_and_persist(generate_ops, |ops| {
    let longest = execute_ops(ops)?;
    min_longest = min_longest.min(longest);
    Ok(())
  }) {
    panic!("{outcome}");
  }
  if using_defaults {
    assert!(min_longest >= 300, "the longest list across seeds had only {min_longest} nodes");
  }
}

// Persisted `ListOp` records round-trip cleanly through disk and replay deterministically.
#[test]
fn persisted_list_operation_sequence_replays_deterministically() {
  let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!("fraktor-dll-pbt-{}-{seq}", process::id()));
  fs::create_dir_all(&dir).expect("create temp dir");
  let path: PathBuf = dir.join("replay_sample.pbt");

  let mut rng = SplitMix64::new(0xD0B1_E000);
  let sample_ops = generate_ops(&mut rng, 48);
  let record = FailureRecord::new("double_linked_list_model", 0xD0B1_E000, 48, "sample replay", sample_ops.clone());
  record.write_to_path(&path).expect("persist sample record");

  let replayed = SequenceRunner::replay_file::<ListOp, _>(&path, |ops| execute_ops(ops).map(|_| ()));
  drop(fs::remove_dir_all(&dir));

  let loaded = replayed.expect("valid DoubleLinkedList sequence replays green");
  assert_eq!(loaded.sequence(), sample_ops.as_slice());
}

// F3 of the design review: the foreign id panics and leaves this list as it was.
#[test]
fn removing_an_id_from_another_list_panics_and_keeps_this_list() {
  quiet_expected_panics();
  let mut mine = DoubleLinkedList::new();
  let mut other = DoubleLinkedList::new();
  let foreign = other.append("other");
  let a = mine.append("a");
  let b = mine.append("b");
  let text = expect_panic(|| {
    let _removed: &str = mine.remove(foreign);
  });
  assert!(text.as_deref().is_some_and(|t| t.contains(ID_PANIC)), "panic message {text:?}");
  // Bounded like `check`, so a cycle fails instead of never ending.
  assert_eq!(mine.forward_iter().take(3).collect::<Vec<_>>(), [a, b]);
  assert_eq!(mine.backward_iter().take(3).collect::<Vec<_>>(), [b, a]);
  assert_eq!((mine[a], mine[b]), ("a", "b"));
  assert_eq!(other.forward_iter().map(|id| other[id]).collect::<Vec<_>>(), ["other"]);
}
