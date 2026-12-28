// SPDX-License-Identifier: Apache-2.0

//! Lazy memoized substitution resolver backed by `fraktor-config-kernel-domain::resolve`.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec,
  vec::Vec,
};

use fraktor_config_kernel_domain::{
  concat::{ConcatDecision, ConcatKind, IndexKey},
  merge::ValueKind,
  resolve::{
    CycleCut, CycleVerdict, ExpansionBudget, ExpansionError, FieldOutcome, ResolveVerdict, VisitError, VisitStack,
  },
};

use crate::{
  config_error::ConfigError,
  resolve::ResolveOptions,
  value::{indexed_values, ConcatPart, ConfigObject, ConfigPath, ConfigValue, Origin, Unresolved},
};

#[derive(Debug, Clone)]
enum ResolvedSlot {
  Value(ConfigValue),
  Omitted,
}

#[derive(Debug, Clone)]
enum ExtractOutcome {
  Found(ConfigValue),
  MissingInObject,
  HiddenByNonObject,
  /// A required substitution on the way has no value, and unresolved substitutions are allowed.
  Unresolvable,
}

pub(crate) fn resolve_object(root: &ConfigObject, options: ResolveOptions) -> Result<ConfigObject, ConfigError> {
  let mut resolver = Resolver {
    root,
    options,
    visit_stack: VisitStack::new(options.max_depth()),
    budget: ExpansionBudget::new(options.max_bytes(), options.max_steps()),
    path_ids: BTreeMap::new(),
    id_paths: Vec::new(),
    memo: BTreeMap::new(),
    looking_back: Vec::new(),
    cycle_cut: CycleCut::new(),
  };
  let mut prefix = Vec::new();
  resolver.resolve_entries(root, &mut prefix, true)
}

struct Resolver<'a> {
  root: &'a ConfigObject,
  options: ResolveOptions,
  visit_stack: VisitStack,
  budget: ExpansionBudget,
  path_ids: BTreeMap<ConfigPath, u32>,
  id_paths: Vec<ConfigPath>,
  memo: BTreeMap<ConfigPath, ResolvedSlot>,
  /// The fields whose merge layers are being evaluated, with what stands below the current layer. A list or an
  /// object has `None` there: a reference inside it looks at the final value (`HOCON.md:680-688`).
  looking_back: Vec<(ConfigPath, Option<Vec<ConfigValue>>)>,
  /// The fields that an optional reference read as omitted while they were being evaluated. A field above one of
  /// them which is omitted for this reason is evaluated again later.
  cycle_cut: CycleCut,
}

impl Resolver<'_> {
  fn resolve_entries(
    &mut self,
    obj: &ConfigObject,
    prefix: &mut Vec<String>,
    use_memo: bool,
  ) -> Result<ConfigObject, ConfigError> {
    let mut out = BTreeMap::new();
    for (key, value) in obj.entries() {
      prefix.push(key.clone());
      let path = ConfigPath::from_segments(prefix.clone())?;
      let slot = if use_memo {
        if let Some(cached) = self.memo.get(&path).cloned() {
          cached
        } else {
          self.resolve_entry_value(&path, value, prefix, true)?
        }
      } else {
        self.resolve_entry_value(&path, value, prefix, false)?
      };
      prefix.pop();
      if let ResolvedSlot::Value(resolved) = slot {
        out.insert(key.clone(), resolved);
      }
    }
    Ok(obj.with_entries(out))
  }

  fn resolve_entry_value(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    prefix: &mut Vec<String>,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    match value {
      | ConfigValue::Object(child) => {
        let resolved_child = self.resolve_entries(child, prefix, use_memo)?;
        Ok(ResolvedSlot::Value(ConfigValue::Object(resolved_child)))
      },
      | _ => self.resolve_field(path, value, use_memo),
    }
  }

  fn resolve_field(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    if value.is_resolved() {
      return Ok(ResolvedSlot::Value(value.clone()));
    }
    let node_id = self.intern_path(path);
    self.push_node(node_id)?;
    let result = self.eval_value(path, value, use_memo);
    let is_final = self.pop_node(node_id);
    let slot = result?;
    if use_memo && should_memoize(&slot, is_final) {
      self.memo.insert(path.clone(), slot.clone());
    }
    Ok(slot)
  }

  fn eval_value(
    &mut self,
    current_path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    self.consume_budget(0, 1)?;
    match value {
      | ConfigValue::Null(_)
      | ConfigValue::Bool(_, _)
      | ConfigValue::Int(_, _)
      | ConfigValue::BigInt(_, _)
      | ConfigValue::Double(_, _)
      | ConfigValue::String(_, _) => Ok(ResolvedSlot::Value(value.clone())),
      | ConfigValue::List(items, origin) => self.eval_list(current_path, items, origin),
      | ConfigValue::Object(obj) => {
        let mut prefix = current_path.segments().to_vec();
        let resolved = self.resolve_entries(obj, &mut prefix, use_memo)?;
        Ok(ResolvedSlot::Value(ConfigValue::Object(resolved)))
      },
      | ConfigValue::Unresolved(unresolved) => self.eval_unresolved(current_path, unresolved),
    }
  }

  fn eval_list(
    &mut self,
    current_path: &ConfigPath,
    items: &[ConfigValue],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
      if let ResolvedSlot::Value(v) = self.eval_value(current_path, item, false)? {
        out.push(v);
      }
    }
    Ok(ResolvedSlot::Value(ConfigValue::List(out, origin.clone())))
  }

  fn eval_unresolved(
    &mut self,
    current_path: &ConfigPath,
    unresolved: &Unresolved,
  ) -> Result<ResolvedSlot, ConfigError> {
    match unresolved {
      | Unresolved::Substitution { path, optional, origin } => self.eval_substitution(path, *optional, origin),
      | Unresolved::Concatenation(parts, origin) => self.eval_concat(current_path, parts, origin),
      | Unresolved::DelayedMerge(layers, origin) => self.eval_delayed_merge(current_path, layers, origin),
    }
  }

  fn eval_substitution(
    &mut self,
    target_path: &ConfigPath,
    optional: bool,
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    if optional {
      let layer = self.looking_back.iter().rev().find(|(path, _)| path == target_path);
      if let Some(below) = layer.and_then(|(_, below)| below.clone()) {
        let slot = self.eval_delayed_merge(target_path, &below, origin)?;
        if matches!(slot, ResolvedSlot::Omitted) {
          let target_id = self.intern_path(target_path);
          self.cut(target_id);
        }
        return self.finish_substitution(slot, target_path, optional, origin);
      }
    }
    if let Some(cached) = self.memo.get(target_path).cloned() {
      return self.finish_substitution(cached, target_path, optional, origin);
    }
    let raw_target = match self.lookup_raw(target_path, origin, &mut Vec::new())? {
      | ExtractOutcome::Found(value) => Some(value),
      | ExtractOutcome::MissingInObject | ExtractOutcome::HiddenByNonObject => None,
      | ExtractOutcome::Unresolvable => return self.unresolved_or_err(target_path, optional, origin),
    };
    let tree_present = raw_target.is_some();
    match ResolveVerdict::decide(optional, tree_present, false, false) {
      | ResolveVerdict::OmitOptional => Ok(ResolvedSlot::Omitted),
      | ResolveVerdict::ErrorUnresolved => self.unresolved_or_err(target_path, optional, origin),
      | ResolveVerdict::UseEnvFallback => self.unresolved_or_err(target_path, optional, origin),
      | ResolveVerdict::UseTreeValue => {
        let Some(raw_val) = raw_target else {
          return self.unresolved_or_err(target_path, optional, origin);
        };
        let target_id = self.intern_path(target_path);
        match self.visit_stack.push(target_id) {
          | Ok(()) => {},
          | Err(VisitError::Cycle) => {
            if optional {
              self.cut(target_id);
              return Ok(ResolvedSlot::Omitted);
            }
            return Err(ConfigError::Cycle { chain: self.build_cycle_chain(target_id) });
          },
          | Err(VisitError::DepthExceeded) => {
            return Err(ConfigError::ExpansionExceeded { limit: self.visit_stack.capacity() as u64 });
          },
        }
        let result = self.eval_value(target_path, &raw_val, true);
        let is_final = self.pop_node(target_id);
        match result {
          | Ok(slot) => {
            if should_memoize(&slot, is_final) {
              self.memo.insert(target_path.clone(), slot.clone());
            }
            self.finish_substitution(slot, target_path, optional, origin)
          },
          | Err(ConfigError::Cycle { chain }) if optional && self.caller_in_chain(&chain) => Ok(ResolvedSlot::Omitted),
          | Err(err) => Err(err),
        }
      },
    }
  }

  fn finish_substitution(
    &mut self,
    slot: ResolvedSlot,
    target_path: &ConfigPath,
    optional: bool,
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    match slot {
      | ResolvedSlot::Omitted => match ResolveVerdict::decide(optional, false, false, false) {
        | ResolveVerdict::OmitOptional => Ok(ResolvedSlot::Omitted),
        | _ => self.unresolved_or_err(target_path, optional, origin),
      },
      | ResolvedSlot::Value(v) => {
        self.consume_budget(estimate_bytes(&v), 0)?;
        Ok(ResolvedSlot::Value(match v {
          | ConfigValue::Object(obj) => ConfigValue::Object(obj.reopened()),
          | other => other,
        }))
      },
    }
  }

  fn unresolved_or_err(
    &self,
    target_path: &ConfigPath,
    optional: bool,
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    if self.options.allow_unresolved() {
      Ok(ResolvedSlot::Value(ConfigValue::Unresolved(Unresolved::Substitution {
        path: target_path.clone(),
        optional,
        origin: origin.clone(),
      })))
    } else {
      Err(ConfigError::UnresolvedSubstitution { origin: origin.clone(), path: target_path.render() })
    }
  }

  fn lookup_raw(
    &mut self,
    target_path: &ConfigPath,
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let segs = target_path.segments();
    let Some(first) = segs.first() else {
      return Ok(ExtractOutcome::MissingInObject);
    };
    let Some(entry) = self.root.get(first).cloned() else {
      return Ok(ExtractOutcome::MissingInObject);
    };
    if segs.len() == 1 {
      return Ok(ExtractOutcome::Found(entry));
    }
    self.extract_path(&entry, &segs[1..], origin, seen_subs)
  }

  fn extract_path(
    &mut self,
    value: &ConfigValue,
    segs: &[String],
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<ExtractOutcome, ConfigError> {
    self.consume_budget(0, 1)?;
    if segs.is_empty() {
      return Ok(ExtractOutcome::Found(value.clone()));
    }
    match value {
      | ConfigValue::Object(obj) => match obj.get(&segs[0]) {
        | Some(child) => self.extract_path(child, &segs[1..], origin, seen_subs),
        | None => {
          if obj.value_kind() == ValueKind::ClosedObject {
            Ok(ExtractOutcome::HiddenByNonObject)
          } else {
            Ok(ExtractOutcome::MissingInObject)
          }
        },
      },
      | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => {
        self.extract_from_layers(layers, segs, origin, seen_subs)
      },
      | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => {
        if parts.iter().any(|p| !matches!(p.value(), ConfigValue::Object(_) | ConfigValue::Unresolved(_))) {
          return Ok(ExtractOutcome::HiddenByNonObject);
        }
        let rev_layers: Vec<ConfigValue> = parts.iter().rev().map(|p| p.value().clone()).collect();
        self.extract_from_layers(&rev_layers, segs, origin, seen_subs)
      },
      | ConfigValue::Unresolved(Unresolved::Substitution { path: sub_path, optional: sub_opt, origin: sub_origin }) => {
        match self.extract_from_substitution(sub_path, *sub_opt, sub_origin, segs, origin, seen_subs) {
          | Err(ConfigError::Cycle { chain }) if decide_cycle(*sub_opt, sub_path, &chain) == CycleVerdict::OmitLink => {
            Ok(ExtractOutcome::MissingInObject)
          },
          | outcome => outcome,
        }
      },
      | _ => Ok(ExtractOutcome::HiddenByNonObject),
    }
  }

  fn extract_from_layers(
    &mut self,
    layers: &[ConfigValue],
    segs: &[String],
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let mut acc: Option<ConfigValue> = None;
    for layer in layers {
      match self.extract_path(layer, segs, origin, seen_subs)? {
        | ExtractOutcome::Found(val) => {
          let merged = match acc {
            | Some(top) => top.with_fallback(&val),
            | None => val,
          };
          if !matches!(merged.value_kind(), ValueKind::Object | ValueKind::Unresolved) {
            return Ok(ExtractOutcome::Found(merged));
          }
          acc = Some(merged);
          if matches!(layer, ConfigValue::Object(o) if o.value_kind() == ValueKind::ClosedObject) {
            return Ok(acc.map_or(ExtractOutcome::MissingInObject, ExtractOutcome::Found));
          }
        },
        | ExtractOutcome::MissingInObject => {},
        | ExtractOutcome::HiddenByNonObject => {
          return Ok(match acc {
            | Some(top) => ExtractOutcome::Found(top.with_ignores_fallbacks()),
            | None => ExtractOutcome::HiddenByNonObject,
          });
        },
        | ExtractOutcome::Unresolvable => return Ok(ExtractOutcome::Unresolvable),
      }
    }
    Ok(acc.map_or(ExtractOutcome::MissingInObject, ExtractOutcome::Found))
  }

  fn extract_from_substitution(
    &mut self,
    sub_path: &ConfigPath,
    sub_opt: bool,
    sub_origin: &Origin,
    segs: &[String],
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<ExtractOutcome, ConfigError> {
    if seen_subs.contains(sub_path) {
      if sub_opt {
        return Ok(ExtractOutcome::MissingInObject);
      }
      return Err(ConfigError::Cycle { chain: build_seen_cycle_chain(seen_subs, sub_path) });
    }
    if seen_subs.len() >= self.options.max_depth() {
      return Err(ConfigError::ExpansionExceeded { limit: self.options.max_depth() as u64 });
    }
    seen_subs.push(sub_path.clone());
    let sub_target = self.lookup_raw(sub_path, sub_origin, seen_subs);
    let popped = seen_subs.pop();
    debug_assert_eq!(popped.as_ref(), Some(sub_path));
    match sub_target? {
      | ExtractOutcome::Unresolvable => Ok(ExtractOutcome::Unresolvable),
      | ExtractOutcome::MissingInObject | ExtractOutcome::HiddenByNonObject => {
        if sub_opt {
          Ok(ExtractOutcome::MissingInObject)
        } else if self.options.allow_unresolved() {
          Ok(ExtractOutcome::Unresolvable)
        } else {
          Err(ConfigError::UnresolvedSubstitution { origin: sub_origin.clone(), path: sub_path.render() })
        }
      },
      | ExtractOutcome::Found(raw_sub) => {
        let reopened = match raw_sub {
          | ConfigValue::Object(obj) => ConfigValue::Object(obj.reopened()),
          | other => other,
        };
        seen_subs.push(sub_path.clone());
        let outcome = self.extract_path(&reopened, segs, origin, seen_subs);
        let popped = seen_subs.pop();
        debug_assert_eq!(popped.as_ref(), Some(sub_path));
        outcome
      },
    }
  }

  fn eval_concat(
    &mut self,
    current_path: &ConfigPath,
    parts: &[ConcatPart],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut slots = Vec::with_capacity(parts.len());
    for part in parts {
      slots.push((part, self.eval_value(current_path, part.value(), false)?));
    }
    if slots.iter().any(|(_, slot)| matches!(slot, ResolvedSlot::Value(v) if !v.is_resolved())) {
      let kept = slots.into_iter().map(|(part, slot)| match slot {
        | ResolvedSlot::Value(value) => ConcatPart::new(part.gap().to_string(), value),
        | ResolvedSlot::Omitted => part.clone(),
      });
      return Ok(ResolvedSlot::Value(ConfigValue::Unresolved(Unresolved::Concatenation(
        kept.collect(),
        origin.clone(),
      ))));
    }
    let mut acc: Option<ConfigValue> = None;
    let mut gap = String::new();
    for (part, slot) in slots {
      gap.push_str(part.gap());
      let ResolvedSlot::Value(next) = slot else {
        continue;
      };
      acc = Some(match acc {
        | Some(left) => self.concat_resolved(current_path, left, &gap, next)?,
        | None => self.join_gap(&gap, next, true)?,
      });
      gap.clear();
    }
    match acc {
      | Some(value) => self.join_gap(&gap, value, false).map(ResolvedSlot::Value),
      | None if gap.is_empty() => Ok(ResolvedSlot::Omitted),
      | None => Ok(ResolvedSlot::Value(ConfigValue::String(gap, origin.clone()))),
    }
  }

  /// Joins the whitespace next to an omitted substitution, which stands for an empty string beside
  /// a simple value and for an empty list or object beside a list or object.
  fn join_gap(&mut self, gap: &str, value: ConfigValue, leading: bool) -> Result<ConfigValue, ConfigError> {
    if gap.is_empty() || matches!(value, ConfigValue::List(..) | ConfigValue::Object(_)) {
      return Ok(value);
    }
    let text = value_to_concat_string(&value);
    let joined = if leading { [gap, &text].concat() } else { [&text, gap].concat() };
    self.consume_budget(joined.len() as u64, 0)?;
    Ok(ConfigValue::String(joined, value.origin().clone()))
  }

  fn concat_resolved(
    &mut self,
    current_path: &ConfigPath,
    left: ConfigValue,
    gap: &str,
    right: ConfigValue,
  ) -> Result<ConfigValue, ConfigError> {
    let left_kind = resolved_concat_kind(&left, &right);
    let right_kind = resolved_concat_kind(&right, &left);
    match (ConcatDecision::decide(left_kind, right_kind), left, right) {
      | (ConcatDecision::JoinStrings, l, r) => {
        let origin = l.origin().clone();
        let mut text = value_to_concat_string(&l);
        text.push_str(gap);
        text.push_str(&value_to_concat_string(&r));
        self.consume_budget(text.len() as u64, 0)?;
        Ok(ConfigValue::String(text, origin))
      },
      | (ConcatDecision::AppendLists, ConfigValue::List(mut a, origin), ConfigValue::List(b, _)) => {
        a.extend(b);
        Ok(ConfigValue::List(a, origin))
      },
      | (ConcatDecision::AppendLists, ConfigValue::List(mut a, origin), ConfigValue::Object(b)) => {
        a.extend(indexed_values(b.entries().iter().map(|(k, v)| (k.as_str(), v.clone()))));
        Ok(ConfigValue::List(a, origin))
      },
      | (ConcatDecision::AppendLists, ConfigValue::Object(a), ConfigValue::List(b, _)) => {
        let mut items = indexed_values(a.entries().iter().map(|(k, v)| (k.as_str(), v.clone())));
        items.extend(b);
        Ok(ConfigValue::List(items, a.origin().clone()))
      },
      | (ConcatDecision::MergeObjects, ConfigValue::Object(a), ConfigValue::Object(b)) => {
        Ok(ConfigValue::Object(b.with_fallback(&a)))
      },
      | _ => Err(ConfigError::WrongType {
        path: current_path.render(),
        expected: concat_kind_label(left_kind),
        actual: concat_kind_label(right_kind),
      }),
    }
  }

  fn eval_delayed_merge(
    &mut self,
    current_path: &ConfigPath,
    layers: &[ConfigValue],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut winner: Option<ConfigValue> = None;
    for (index, layer) in layers.iter().enumerate() {
      if self.looking_back.len() >= self.options.max_depth() {
        return Err(ConfigError::ExpansionExceeded { limit: self.options.max_depth() as u64 });
      }
      let below = matches!(layer, ConfigValue::Unresolved(_)).then(|| layers[index + 1..].to_vec());
      self.looking_back.push((current_path.clone(), below));
      let slot = self.eval_value(current_path, layer, false);
      self.looking_back.pop();
      let ResolvedSlot::Value(value) = slot? else {
        continue;
      };
      if matches!(value, ConfigValue::Unresolved(_)) {
        let mut kept: Vec<ConfigValue> = winner.into_iter().collect();
        kept.push(value);
        kept.extend_from_slice(&layers[index + 1..]);
        return Ok(ResolvedSlot::Value(ConfigValue::Unresolved(Unresolved::DelayedMerge(kept, origin.clone()))));
      }
      let merged = match winner {
        | Some(top) => top.with_fallback(&value),
        | None => value,
      };
      if merged.value_kind() != ValueKind::Object {
        return Ok(ResolvedSlot::Value(merged));
      }
      winner = Some(merged);
    }
    Ok(winner.map_or(ResolvedSlot::Omitted, ResolvedSlot::Value))
  }

  fn intern_path(&mut self, path: &ConfigPath) -> u32 {
    if let Some(&id) = self.path_ids.get(path) {
      return id;
    }
    let id = u32::try_from(self.id_paths.len()).unwrap_or(u32::MAX);
    self.id_paths.push(path.clone());
    self.path_ids.insert(path.clone(), id);
    id
  }

  fn push_node(&mut self, node_id: u32) -> Result<(), ConfigError> {
    self.visit_stack.push(node_id).map_err(|err| match err {
      | VisitError::Cycle => ConfigError::Cycle { chain: self.build_cycle_chain(node_id) },
      | VisitError::DepthExceeded => ConfigError::ExpansionExceeded { limit: self.visit_stack.capacity() as u64 },
    })
  }

  fn cut(&mut self, node_id: u32) {
    if let Some(place) = self.visit_stack.as_slice().iter().position(|&id| id == node_id) {
      self.cycle_cut.cut(place);
    }
  }

  /// Ends the visit of a field. Returns whether an omission of it is final.
  fn pop_node(&mut self, node_id: u32) -> bool {
    let popped = self.visit_stack.pop();
    debug_assert_eq!(popped, Some(node_id));
    self.cycle_cut.end_visit(self.visit_stack.len())
  }

  fn build_cycle_chain(&self, repeated: u32) -> Vec<String> {
    let active = self.visit_stack.as_slice();
    let start = active.iter().position(|&id| id == repeated).unwrap_or(0);
    let mut chain: Vec<String> =
      active[start..].iter().filter_map(|&id| self.id_paths.get(id as usize).map(ConfigPath::render)).collect();
    if let Some(end_path) = self.id_paths.get(repeated as usize) {
      chain.push(end_path.render());
    }
    chain
  }

  fn caller_in_chain(&self, chain: &[String]) -> bool {
    let Some(&caller_id) = self.visit_stack.as_slice().last() else {
      return false;
    };
    let Some(caller_path) = self.id_paths.get(caller_id as usize) else {
      return false;
    };
    let rendered = caller_path.render();
    chain.iter().any(|item| item == &rendered)
  }

  fn consume_budget(&mut self, bytes: u64, steps: u64) -> Result<(), ConfigError> {
    self.budget.consume(bytes, steps).map_err(|err| match err {
      | ExpansionError::BytesExceeded | ExpansionError::Exhausted => {
        ConfigError::ExpansionExceeded { limit: self.budget.max_bytes() }
      },
      | ExpansionError::StepsExceeded => ConfigError::ExpansionExceeded { limit: self.budget.max_steps() },
    })
  }
}

fn build_seen_cycle_chain(seen: &[ConfigPath], repeated: &ConfigPath) -> Vec<String> {
  let start = seen.iter().position(|p| p == repeated).unwrap_or(0);
  let mut chain: Vec<String> = seen[start..].iter().map(ConfigPath::render).collect();
  chain.push(repeated.render());
  chain
}

/// Asks the domain what a cycle below the link to `path` means. Every entry of `chain` is numbered
/// by the first entry with the same text, and a path that is not in `chain` gets a number of its own.
fn decide_cycle(optional: bool, path: &ConfigPath, chain: &[String]) -> CycleVerdict {
  let number_of = |text: &str| chain.iter().position(|entry| entry == text).unwrap_or(chain.len());
  let numbered: Vec<usize> = chain.iter().map(|entry| number_of(entry)).collect();
  CycleVerdict::decide(optional, number_of(&path.render()), &numbered)
}

fn should_memoize(slot: &ResolvedSlot, is_final: bool) -> bool {
  let outcome = match slot {
    | ResolvedSlot::Omitted => FieldOutcome::Omitted,
    | ResolvedSlot::Value(v) if v.is_resolved() => FieldOutcome::Resolved,
    | ResolvedSlot::Value(_) => FieldOutcome::Unresolved,
  };
  outcome.is_memoized(is_final)
}

fn estimate_bytes(value: &ConfigValue) -> u64 {
  let mut total: u64 = 0;
  let mut stack = vec![value];
  while let Some(cur) = stack.pop() {
    match cur {
      | ConfigValue::String(s, _) => total = total.saturating_add(s.len().max(1) as u64),
      | ConfigValue::BigInt(n, _) => total = total.saturating_add(n.as_str().len() as u64),
      | ConfigValue::List(items, _) => {
        total = total.saturating_add(8);
        stack.extend(items.iter());
      },
      | ConfigValue::Object(obj) => {
        total = total.saturating_add(8);
        for (k, v) in obj.entries() {
          total = total.saturating_add(k.len() as u64);
          stack.push(v);
        }
      },
      | _ => total = total.saturating_add(8),
    }
  }
  total
}

fn resolved_concat_kind(value: &ConfigValue, other: &ConfigValue) -> ConcatKind {
  match value {
    | ConfigValue::List(..) => ConcatKind::List,
    | ConfigValue::Object(obj)
      if matches!(other, ConfigValue::List(..))
        && obj.entries().keys().any(|k| IndexKey::parse(k.as_bytes()).is_some()) =>
    {
      ConcatKind::IndexedObject
    },
    | ConfigValue::Object(_) => ConcatKind::Object,
    | _ => ConcatKind::Simple,
  }
}

fn value_to_concat_string(value: &ConfigValue) -> String {
  value.scalar_text().unwrap_or_default()
}

fn concat_kind_label(kind: ConcatKind) -> &'static str {
  match kind {
    | ConcatKind::Simple => "string",
    | ConcatKind::List => "list",
    | ConcatKind::Object | ConcatKind::IndexedObject => "object",
  }
}
