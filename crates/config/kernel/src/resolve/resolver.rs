// SPDX-License-Identifier: Apache-2.0

//! Lazy memoized substitution resolver backed by `fraktor-config-domain::resolve`.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec,
  vec::Vec,
};

use fraktor_config_domain::{
  concat::{ConcatDecision, ConcatKind, IndexKey},
  resolve::{ExpansionBudget, ExpansionError, ResolveVerdict, VisitError, VisitStack},
};

use crate::{
  config_error::ConfigError,
  resolve::ResolveOptions,
  value::{indexed_values, ConfigObject, ConfigPath, ConfigValue, Origin, Unresolved},
};

#[derive(Debug, Clone)]
enum ResolvedSlot {
  Value(ConfigValue),
  Omitted,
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
  };
  let mut prefix = Vec::new();
  resolver.resolve_entries(root, &mut prefix)
}

struct Resolver<'a> {
  root: &'a ConfigObject,
  options: ResolveOptions,
  visit_stack: VisitStack,
  budget: ExpansionBudget,
  path_ids: BTreeMap<ConfigPath, u32>,
  id_paths: Vec<ConfigPath>,
  memo: BTreeMap<ConfigPath, ResolvedSlot>,
}

impl Resolver<'_> {
  fn resolve_entries(&mut self, obj: &ConfigObject, prefix: &mut Vec<String>) -> Result<ConfigObject, ConfigError> {
    let mut out = BTreeMap::new();
    for (key, value) in obj.entries() {
      prefix.push(key.clone());
      let path = ConfigPath::from_segments(prefix.clone())?;
      let slot = if let Some(cached) = self.memo.get(&path).cloned() {
        cached
      } else {
        match value {
          | ConfigValue::Object(child) => {
            let resolved_child = self.resolve_entries(child, prefix)?;
            ResolvedSlot::Value(ConfigValue::Object(resolved_child))
          },
          | _ => self.resolve_field(&path, value)?,
        }
      };
      prefix.pop();
      if let ResolvedSlot::Value(resolved) = slot {
        out.insert(key.clone(), resolved);
      }
    }
    Ok(ConfigObject::new(out, obj.origin().clone()))
  }

  fn resolve_field(&mut self, path: &ConfigPath, value: &ConfigValue) -> Result<ResolvedSlot, ConfigError> {
    if value.is_resolved() {
      return Ok(ResolvedSlot::Value(value.clone()));
    }
    let node_id = self.intern_path(path);
    self.push_node(node_id)?;
    let result = self.eval_value(path, value);
    let popped = self.visit_stack.pop();
    debug_assert_eq!(popped, Some(node_id));
    let slot = result?;
    if should_memoize(&slot) {
      self.memo.insert(path.clone(), slot.clone());
    }
    Ok(slot)
  }

  fn eval_value(&mut self, current_path: &ConfigPath, value: &ConfigValue) -> Result<ResolvedSlot, ConfigError> {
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
        let resolved = self.resolve_entries(obj, &mut prefix)?;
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
      if let ResolvedSlot::Value(v) = self.eval_value(current_path, item)? {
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
      | Unresolved::DelayedMerge(layers, _) => self.eval_delayed_merge(current_path, layers),
    }
  }

  fn eval_substitution(
    &mut self,
    target_path: &ConfigPath,
    optional: bool,
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    if let Some(cached) = self.memo.get(target_path).cloned() {
      return self.finish_substitution(cached, target_path, optional, origin);
    }
    let raw_target = self.lookup_raw_target(target_path, origin)?;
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
              return Ok(ResolvedSlot::Omitted);
            }
            return Err(ConfigError::Cycle { chain: self.build_cycle_chain(target_id) });
          },
          | Err(VisitError::DepthExceeded) => {
            return Err(ConfigError::ExpansionExceeded { limit: self.visit_stack.capacity() as u64 });
          },
        }
        let result = self.eval_value(target_path, &raw_val);
        let popped = self.visit_stack.pop();
        debug_assert_eq!(popped, Some(target_id));
        match result {
          | Ok(slot) => {
            if should_memoize(&slot) {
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
        Ok(ResolvedSlot::Value(v))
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

  fn lookup_raw_target(
    &mut self,
    target_path: &ConfigPath,
    origin: &Origin,
  ) -> Result<Option<ConfigValue>, ConfigError> {
    let segs = target_path.segments();
    let mut owned_obj: Option<ConfigObject> = None;
    for (idx, seg) in segs.iter().enumerate() {
      let cur_obj = owned_obj.as_ref().unwrap_or(self.root);
      let Some(entry) = cur_obj.get(seg) else {
        return Ok(None);
      };
      if idx + 1 == segs.len() {
        return Ok(Some(entry.clone()));
      }
      match entry {
        | ConfigValue::Object(child) => {
          owned_obj = Some(child.clone());
        },
        | ConfigValue::Unresolved(_) => {
          let prefix_path = ConfigPath::from_segments(segs[..=idx].to_vec())?;
          match self.eval_substitution(&prefix_path, false, origin)? {
            | ResolvedSlot::Value(ConfigValue::Object(resolved_child)) => {
              owned_obj = Some(resolved_child);
            },
            | _ => return Ok(None),
          }
        },
        | _ => return Ok(None),
      }
    }
    Ok(None)
  }

  fn eval_concat(
    &mut self,
    current_path: &ConfigPath,
    parts: &[ConfigValue],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut resolved_parts = Vec::with_capacity(parts.len());
    let mut has_unresolved = false;
    for part in parts {
      match self.eval_value(current_path, part)? {
        | ResolvedSlot::Omitted => {},
        | ResolvedSlot::Value(v) => {
          if !v.is_resolved() {
            has_unresolved = true;
          }
          resolved_parts.push(v);
        },
      }
    }
    if resolved_parts.is_empty() {
      return Ok(ResolvedSlot::Omitted);
    }
    if has_unresolved {
      return Ok(ResolvedSlot::Value(ConfigValue::Unresolved(Unresolved::Concatenation(
        resolved_parts,
        origin.clone(),
      ))));
    }
    let mut iter = resolved_parts.into_iter();
    let Some(mut acc) = iter.next() else {
      return Ok(ResolvedSlot::Omitted);
    };
    for next in iter {
      acc = self.concat_resolved(current_path, acc, next)?;
    }
    Ok(ResolvedSlot::Value(acc))
  }

  fn concat_resolved(
    &mut self,
    current_path: &ConfigPath,
    left: ConfigValue,
    right: ConfigValue,
  ) -> Result<ConfigValue, ConfigError> {
    let left_kind = resolved_concat_kind(&left, &right);
    let right_kind = resolved_concat_kind(&right, &left);
    match (ConcatDecision::decide(left_kind, right_kind), left, right) {
      | (ConcatDecision::JoinStrings, l, r) => {
        let origin = l.origin().clone();
        let mut text = value_to_concat_string(&l);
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
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut acc: Option<ConfigValue> = None;
    for layer in layers {
      match self.eval_value(current_path, layer)? {
        | ResolvedSlot::Omitted => continue,
        | ResolvedSlot::Value(val) => match acc {
          | None => {
            if !matches!(val, ConfigValue::Object(_)) {
              return Ok(ResolvedSlot::Value(val));
            }
            acc = Some(val);
          },
          | Some(winner) => {
            let merged = winner.with_fallback(&val);
            if !matches!(val, ConfigValue::Object(_)) {
              return Ok(ResolvedSlot::Value(merged));
            }
            acc = Some(merged);
          },
        },
      }
    }
    Ok(acc.map_or(ResolvedSlot::Omitted, ResolvedSlot::Value))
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

fn should_memoize(slot: &ResolvedSlot) -> bool {
  match slot {
    | ResolvedSlot::Omitted => true,
    | ResolvedSlot::Value(v) => v.is_resolved(),
  }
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
  match value {
    | ConfigValue::String(s, _) => s.clone(),
    | ConfigValue::Null(_) => "null".to_string(),
    | ConfigValue::Bool(b, _) => if *b { "true" } else { "false" }.to_string(),
    | ConfigValue::Int(n, _) => n.to_string(),
    | ConfigValue::BigInt(n, _) => n.as_str().to_string(),
    | ConfigValue::Double(d, _) => d.format_json(),
    | _ => String::new(),
  }
}

fn concat_kind_label(kind: ConcatKind) -> &'static str {
  match kind {
    | ConcatKind::Simple => "string",
    | ConcatKind::List => "list",
    | ConcatKind::Object | ConcatKind::IndexedObject => "object",
  }
}
