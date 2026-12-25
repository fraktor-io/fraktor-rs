// SPDX-License-Identifier: Apache-2.0

//! Lazy memoized substitution resolver backed by `fraktor-config-domain::resolve`.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::mem;

use fraktor_config_domain::{
  concat::{ConcatDecision, ConcatKind, IndexKey},
  merge::ValueKind,
  resolve::{ExpansionBudget, ExpansionError, ResolveVerdict, StackWindow, VisitError, VisitStack},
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
}

/// What a self-reference may read while a layer of the merge stack at some path is evaluated.
#[derive(Debug, Clone)]
enum SelfRefWindow {
  /// The layer is a substitution or a concatenation, so a self-reference reads the layers below it.
  Below(Vec<ConfigValue>),
  /// The layer is an array or an object. It never looks backward, so a self-reference is a cycle.
  Container,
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
    self_ref_windows: Vec::new(),
    container_floor: 0,
    cycle_broken: false,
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
  self_ref_windows: Vec<(ConfigPath, SelfRefWindow)>,
  /// Number of windows that were active when the innermost array or object was entered. A child path
  /// such as `${a.b}` looks backward only in the later windows, whose definition it is a direct part
  /// of. In the earlier ones it looks forward, and backward only to break a cycle.
  container_floor: usize,
  cycle_broken: bool,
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
    self.in_container(|resolver| match value {
      | ConfigValue::Object(child) => {
        let resolved_child = resolver.resolve_entries(child, prefix, use_memo)?;
        Ok(ResolvedSlot::Value(ConfigValue::Object(resolved_child)))
      },
      | _ => resolver.resolve_field(path, value, use_memo),
    })
  }

  /// Runs `resolve` on the content of an array or an object.
  fn in_container<T>(&mut self, resolve: impl FnOnce(&mut Self) -> T) -> T {
    let outer = mem::replace(&mut self.container_floor, self.self_ref_windows.len());
    let result = resolve(self);
    self.container_floor = outer;
    result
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
    let popped = self.visit_stack.pop();
    debug_assert_eq!(popped, Some(node_id));
    let slot = result?;
    if use_memo && should_memoize(&slot) {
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
      let slot = self.in_container(|resolver| resolver.eval_value(current_path, item, false))?;
      if let ResolvedSlot::Value(v) = slot {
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
    match self.exact_window_for(target_path).cloned() {
      | Some(SelfRefWindow::Below(below)) => {
        return self.eval_exact_windowed_substitution(target_path, &below, optional, origin);
      },
      | Some(SelfRefWindow::Container) => {
        return self.eval_exact_windowed_substitution(target_path, &[], optional, origin);
      },
      | None => {},
    }
    let allow_memo = self.self_ref_windows.is_empty();
    if allow_memo {
      if let Some(cached) = self.memo.get(target_path).cloned() {
        return self.finish_substitution(cached, target_path, optional, origin);
      }
    }
    let (raw_target, from_window) = self.lookup_target(target_path, origin)?;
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
              self.cycle_broken = true;
              return Ok(ResolvedSlot::Omitted);
            }
            return Err(ConfigError::Cycle { chain: self.build_cycle_chain(target_id) });
          },
          | Err(VisitError::DepthExceeded) => {
            return Err(ConfigError::ExpansionExceeded { limit: self.depth_limit() });
          },
        }
        let prev_cycle_broken = mem::replace(&mut self.cycle_broken, false);
        let result = if from_window {
          self.in_container(|resolver| resolver.eval_value(target_path, &raw_val, allow_memo))
        } else {
          self.eval_value(target_path, &raw_val, allow_memo)
        };
        let broke_here = self.cycle_broken;
        self.cycle_broken = prev_cycle_broken || broke_here;
        let popped = self.visit_stack.pop();
        debug_assert_eq!(popped, Some(target_id));
        match result {
          | Ok(slot) => {
            if allow_memo && !broke_here && should_memoize(&slot) {
              self.memo.insert(target_path.clone(), slot.clone());
            }
            self.finish_substitution(slot, target_path, optional, origin)
          },
          | Err(ConfigError::Cycle { chain }) if optional && self.caller_in_chain(&chain) => {
            self.cycle_broken = true;
            Ok(ResolvedSlot::Omitted)
          },
          | Err(err) => Err(err),
        }
      },
    }
  }

  /// Returns the unresolved value at `target_path`, and whether it comes from a layer below a
  /// definition that is being evaluated. A path that is merely absent or hidden in the merged value
  /// is not looked up in the lower layers again.
  fn lookup_target(
    &mut self,
    target_path: &ConfigPath,
    origin: &Origin,
  ) -> Result<(Option<ConfigValue>, bool), ConfigError> {
    if let Some(below) = self.lookup_below_definition(target_path, origin, &mut Vec::new())? {
      return Ok((Some(below), true));
    }
    match self.lookup_raw_target(target_path, origin) {
      | Ok(found) => Ok((found, false)),
      | Err(ConfigError::Cycle { .. }) => {
        Ok((self.lookup_in_prefix_window(target_path, 0, origin, &mut Vec::new())?, true))
      },
      | Err(err) => Err(err),
    }
  }

  fn exact_window_for(&self, target_path: &ConfigPath) -> Option<&SelfRefWindow> {
    self.self_ref_windows.iter().rev().find(|(win_path, _)| win_path == target_path).map(|(_, window)| window)
  }

  fn layers_below(&self, target_path: &ConfigPath) -> Option<Vec<ConfigValue>> {
    match self.exact_window_for(target_path) {
      | Some(SelfRefWindow::Below(below)) => Some(below.clone()),
      | Some(SelfRefWindow::Container) | None => None,
    }
  }

  /// Looks up a child path such as `${a.b}` below the definition of `a` that the substitution is a
  /// direct part of.
  fn lookup_below_definition(
    &mut self,
    target_path: &ConfigPath,
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<Option<ConfigValue>, ConfigError> {
    self.lookup_in_prefix_window(target_path, self.container_floor, origin, seen_subs)
  }

  /// Looks up `target_path` in the innermost window of one of its parents, leaving out the
  /// outermost `skipped` windows.
  fn lookup_in_prefix_window(
    &mut self,
    target_path: &ConfigPath,
    skipped: usize,
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<Option<ConfigValue>, ConfigError> {
    let Some((win_path, SelfRefWindow::Below(below))) = self
      .self_ref_windows
      .iter()
      .skip(skipped)
      .rev()
      .find(|(win_path, _)| target_path.len() > win_path.len() && target_path.starts_with(win_path))
      .cloned()
    else {
      return Ok(None);
    };
    let rem = &target_path.segments()[win_path.len()..];
    match self.extract_from_layers(Some(&win_path), &below, rem, origin, seen_subs)? {
      | ExtractOutcome::Found(val) => Ok(Some(val)),
      | ExtractOutcome::MissingInObject | ExtractOutcome::HiddenByNonObject => Ok(None),
    }
  }

  fn eval_exact_windowed_substitution(
    &mut self,
    target_path: &ConfigPath,
    below: &[ConfigValue],
    optional: bool,
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    if below.is_empty() {
      return if optional {
        Ok(ResolvedSlot::Omitted)
      } else {
        Err(ConfigError::Cycle { chain: build_self_cycle_chain(target_path) })
      };
    }
    let slot = self.eval_delayed_merge(target_path, below, origin)?;
    self.finish_substitution(slot, target_path, optional, origin)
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

  fn lookup_raw_target(
    &mut self,
    target_path: &ConfigPath,
    origin: &Origin,
  ) -> Result<Option<ConfigValue>, ConfigError> {
    let mut seen_subs = Vec::new();
    self.lookup_raw_with_seen(target_path, origin, &mut seen_subs)
  }

  fn lookup_raw_with_seen(
    &mut self,
    target_path: &ConfigPath,
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<Option<ConfigValue>, ConfigError> {
    if let Some(below) = self.layers_below(target_path) {
      return Ok(if below.is_empty() {
        None
      } else {
        Some(ConfigValue::Unresolved(Unresolved::DelayedMerge(below, origin.clone())))
      });
    }
    let segs = target_path.segments();
    let Some(first) = segs.first() else {
      return Ok(None);
    };
    let Some(entry) = self.root.get(first).cloned() else {
      return Ok(None);
    };
    if segs.len() == 1 {
      return Ok(Some(entry));
    }
    let root_first = ConfigPath::from_segments(vec![first.clone()])?;
    match self.extract_path(Some(&root_first), &entry, &segs[1..], origin, seen_subs)? {
      | ExtractOutcome::Found(val) => Ok(Some(val)),
      | ExtractOutcome::MissingInObject | ExtractOutcome::HiddenByNonObject => Ok(None),
    }
  }

  fn extract_path(
    &mut self,
    current_path: Option<&ConfigPath>,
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
        | Some(child) => {
          let next_path = match current_path {
            | Some(base) => {
              let mut next_segs = base.segments().to_vec();
              next_segs.push(segs[0].clone());
              Some(ConfigPath::from_segments(next_segs)?)
            },
            | None => None,
          };
          self.in_container(|resolver| resolver.extract_path(next_path.as_ref(), child, &segs[1..], origin, seen_subs))
        },
        | None => {
          if obj.value_kind() == ValueKind::ClosedObject {
            Ok(ExtractOutcome::HiddenByNonObject)
          } else {
            Ok(ExtractOutcome::MissingInObject)
          }
        },
      },
      | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => {
        self.extract_from_layers(current_path, layers, segs, origin, seen_subs)
      },
      | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => {
        if parts.iter().any(|p| !matches!(p.value(), ConfigValue::Object(_) | ConfigValue::Unresolved(_))) {
          return Ok(ExtractOutcome::HiddenByNonObject);
        }
        let rev_layers: Vec<ConfigValue> = parts.iter().rev().map(|p| p.value().clone()).collect();
        self.extract_from_layers(None, &rev_layers, segs, origin, seen_subs)
      },
      | ConfigValue::Unresolved(Unresolved::Substitution { path: sub_path, optional: sub_opt, origin: sub_origin }) => {
        self.extract_from_substitution(sub_path, *sub_opt, sub_origin, segs, origin, seen_subs)
      },
      | _ => Ok(ExtractOutcome::HiddenByNonObject),
    }
  }

  fn extract_from_layers(
    &mut self,
    current_path: Option<&ConfigPath>,
    layers: &[ConfigValue],
    segs: &[String],
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let mut acc: Option<ConfigValue> = None;
    for (index, layer) in layers.iter().enumerate() {
      let pushed_window = if let Some(path) = current_path {
        if self.self_ref_windows.len() >= self.options.max_depth() {
          return Err(ConfigError::ExpansionExceeded { limit: self.options.max_depth() as u64 });
        }
        let window = StackWindow::below(layers.len(), index);
        let below = SelfRefWindow::Below(layers[window.start()..window.end()].to_vec());
        self.self_ref_windows.push((path.clone(), below));
        true
      } else {
        false
      };
      let outcome = self.extract_path(current_path, layer, segs, origin, seen_subs);
      if pushed_window {
        self.self_ref_windows.pop();
      }
      match outcome? {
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
    if let Some(raw_sub) = self.lookup_below_definition(sub_path, sub_origin, seen_subs)? {
      return self.in_container(|resolver| resolver.extract_from_target(sub_path, raw_sub, segs, origin, seen_subs));
    }
    let in_window = self.layers_below(sub_path).is_some();
    if !in_window && seen_subs.contains(sub_path) {
      if sub_opt {
        return Ok(ExtractOutcome::MissingInObject);
      }
      return Err(ConfigError::Cycle { chain: build_seen_cycle_chain(seen_subs, sub_path) });
    }
    if seen_subs.len() >= self.options.max_depth() {
      return Err(ConfigError::ExpansionExceeded { limit: self.options.max_depth() as u64 });
    }
    seen_subs.push(sub_path.clone());
    let sub_target = self.lookup_raw_with_seen(sub_path, sub_origin, seen_subs);
    let popped = seen_subs.pop();
    debug_assert_eq!(popped.as_ref(), Some(sub_path));
    match sub_target? {
      | None => {
        if sub_opt {
          Ok(ExtractOutcome::MissingInObject)
        } else if self.options.allow_unresolved() {
          let mut combined = sub_path.segments().to_vec();
          combined.extend_from_slice(segs);
          let combined_path = ConfigPath::from_segments(combined)?;
          Ok(ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::Substitution {
            path: combined_path,
            optional: false,
            origin: sub_origin.clone(),
          })))
        } else {
          Err(ConfigError::UnresolvedSubstitution { origin: sub_origin.clone(), path: sub_path.render() })
        }
      },
      | Some(raw_sub) => self.extract_from_target(sub_path, raw_sub, segs, origin, seen_subs),
    }
  }

  fn extract_from_target(
    &mut self,
    sub_path: &ConfigPath,
    raw_sub: ConfigValue,
    segs: &[String],
    origin: &Origin,
    seen_subs: &mut Vec<ConfigPath>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let reopened = match raw_sub {
      | ConfigValue::Object(obj) => ConfigValue::Object(obj.reopened()),
      | other => other,
    };
    seen_subs.push(sub_path.clone());
    let outcome = self.extract_path(Some(sub_path), &reopened, segs, origin, seen_subs);
    let popped = seen_subs.pop();
    debug_assert_eq!(popped.as_ref(), Some(sub_path));
    outcome
  }

  fn eval_concat(
    &mut self,
    current_path: &ConfigPath,
    parts: &[ConcatPart],
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut slots = Vec::with_capacity(parts.len());
    for part in parts {
      let slot = match part.value() {
        | ConfigValue::Object(_) => ResolvedSlot::Value(part.value().clone()),
        | other => self.eval_value(current_path, other, false)?,
      };
      slots.push((part, slot));
    }
    if slots.iter().any(|(_, slot)| matches!(slot, ResolvedSlot::Value(ConfigValue::Unresolved(_)))) {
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
      | Some(value) => {
        let joined = self.join_gap(&gap, value, false)?;
        if joined.is_resolved() {
          Ok(ResolvedSlot::Value(joined))
        } else {
          self.eval_value(current_path, &joined, false)
        }
      },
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
      let window = StackWindow::below(layers.len(), index);
      let below = layers[window.start()..window.end()].to_vec();
      let ResolvedSlot::Value(value) = self.eval_merge_layer(current_path, layer, below, winner.as_ref())? else {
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

  fn eval_merge_layer(
    &mut self,
    current_path: &ConfigPath,
    layer: &ConfigValue,
    below: Vec<ConfigValue>,
    shadow_mask: Option<&ConfigValue>,
  ) -> Result<ResolvedSlot, ConfigError> {
    let is_container = matches!(layer, ConfigValue::List(..) | ConfigValue::Object(_));
    if is_container && self.exact_window_for(current_path).is_none() {
      // The path of this layer is an active node, so a self-reference inside it is found as a cycle.
      return self.eval_layer_value(current_path, layer, shadow_mask);
    }
    if self.self_ref_windows.len() >= self.options.max_depth() {
      return Err(ConfigError::ExpansionExceeded { limit: self.options.max_depth() as u64 });
    }
    let restarts_visits = !is_container && !below.is_empty();
    let window = if is_container { SelfRefWindow::Container } else { SelfRefWindow::Below(below) };
    self.self_ref_windows.push((current_path.clone(), window));
    let saved_stack = if restarts_visits {
      // The layers below may visit the active nodes again, so cycle detection starts anew. The
      // suspended nodes still count toward the depth.
      let remaining = self.visit_stack.capacity().saturating_sub(self.visit_stack.len());
      Some(mem::replace(&mut self.visit_stack, VisitStack::new(remaining)))
    } else {
      None
    };
    let result = self.eval_layer_value(current_path, layer, shadow_mask);
    if let Some(prev) = saved_stack {
      self.visit_stack = prev;
    }
    self.self_ref_windows.pop();
    result
  }

  fn eval_layer_value(
    &mut self,
    current_path: &ConfigPath,
    layer: &ConfigValue,
    shadow_mask: Option<&ConfigValue>,
  ) -> Result<ResolvedSlot, ConfigError> {
    match (layer, shadow_mask) {
      | (ConfigValue::Object(layer_obj), Some(ConfigValue::Object(mask_obj))) => {
        let mut prefix = current_path.segments().to_vec();
        self
          .resolve_entries_masked(layer_obj, mask_obj, &mut prefix)
          .map(|obj| ResolvedSlot::Value(ConfigValue::Object(obj)))
      },
      | _ => self.eval_value(current_path, layer, false),
    }
  }

  fn resolve_entries_masked(
    &mut self,
    obj: &ConfigObject,
    mask: &ConfigObject,
    prefix: &mut Vec<String>,
  ) -> Result<ConfigObject, ConfigError> {
    let mut out = BTreeMap::new();
    for (key, value) in obj.entries() {
      if let Some(mask_val) = mask.get(key) {
        if mask_val.value_kind() != ValueKind::Object {
          continue;
        }
        if let (ConfigValue::Object(child), ConfigValue::Object(mask_child)) = (value, mask_val) {
          prefix.push(key.clone());
          let resolved_child = self.resolve_entries_masked(child, mask_child, prefix)?;
          prefix.pop();
          out.insert(key.clone(), ConfigValue::Object(resolved_child));
          continue;
        }
      }
      prefix.push(key.clone());
      let path = ConfigPath::from_segments(prefix.clone())?;
      let slot = self.resolve_entry_value(&path, value, prefix, false)?;
      prefix.pop();
      if let ResolvedSlot::Value(resolved) = slot {
        out.insert(key.clone(), resolved);
      }
    }
    Ok(obj.with_entries(out))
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
      | VisitError::DepthExceeded => ConfigError::ExpansionExceeded { limit: self.depth_limit() },
    })
  }

  fn depth_limit(&self) -> u64 {
    self.options.max_depth().min(VisitStack::MAX_CAPACITY) as u64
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

fn build_self_cycle_chain(target_path: &ConfigPath) -> Vec<String> {
  let rendered = target_path.render();
  vec![rendered.clone(), rendered]
}

fn build_seen_cycle_chain(seen: &[ConfigPath], repeated: &ConfigPath) -> Vec<String> {
  let start = seen.iter().position(|p| p == repeated).unwrap_or(0);
  let mut chain: Vec<String> = seen[start..].iter().map(ConfigPath::render).collect();
  chain.push(repeated.render());
  chain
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
