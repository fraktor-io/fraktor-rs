// SPDX-License-Identifier: Apache-2.0

//! Lazy memoized substitution resolver backed by `fraktor-config-domain::resolve`.

use alloc::{
  borrow::Cow,
  boxed::Box,
  collections::BTreeMap,
  string::{String, ToString},
  vec,
  vec::Vec,
};

use core::mem::replace;

use fraktor_config_domain::{
  concat::{ConcatDecision, ConcatKind},
  merge::ValueKind,
  resolve::{
    AroundLayer, CopyForm, CycleCut, CycleVerdict, ExpansionBudget, ExpansionError, LookupVisibility, ObjectCarriers,
    PathWalk, ReferenceChain, ResolveVerdict, StackExhaustion, StackScope, StackWindow, VisitError, VisitStack,
  },
};

use crate::{
  config_error::ConfigError,
  resolve::{resolved_slot::ResolvedSlot, ResolveOptions},
  value::{indexed_values, ConcatPart, ConfigObject, ConfigPath, ConfigValue, Origin, Unresolved},
};

/// A merge layer that is being evaluated.
struct ActiveLayer {
  field: Vec<String>,
  /// The layers of `field` below this one.
  below: Vec<ConfigValue>,
  /// Whether a reference to `field` reads `below`. A reference inside a list or an object looks at the final value
  /// (`HOCON.md:684-689`).
  looks_back: bool,
  /// The layers around this one that can still add something to `below`.
  scope: StackScope,
}

/// A path together with the layers that are left to a reference to it, which looks back when they are not `None`. The
/// same path with fewer layers left is another visit and closes no cycle.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Visit {
  path: ConfigPath,
  layers_left: Option<LayersLeft>,
}

/// A substitution that a lookup follows, together with what is left of the path behind it. Another child of the same
/// target is another link and closes no cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Link {
  visit: Visit,
  rest: Vec<String>,
}

/// The object at `path` whose entries are being evaluated.
#[derive(Debug, Clone)]
struct EnteredObject {
  path: Vec<String>,
  carriers: ObjectCarriers,
}

/// The number of segments of the field that looks back, and the number of its layers below the current one.
type LayersLeft = (usize, usize);

#[derive(Debug, Clone)]
enum ExtractOutcome {
  /// A value, and the merge stacks around it that have nothing left to add to it.
  Found(ConfigValue, Vec<StackExhaustion>),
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
    visit_ids: BTreeMap::new(),
    id_paths: Vec::new(),
    memo: BTreeMap::new(),
    active_layers: Vec::new(),
    walks: Vec::new(),
    walk_cut: CycleCut::new(),
    entered: Vec::new(),
    carriers: ObjectCarriers::new(),
    scope: StackScope::document(),
    chain: ReferenceChain::new(),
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
  visit_ids: BTreeMap<Visit, u32>,
  id_paths: Vec<ConfigPath>,
  memo: BTreeMap<ConfigPath, ResolvedSlot>,
  active_layers: Vec<ActiveLayer>,
  /// The lookups that are under way, the outermost first.
  walks: Vec<PathWalk>,
  /// The layers of the outermost lookup from which it looked back. What it found above one of them holds only there.
  walk_cut: CycleCut,
  /// The objects around the entry that is being evaluated, the outermost first.
  entered: Vec<EnteredObject>,
  /// The layers that the innermost list or object is the value of.
  carriers: ObjectCarriers,
  /// The layers of the current reading of the document.
  scope: StackScope,
  /// The chain of references that led to the value being read.
  chain: ReferenceChain,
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
      let slot = match self.memo.get(&path).cloned() {
        | Some(cached)
          if !self.is_evaluated_inside(&path)
            && (use_memo || self.visibility(path.segments(), self.chain.start()).reads_final_value()) =>
        {
          cached
        },
        | _ => self.resolve_entry_value(&path, value, prefix, use_memo)?,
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
    let node_id = self.intern(path, None);
    if self.visit_stack.contains(node_id) {
      // Re-entering the field while resolving its parent reads the field's own lower layers.
      if let Some(place) = self.visibility(path.segments(), self.chain.reentry_start()).looks_back_from() {
        let below = self.layers_below(place, &mut Vec::new())?;
        return match self.eval_delayed_merge(path, &below, value.origin())? {
          | ResolvedSlot::Omitted => Err(ConfigError::Cycle { chain: self.build_cycle_chain(node_id) }),
          | slot => Ok(slot),
        };
      }
    }
    self.push_node(node_id)?;
    let result = self.eval_entry(path, value, use_memo, false);
    let is_final = self.pop_node(node_id);
    let slot = result?;
    if use_memo && slot.is_memoized(is_final) {
      self.memo.insert(path.clone(), slot.clone());
    }
    Ok(slot)
  }

  /// Evaluates the value at `path`. When an object around it is the value of other fields as well, `a = ${b}`, the
  /// entry of `b` is also an entry of `a`, and a reference to that entry of `a` reads the layers below it.
  /// `is_looked_up` tells a value that a lookup found from one that stands in the layer that is being evaluated.
  fn eval_entry(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
    is_looked_up: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    let depth = self.active_layers.len();
    let result = match self.push_entry_layers(path, is_looked_up) {
      | Ok(()) if self.active_layers.len() > depth => self.eval_carried_entry(path, value, use_memo),
      | Ok(()) => self.eval_value(path, value, use_memo),
      | Err(err) => Err(err),
    };
    self.active_layers.truncate(depth);
    result
  }

  /// Evaluates an entry below the layers of the fields that it is the value of, as if they referred to it.
  fn eval_carried_entry(
    &mut self,
    path: &ConfigPath,
    value: &ConfigValue,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    let place = self.visibility(path.segments(), self.chain.start()).looks_back_from();
    let visit = self.intern(path, self.layers_left(place));
    let chain = self.chain.follow(self.active_layers.len());
    if place.is_none() || self.visit_stack.contains(visit) {
      return self.in_chain(chain, |resolver| resolver.eval_value(path, value, use_memo));
    }
    self.push_node(visit)?;
    let result = self.in_chain(chain, |resolver| resolver.eval_value(path, value, use_memo));
    self.pop_node(visit);
    result
  }

  /// Adds a layer for the entry at `path` of every field that the innermost object around it is the value of.
  fn push_entry_layers(&mut self, path: &ConfigPath, is_looked_up: bool) -> Result<(), ConfigError> {
    let is_around =
      |object: &&EnteredObject| path.len() > object.path.len() && path.segments().starts_with(&object.path);
    let Some(object) = self.entered.iter().rev().find(is_around).cloned() else {
      return Ok(());
    };
    let depth = self.active_layers.len();
    for place in 0..depth {
      let layer = &self.active_layers[place];
      let is_innermost = self.active_layers[place + 1..depth].iter().all(|inner| inner.field != layer.field);
      let has_below = is_looked_up && layer.field == object.path;
      if !object.carriers.carries_entry(place, layer.looks_back, is_innermost, has_below) {
        continue;
      }
      let field = [&layer.field, &path.segments()[object.path.len()..]].concat();
      let below = self.entry_below(place, &field);
      if !below.is_empty() {
        self.reserve_layer()?;
        self.active_layers.push(ActiveLayer { field, below, looks_back: true, scope: self.scope });
      }
    }
    Ok(())
  }

  /// The layers of the entry `field` in what stands below the layer at `place`. A failure shows once that layer is
  /// evaluated itself.
  fn entry_below(&mut self, place: usize, field: &[String]) -> Vec<ConfigValue> {
    let layer = &self.active_layers[place];
    let (depth, below) = (layer.field.len(), layer.below.clone());
    match self.in_walk(|resolver| resolver.extract_from_layers(&below, field, depth, &mut Vec::new())) {
      | Ok(ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)), _)) => layers,
      | Ok(ExtractOutcome::Found(only, _)) => vec![only],
      | _ => Vec::new(),
    }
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
      | ConfigValue::List(items, origin) => {
        let carriers = self.carriers.enter(self.active_layers.len());
        let around = replace(&mut self.carriers, carriers);
        let list = self.in_chain(self.chain.enter_list(), |resolver| resolver.eval_list(current_path, items, origin));
        self.carriers = around;
        list
      },
      | ConfigValue::Object(obj) => self.eval_object(current_path, obj, use_memo),
      | ConfigValue::Unresolved(unresolved) => self.eval_unresolved(current_path, unresolved),
    }
  }

  fn eval_object(
    &mut self,
    current_path: &ConfigPath,
    obj: &ConfigObject,
    use_memo: bool,
  ) -> Result<ResolvedSlot, ConfigError> {
    let mut prefix = current_path.segments().to_vec();
    let depth = self.active_layers.len();
    let carriers = self.carriers.enter(depth);
    let around = replace(&mut self.carriers, carriers);
    self.entered.push(EnteredObject { path: prefix.clone(), carriers });
    let resolved =
      self.in_chain(self.chain.enter_object(depth), |resolver| resolver.resolve_entries(obj, &mut prefix, use_memo));
    self.entered.pop();
    self.carriers = around;
    resolved.map(|entries| ResolvedSlot::Value(ConfigValue::Object(entries)))
  }

  /// Runs `read` at `chain`, and goes back to the current one after it.
  fn in_chain<T>(&mut self, chain: ReferenceChain, read: impl FnOnce(&mut Self) -> T) -> T {
    let outer = self.chain;
    self.chain = chain;
    let result = read(self);
    self.chain = outer;
    result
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
      | Unresolved::Copied { field, value } => self.eval_copied(field, value),
    }
  }

  /// Evaluates a value that was copied from `field` in that field.
  fn eval_copied(&mut self, field: &ConfigPath, value: &ConfigValue) -> Result<ResolvedSlot, ConfigError> {
    let node_id = self.intern(field, None);
    let is_entered = !self.visit_stack.contains(node_id);
    if is_entered {
      self.push_node(node_id)?;
    }
    let depth = self.active_layers.len();
    let result = self.in_chain(self.chain.follow(depth), |resolver| {
      resolver.in_scope(StackScope::copied(depth), |resolver| {
        resolver.eval_delayed_merge(field, value.merge_layers(), value.origin())
      })
    });
    if is_entered {
      self.pop_node(node_id);
    }
    self.finish_substitution(result?, field, true, value.origin())
  }

  fn eval_substitution(
    &mut self,
    target_path: &ConfigPath,
    optional: bool,
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let visibility = self.visibility(target_path.segments(), self.chain.start());
    let place = visibility.looks_back_from();
    // An object around a field that is being evaluated holds what stands below the current layer of that field.
    let narrowed = place.or(visibility.active_layer_inside());
    let is_final = narrowed.is_none();
    let field_id = self.intern(target_path, None);
    // A field that is evaluated once more, in another field that has it as well, does not read a final value that it
    // is part of (`HOCON.md:684-694`).
    if is_final && !self.is_evaluated_inside(target_path) {
      if let Some(cached) = self.memo.get(target_path).cloned() {
        return self.finish_substitution(cached, target_path, optional, origin);
      }
    }
    let raw_target = match self.lookup_raw(target_path.segments(), &mut Vec::new())? {
      | ExtractOutcome::Found(value, _) => Some(value),
      | ExtractOutcome::MissingInObject | ExtractOutcome::HiddenByNonObject => None,
      | ExtractOutcome::Unresolvable => return self.unresolved_or_err(target_path, optional, origin),
    };
    // The field that is being evaluated is entered once more below its current layer. Each time fewer layers are left.
    let is_entered_again = place.is_some_and(|place| self.active_layers[place].field == target_path.segments())
      && self.visit_stack.contains(field_id);
    let target_id = if is_entered_again { field_id } else { self.intern(target_path, self.layers_left(narrowed)) };
    let Some(raw_target) = raw_target else {
      return self.finish_missing(target_id, is_entered_again, optional, origin);
    };
    if !is_entered_again {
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
    }
    let chain = self.chain.follow(self.active_layers.len());
    let result = self.in_chain(chain, |resolver| {
      if is_final {
        resolver.eval_entry(target_path, &raw_target, true, true)
      } else {
        resolver.eval_value(target_path, &raw_target, false)
      }
    });
    if is_entered_again {
      return match result? {
        | ResolvedSlot::Omitted => self.finish_missing(target_id, true, optional, origin),
        | slot => self.finish_substitution(slot, target_path, optional, origin),
      };
    }
    let is_settled = self.pop_node(target_id);
    match result {
      | Ok(slot) => {
        if is_final && slot.is_memoized(is_settled) {
          self.memo.insert(target_path.clone(), slot.clone());
        }
        self.finish_substitution(slot, target_path, optional, origin)
      },
      | Err(ConfigError::Cycle { chain }) if optional && self.caller_in_chain(&chain) => Ok(ResolvedSlot::Omitted),
      | Err(err) => Err(err),
    }
  }

  /// Whether the field at `path`, or one inside it, is being evaluated.
  fn is_evaluated_inside(&self, path: &ConfigPath) -> bool {
    let visits = self.visit_stack.as_slice().iter();
    visits.filter_map(|&id| self.id_paths.get(id as usize)).any(|visit| visit.segments().starts_with(path.segments()))
  }

  fn visibility(&self, path: &[String], chain_start: usize) -> LookupVisibility {
    let mut visibility = LookupVisibility::new(chain_start);
    for (place, layer) in self.active_layers.iter().enumerate() {
      if self.walks.iter().any(|walk| walk.has_left(place)) {
        continue;
      }
      visibility.observe(place, path.starts_with(&layer.field), layer.field.starts_with(path), layer.looks_back);
    }
    visibility
  }

  fn layers_left(&self, place: Option<usize>) -> Option<LayersLeft> {
    place.map(|place| &self.active_layers[place]).map(|layer| (layer.field.len(), layer.below.len()))
  }

  /// What a reference reads that looks back from the layer at `place`: the lower layers of the field, and below
  /// them what the lower layers of the objects around it have there.
  fn layers_below(&mut self, place: usize, seen_links: &mut Vec<Link>) -> Result<Vec<ConfigValue>, ConfigError> {
    let field = self.active_layers[place].field.clone();
    let mut layers = self.active_layers[place].below.clone();
    let scope = self.active_layers[place].scope;
    for outer in (0..place).rev() {
      let around = &self.active_layers[outer];
      match scope.around(outer, field.starts_with(&around.field), around.looks_back, !layers.is_empty()) {
        | AroundLayer::Skipped => continue,
        | AroundLayer::Ends => break,
        | AroundLayer::Adds => {},
      }
      let (depth, below) = (around.field.len(), around.below.clone());
      let outcome = self.in_walk(|resolver| resolver.extract_from_layers(&below, &field, depth, seen_links))?;
      if let ExtractOutcome::Found(value, _) = outcome {
        layers.push(value);
      }
    }
    Ok(layers)
  }

  /// A reference whose target has no value. When the target is being evaluated, the reference closes a cycle that
  /// looking back did not break (`HOCON.md:849-853`).
  fn finish_missing(
    &mut self,
    target_id: u32,
    closes_cycle: bool,
    optional: bool,
    origin: &Origin,
  ) -> Result<ResolvedSlot, ConfigError> {
    let target_path = self.id_paths[target_id as usize].clone();
    if closes_cycle {
      if !optional && !self.options.allow_unresolved() {
        return Err(ConfigError::Cycle { chain: self.build_cycle_chain(target_id) });
      }
      self.cut(target_id);
    }
    self.finish_substitution(ResolvedSlot::Omitted, &target_path, optional, origin)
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
        self.consume_budget(v.estimated_bytes(), 0)?;
        let copy = match v {
          | ConfigValue::Object(obj) => ConfigValue::Object(obj.reopened()),
          | other => other,
        };
        // A partial resolve leaves layers behind that are evaluated later.
        if self.options.allow_unresolved() {
          return copy.copied_from(&mut target_path.segments().to_vec()).map(ResolvedSlot::Value);
        }
        Ok(ResolvedSlot::Value(copy))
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

  /// Looks up the raw value. Only a self-reference in this substitution chain reads below an active layer.
  fn lookup_raw(&mut self, path: &[String], seen_links: &mut Vec<Link>) -> Result<ExtractOutcome, ConfigError> {
    if let Some(place) = self.visibility(path, self.chain.start()).looks_back_from() {
      if self.walks.first().is_some_and(|walk| walk.owns(place)) {
        self.walk_cut.cut(place);
      }
      let depth = self.active_layers[place].field.len();
      let below = self.layers_below(place, seen_links)?;
      if !below.is_empty() {
        self.reserve_layer()?;
      }
      return self.in_walk(|resolver| resolver.extract_from_layers(&below, path, depth, seen_links));
    }
    let Some(entry) = path.first().and_then(|first| self.root.get(first)).cloned() else {
      return Ok(ExtractOutcome::MissingInObject);
    };
    match self.in_walk(|resolver| resolver.extract_path(&entry, path, 1, seen_links))? {
      | ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::Copied { field, value }), exhausted) => {
        self.enter_copy_again(field, value, exhausted, seen_links)
      },
      | outcome => Ok(outcome),
    }
  }

  /// A lookup that leads back to the field that is being evaluated reads the layers below the current one.
  fn enter_copy_again(
    &mut self,
    field: ConfigPath,
    value: Box<ConfigValue>,
    exhausted: Vec<StackExhaustion>,
    seen_links: &mut Vec<Link>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let place = self.visibility(field.segments(), self.chain.start()).looks_back_from();
    let Some(place) = place.filter(|&place| self.active_layers[place].field == field.segments()) else {
      return Ok(ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::Copied { field, value }), exhausted));
    };
    let below = self.layers_below(place, seen_links)?;
    if below.is_empty() {
      return Ok(ExtractOutcome::MissingInObject);
    }
    let value = Box::new(ConfigValue::Unresolved(Unresolved::DelayedMerge(below, value.origin().clone())));
    Ok(ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::Copied { field, value }), exhausted))
  }

  /// Runs `read` as a walk of its own.
  fn in_walk<T>(&mut self, read: impl FnOnce(&mut Self) -> T) -> T {
    let depth = self.active_layers.len();
    self.walks.push(PathWalk::new(depth));
    let result = self.in_scope(self.scope.walk(depth), read);
    self.walks.pop();
    result
  }

  /// Runs `read` in `scope`, and goes back to the current one after it.
  fn in_scope<T>(&mut self, scope: StackScope, read: impl FnOnce(&mut Self) -> T) -> T {
    let around = replace(&mut self.scope, scope);
    let result = read(self);
    self.scope = around;
    result
  }

  /// Runs `read` after the current walk has gone on into a child.
  fn in_child<T>(&mut self, read: impl FnOnce(&mut Self) -> T) -> T {
    let depth = self.active_layers.len();
    let Some(walk) = self.walks.last_mut() else {
      return read(self);
    };
    let around = replace(walk, walk.enter_child(depth));
    let result = read(self);
    if let Some(walk) = self.walks.last_mut() {
      *walk = around;
    }
    result
  }

  /// Follows `path` in `value`, which stands at the first `depth` segments of it.
  fn extract_path(
    &mut self,
    value: &ConfigValue,
    path: &[String],
    depth: usize,
    seen_links: &mut Vec<Link>,
  ) -> Result<ExtractOutcome, ConfigError> {
    self.consume_budget(0, 1)?;
    let Some(key) = path.get(depth) else {
      return Ok(ExtractOutcome::Found(value.clone(), Vec::new()));
    };
    match value {
      | ConfigValue::Object(obj) => match obj.get(key) {
        | Some(child) => self.in_child(|resolver| resolver.extract_path(child, path, depth + 1, seen_links)),
        | None => {
          if obj.value_kind() == ValueKind::ClosedObject {
            Ok(ExtractOutcome::HiddenByNonObject)
          } else {
            Ok(ExtractOutcome::MissingInObject)
          }
        },
      },
      | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => {
        self.extract_from_layers(layers, path, depth, seen_links)
      },
      | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => {
        if parts.iter().any(|p| !matches!(p.value(), ConfigValue::Object(_) | ConfigValue::Unresolved(_))) {
          return Ok(ExtractOutcome::HiddenByNonObject);
        }
        self.merge_extracted(None, parts.iter().rev().map(ConcatPart::value), |resolver, _, part| {
          resolver.extract_path(part, path, depth, seen_links)
        })
      },
      | ConfigValue::Unresolved(Unresolved::Substitution { path: sub_path, optional: sub_opt, origin: sub_origin }) => {
        match self.extract_from_substitution(sub_path, *sub_opt, sub_origin, &path[depth..], seen_links) {
          | Err(ConfigError::Cycle { chain }) if decide_cycle(*sub_opt, sub_path, &chain) == CycleVerdict::OmitLink => {
            Ok(ExtractOutcome::MissingInObject)
          },
          | outcome => outcome,
        }
      },
      | ConfigValue::Unresolved(Unresolved::Copied { field, value }) => {
        let path = [field.segments(), &path[depth..]].concat();
        let layers = value.merge_layers();
        match self.in_walk(|resolver| resolver.extract_from_layers(layers, &path, field.len(), seen_links))? {
          | ExtractOutcome::Found(value, exhausted) => {
            Ok(ExtractOutcome::Found(value.copied_from(&mut path.clone())?, exhausted))
          },
          | outcome => Ok(outcome),
        }
      },
      | _ => Ok(ExtractOutcome::HiddenByNonObject),
    }
  }

  /// Follows `path` in the merge stack of its first `depth` segments. A layer that refers to its own field reads the
  /// layers below it.
  fn extract_from_layers(
    &mut self,
    layers: &[ConfigValue],
    path: &[String],
    depth: usize,
    seen_links: &mut Vec<Link>,
  ) -> Result<ExtractOutcome, ConfigError> {
    if depth == path.len() {
      return Ok(match layers {
        | [] => ExtractOutcome::MissingInObject,
        // A layer with a reference stays a stack, so that nothing stands below it once it is evaluated.
        | [only] if only.is_resolved() => ExtractOutcome::Found(only.clone(), Vec::new()),
        | [top, ..] => ExtractOutcome::Found(
          ConfigValue::Unresolved(Unresolved::DelayedMerge(layers.to_vec(), top.origin().clone())),
          Vec::new(),
        ),
      });
    }
    self.merge_extracted(Some(self.active_layers.len()), layers.iter(), |resolver, index, layer| {
      resolver.in_layer(&path[..depth], layers, index, |resolver| resolver.extract_path(layer, path, depth, seen_links))
    })
  }

  /// Merges what `extract` finds in each layer, the winning one first, until a layer hides the rest or the rest is read
  /// already. `stack` is the place of the current layer, and a concatenation has none.
  fn merge_extracted<'v>(
    &mut self,
    stack: Option<usize>,
    layers: impl Iterator<Item = &'v ConfigValue>,
    mut extract: impl FnMut(&mut Self, usize, &ConfigValue) -> Result<ExtractOutcome, ConfigError>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let mut found: Option<ConfigValue> = None;
    let mut read_to_end = Vec::new();
    for (index, layer) in layers.enumerate() {
      match extract(self, index, layer)? {
        | ExtractOutcome::Found(val, exhausted) => {
          let (own, outer): (Vec<_>, Vec<_>) = exhausted.into_iter().partition(|mark| mark.ends(stack));
          read_to_end.extend(outer);
          let merged = found.as_ref().map_or_else(|| val.clone(), |top| top.with_fallback(&val));
          if !own.is_empty()
            || !matches!(merged.value_kind(), ValueKind::Object | ValueKind::Unresolved)
            || matches!(layer, ConfigValue::Object(o) if o.value_kind() == ValueKind::ClosedObject)
          {
            return Ok(ExtractOutcome::Found(merged, read_to_end));
          }
          found = Some(merged);
        },
        | ExtractOutcome::MissingInObject => {},
        | ExtractOutcome::HiddenByNonObject => {
          return Ok(match found {
            | Some(top) => ExtractOutcome::Found(top.with_ignores_fallbacks(), read_to_end),
            | None => ExtractOutcome::HiddenByNonObject,
          });
        },
        | ExtractOutcome::Unresolvable => return Ok(ExtractOutcome::Unresolvable),
      }
    }
    Ok(found.map_or(ExtractOutcome::MissingInObject, |value| ExtractOutcome::Found(value, read_to_end)))
  }

  /// Fails when one more merge layer would be deeper than the limit.
  fn reserve_layer(&self) -> Result<(), ConfigError> {
    let limit = self.options.max_depth();
    if self.active_layers.len() < limit {
      Ok(())
    } else {
      Err(ConfigError::ExpansionExceeded { limit: limit as u64 })
    }
  }

  /// Runs `read` while the layer at `index` of the merge stack of `field` is the current one.
  fn in_layer<T>(
    &mut self,
    field: &[String],
    layers: &[ConfigValue],
    index: usize,
    read: impl FnOnce(&mut Self) -> Result<T, ConfigError>,
  ) -> Result<T, ConfigError> {
    self.reserve_layer()?;
    let window = StackWindow::below(index, layers.len());
    self.active_layers.push(ActiveLayer {
      field: field.to_vec(),
      below: layers[window.start()..window.end()].to_vec(),
      looks_back: matches!(layers[index], ConfigValue::Unresolved(_)),
      scope: self.scope,
    });
    let result = read(self);
    self.active_layers.pop();
    result
  }

  /// Follows `rest` in the value that the substitution to `sub_path` stands for.
  fn extract_from_substitution(
    &mut self,
    sub_path: &ConfigPath,
    sub_opt: bool,
    sub_origin: &Origin,
    rest: &[String],
    seen_links: &mut Vec<Link>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let layers_left = self.layers_left(self.visibility(sub_path.segments(), self.chain.start()).looks_back_from());
    let link = Link { visit: Visit { path: sub_path.clone(), layers_left }, rest: rest.to_vec() };
    if seen_links.contains(&link) {
      if sub_opt {
        return Ok(ExtractOutcome::MissingInObject);
      }
      return Err(ConfigError::Cycle { chain: build_seen_cycle_chain(seen_links, &link) });
    }
    if seen_links.len() >= self.options.max_depth() {
      return Err(ConfigError::ExpansionExceeded { limit: self.options.max_depth() as u64 });
    }
    seen_links.push(link);
    let around = replace(&mut self.walk_cut, CycleCut::new());
    let outcome = self.extract_below_substitution(sub_path, sub_opt, sub_origin, rest, seen_links);
    let holds_everywhere = self.walk_cut.end_visit(self.active_layers.len());
    self.walk_cut = around.join(self.walk_cut);
    seen_links.pop();
    match outcome? {
      | ExtractOutcome::Found(value, exhausted) => {
        let mut path = [sub_path.segments(), rest].concat();
        let names_field =
          matches!(value, ConfigValue::Unresolved(Unresolved::Substitution { .. } | Unresolved::Copied { .. }));
        let copy = match CopyForm::decide(value.is_free_of(&path), names_field, holds_everywhere) {
          | CopyForm::AsFound => value,
          | CopyForm::Reference => reference_to(path, sub_opt, value.origin())?,
          | CopyForm::InItsField => value.copied_from(&mut path)?,
        };
        Ok(ExtractOutcome::Found(copy, exhausted))
      },
      | outcome => Ok(outcome),
    }
  }

  fn extract_below_substitution(
    &mut self,
    sub_path: &ConfigPath,
    sub_opt: bool,
    sub_origin: &Origin,
    rest: &[String],
    seen_links: &mut Vec<Link>,
  ) -> Result<ExtractOutcome, ConfigError> {
    match self.lookup_raw(sub_path.segments(), seen_links)? {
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
      // What this lookup has read to its end is another path than the one that goes on with `rest`.
      | ExtractOutcome::Found(raw_sub, _) => {
        let reopened = match raw_sub {
          | ConfigValue::Object(obj) => ConfigValue::Object(obj.reopened()),
          | other => other,
        };
        let path = [sub_path.segments(), rest].concat();
        let found = self.extract_path(&reopened, &path, sub_path.len(), seen_links)?;
        let place = self.visibility(sub_path.segments(), self.chain.start()).looks_back_from();
        let own = place.filter(|&place| !rest.is_empty() && self.active_layers[place].field == sub_path.segments());
        Ok(match (found, own) {
          // `a = ${a}` has read all layers below the current one.
          | (ExtractOutcome::Found(value, mut exhausted), Some(place)) => {
            exhausted.push(StackExhaustion::below(place));
            ExtractOutcome::Found(value, exhausted)
          },
          | (other, _) => other,
        })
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
    let left_kind = left.concat_kind_with(&right);
    let right_kind = right.concat_kind_with(&left);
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
      let visible = match (&winner, layer) {
        | (Some(ConfigValue::Object(above)), ConfigValue::Object(below)) => {
          Cow::Owned(ConfigValue::Object(below.without_hidden_by(above)))
        },
        | _ => Cow::Borrowed(layer),
      };
      let slot = self.in_layer(current_path.segments(), layers, index, |resolver| {
        resolver.eval_value(current_path, &visible, false)
      });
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

  fn intern(&mut self, path: &ConfigPath, layers_left: Option<LayersLeft>) -> u32 {
    let visit = Visit { path: path.clone(), layers_left };
    if let Some(&id) = self.visit_ids.get(&visit) {
      return id;
    }
    let id = u32::try_from(self.id_paths.len()).unwrap_or(u32::MAX);
    self.id_paths.push(path.clone());
    self.visit_ids.insert(visit, id);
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

fn reference_to(path: Vec<String>, optional: bool, origin: &Origin) -> Result<ConfigValue, ConfigError> {
  let path = ConfigPath::from_segments(path)?;
  Ok(ConfigValue::Unresolved(Unresolved::Substitution { path, optional, origin: origin.clone() }))
}

fn build_seen_cycle_chain(seen: &[Link], repeated: &Link) -> Vec<String> {
  let start = seen.iter().position(|link| link == repeated).unwrap_or(0);
  seen[start..].iter().chain([repeated]).map(|link| link.visit.path.render()).collect()
}

/// Asks the domain what a cycle below the link to `path` means. Every entry of `chain` is numbered
/// by the first entry with the same text, and a path that is not in `chain` gets a number of its own.
fn decide_cycle(optional: bool, path: &ConfigPath, chain: &[String]) -> CycleVerdict {
  let number_of = |text: &str| chain.iter().position(|entry| entry == text).unwrap_or(chain.len());
  let numbered: Vec<usize> = chain.iter().map(|entry| number_of(entry)).collect();
  CycleVerdict::decide(optional, number_of(&path.render()), &numbered)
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
