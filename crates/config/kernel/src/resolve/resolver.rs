// SPDX-License-Identifier: Apache-2.0

//! Lazy substitution resolver whose results are retained per lookup scope.
//!
//! `HOCON.md` "Self-Referential Substitutions": substitutions look forward to the final value, a cycle
//! is broken by looking backward in the merge stack, and a substitution occurrence has one value. A
//! definition is therefore evaluated together with a scope, which names the fields that show only
//! their earlier definitions. The same definition in the same scope is a cycle, and a result is
//! retained for its own scope only.

use alloc::{boxed::Box, collections::BTreeMap, rc::Rc, string::String, vec, vec::Vec};
use core::ptr;

use fraktor_config_domain::resolve::{CycleVerdict, ExpansionBudget, ExpansionError, ResolveVerdict};

use crate::{
  config_error::ConfigError,
  resolve::{
    active_evaluations::ActiveEvaluations, concatenation::concatenate, evaluation_key::EvaluationKey, halt::Halt,
    layer::Layer, layer_stack::LayerStack, lazy_object::LazyObject, lookup_mode::LookupMode, memo_tables::MemoTables,
    node::Node, resolved_slot::ResolvedSlot, retained::Retained, scope_table::ScopeTable, ResolveOptions,
  },
  value::{ConcatPart, ConfigObject, ConfigPath, ConfigValue, Origin, Unresolved},
};

type Stack<'a> = Rc<LayerStack<'a>>;

pub(crate) fn resolve_object(root: &ConfigObject, options: ResolveOptions) -> Result<ConfigObject, ConfigError> {
  let mut resolver = Resolver {
    root,
    options,
    active: ActiveEvaluations::new(options.max_depth()),
    budget: ExpansionBudget::new(options.max_bytes(), options.max_steps()),
    scopes: ScopeTable::new(),
    memo: MemoTables::default(),
  };
  resolver.resolve_root().map_err(ConfigError::from)
}

/// Outcome of looking up one key in a merge stack.
enum Selection<'a> {
  Field(Stack<'a>),
  Missing,
  Kept,
}

/// Substitution in a definition, with the scope that it is looked up in.
#[derive(Debug, Clone, Copy)]
struct Reference<'a> {
  target: &'a ConfigPath,
  scope: u32,
  /// Tells that a list or an object is around the substitution.
  nested: bool,
}

struct Resolver<'a> {
  root: &'a ConfigObject,
  options: ResolveOptions,
  active: ActiveEvaluations,
  budget: ExpansionBudget,
  scopes: ScopeTable<'a>,
  memo: MemoTables<'a>,
}

impl<'a> Resolver<'a> {
  fn resolve_root(&mut self) -> Result<ConfigObject, Halt> {
    let mut fields = Vec::new();
    for (key, value) in self.root.entries() {
      let path = ConfigPath::from_segments(vec![key.clone()])?;
      fields.push((key, self.scopes.written(path, true, value, ScopeTable::DOCUMENT)));
    }
    // A field that looks backward gives its substitution target a value, so it goes before the fields
    // that only read that target.
    for (_, stack) in &fields {
      self.resolve_backward_fields(stack)?;
    }
    let mut out = BTreeMap::new();
    for (key, stack) in &fields {
      if let ResolvedSlot::Value(value) = self.resolve_stack(stack)? {
        out.insert((*key).clone(), value);
      }
    }
    Ok(self.root.with_entries(out))
  }

  fn resolve_backward_fields(&mut self, stack: &Stack<'a>) -> Result<(), Halt> {
    match stack.layers.as_slice() {
      | [Layer::Written { value: ConfigValue::Object(object), scope }] => {
        for (key, value) in object.entries() {
          let field = self.written_field(stack, key, value, *scope)?;
          self.resolve_backward_fields(&field)?;
        }
      },
      | layers if layers.len() > 1 => {
        self.resolve_stack(stack)?;
      },
      | _ => {},
    }
    Ok(())
  }

  /// Evaluates every field of `stack` that is not hidden.
  fn resolve_stack(&mut self, stack: &Stack<'a>) -> Result<ResolvedSlot, Halt> {
    match stack.layers.as_slice() {
      | [Layer::Copied(inner)] => {
        let slot = self.resolve_stack(inner)?;
        return Ok(match slot {
          | ResolvedSlot::Value(ConfigValue::Object(object)) => {
            ResolvedSlot::Value(ConfigValue::Object(object.reopened()))
          },
          | other => other,
        });
      },
      | [Layer::Written { value, scope }] if !stack.addressable && !matches!(value, ConfigValue::Object(_)) => {
        let node = self.definition_node(stack, 0, value, *scope, LookupMode::Value)?;
        return self.finish(node);
      },
      | [Layer::Resolved { value, .. }] => return Ok(ResolvedSlot::Value(value.as_ref().clone())),
      | _ => {},
    }
    if let Some(slot) = self.final_slot(stack) {
      return Ok(slot);
    }
    let key = EvaluationKey::Stack(stack.id);
    let known = self.memo.completed(key).is_some();
    let result = self.evaluate(key, &stack.path, stack.restricted, |resolver| {
      let node = resolver.stack_node(stack, LookupMode::Value)?;
      Ok(Retained::Slot(resolver.finish(node)?))
    })?;
    if !known && !stack.restricted && stack.layers.len() > 1 && self.memo.completed(key).is_some() {
      self.define_targets(stack, &mut Vec::new());
    }
    match result {
      | Retained::Slot(slot) => Ok(slot),
      | Retained::Node(node) => self.finish(node),
    }
  }

  /// Returns the final value of the field with the definitions of `stack`. It holds under every
  /// restriction, so a restricted copy of an object around the field shows it as well.
  fn final_slot(&self, stack: &Stack<'a>) -> Option<ResolvedSlot> {
    let id = self.scopes.unrestricted_id(stack)?;
    self.memo.completed_slot(id)
  }

  fn finish(&mut self, node: Node<'a>) -> Result<ResolvedSlot, Halt> {
    match node {
      | Node::Omitted => Ok(ResolvedSlot::Omitted),
      | Node::Value(value) | Node::Kept(value) => Ok(ResolvedSlot::Value(value)),
      | Node::Object(object) => {
        let mut entries = BTreeMap::new();
        for (key, field) in &object.fields {
          if let ResolvedSlot::Value(value) = self.resolve_stack(field)? {
            entries.insert(key.clone(), value);
          }
        }
        let resolved = ConfigObject::from_parts(entries, object.origin, object.closed);
        Ok(ResolvedSlot::Value(ConfigValue::Object(resolved)))
      },
    }
  }

  /// Runs one evaluation, unless its result is known, and retains the result in its scope.
  fn evaluate(
    &mut self,
    key: EvaluationKey,
    path: &ConfigPath,
    restricted: bool,
    run: impl FnOnce(&mut Self) -> Result<Retained<'a>, Halt>,
  ) -> Result<Retained<'a>, Halt> {
    if let Some(result) = self.memo.completed(key) {
      return Ok(result.clone());
    }
    if let Some((head, result)) = self.memo.pending(key) {
      let result = result.clone();
      self.active.depend_on(head);
      return Ok(result);
    }
    self.active.enter(key, path)?;
    let own = self.active.innermost();
    let mark = self.memo.mark();
    let outcome = run(self);
    let head = self.active.leave();
    match outcome {
      | Ok(result) => Ok(self.memo.retain(key, result, restricted, head, own, mark)),
      | Err(halt) => {
        self.memo.roll_back(mark);
        Err(halt)
      },
    }
  }

  /// Merges the layers of `stack` as far as the keys of the merged object.
  fn stack_node(&mut self, stack: &Stack<'a>, mode: LookupMode) -> Result<Node<'a>, Halt> {
    if let Some(slot) = self.final_slot(stack).or_else(|| self.memo.completed_slot(stack.id)) {
      return match slot {
        | ResolvedSlot::Omitted => Ok(Node::Omitted),
        | ResolvedSlot::Value(value) => self.resolved_node(stack, value),
      };
    }
    let mut merged: Option<Box<LazyObject<'a>>> = None;
    for index in 0..stack.layers.len() {
      match self.layer_node(stack, index, mode)? {
        | Node::Omitted => {},
        | Node::Value(value) => {
          return Ok(match merged {
            | Some(object) => Node::Object(Box::new(LazyObject { closed: true, ..*object })),
            | None => Node::Value(value),
          });
        },
        | Node::Kept(value) => return self.keep_layers(stack, index, merged, value).map(Node::Kept),
        | Node::Object(object) => {
          let next = match merged {
            | Some(above) => self.merge_objects(stack, above, *object),
            | None => object,
          };
          if next.closed {
            return Ok(Node::Object(next));
          }
          merged = Some(next);
        },
      }
    }
    Ok(merged.map_or(Node::Omitted, Node::Object))
  }

  fn merge_objects(
    &mut self,
    stack: &Stack<'a>,
    above: Box<LazyObject<'a>>,
    below: LazyObject<'a>,
  ) -> Box<LazyObject<'a>> {
    if above.closed {
      return above;
    }
    let mut fields = above.fields;
    for (key, field) in below.fields {
      let merged = match fields.remove(&key) {
        | Some(upper) => {
          let layers = upper.layers.iter().chain(&field.layers).cloned().collect();
          self.scopes.stack(upper.path.clone(), stack.addressable, layers)
        },
        | None => field,
      };
      fields.insert(key, merged);
    }
    Box::new(LazyObject { fields, origin: above.origin, closed: below.closed })
  }

  /// Keeps a merge that waits for a missing substitution. The first element wins.
  fn keep_layers(
    &mut self,
    stack: &Stack<'a>,
    index: usize,
    merged: Option<Box<LazyObject<'a>>>,
    kept: ConfigValue,
  ) -> Result<ConfigValue, Halt> {
    if stack.layers.len() == 1 {
      return Ok(kept);
    }
    let origin = match stack.layers.first() {
      | Some(Layer::Written { value, .. }) => value.origin().clone(),
      | _ => kept.origin().clone(),
    };
    let mut layers = Vec::new();
    if let Some(object) = merged {
      if let ResolvedSlot::Value(value) = self.finish(Node::Object(object))? {
        layers.push(value);
      }
    }
    layers.push(kept);
    for layer in &stack.layers[index + 1..] {
      match layer {
        | Layer::Written { value, .. } => layers.push((*value).clone()),
        | Layer::Resolved { value, .. } => layers.push(value.as_ref().clone()),
        | Layer::Copied(inner) => {
          if let ResolvedSlot::Value(value) = self.resolve_stack(inner)? {
            layers.push(value);
          }
        },
      }
    }
    Ok(ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, origin)))
  }

  fn layer_node(&mut self, stack: &Stack<'a>, index: usize, mode: LookupMode) -> Result<Node<'a>, Halt> {
    let (value, scope) = match &stack.layers[index] {
      | Layer::Copied(inner) => {
        let node = self.stack_node(inner, mode)?;
        return Ok(self.copied_node(stack, node));
      },
      | Layer::Resolved { value, .. } => return self.resolved_node(stack, value.as_ref().clone()),
      | Layer::Written { value, scope } => (*value, *scope),
    };
    self.definition_node(stack, index, value, scope, mode)
  }

  fn definition_node(
    &mut self,
    stack: &Stack<'a>,
    index: usize,
    value: &'a ConfigValue,
    scope: u32,
    mode: LookupMode,
  ) -> Result<Node<'a>, Halt> {
    self.consume(0, 1)?;
    let inner = match value {
      | ConfigValue::Object(object) => return self.written_object(stack, object, scope).map(Node::Object),
      | ConfigValue::List(_, origin) if mode == LookupMode::Path => {
        return Ok(Node::Value(ConfigValue::List(Vec::new(), origin.clone())));
      },
      | ConfigValue::List(..) => scope,
      | ConfigValue::Unresolved(_) => self.scopes.below(stack, index, scope, false),
      | _ => return Ok(Node::Value(value.clone())),
    };
    let key = EvaluationKey::Definition { occurrence: ptr::from_ref(value) as usize, scope: inner, mode };
    let restricted = inner != ScopeTable::DOCUMENT;
    let result = self.evaluate(key, &stack.path, restricted, |resolver| {
      let node = match value {
        | ConfigValue::Unresolved(Unresolved::Concatenation(parts, origin)) => {
          let fields = resolver.scopes.below(stack, index, scope, true);
          resolver.concatenation(stack, parts, origin, [inner, fields], mode)?
        },
        | _ => resolver.expression(stack, value, inner, mode)?,
      };
      Ok(Retained::Node(node))
    })?;
    match result {
      | Retained::Node(node) => Ok(node),
      | Retained::Slot(slot) => self.copied_value(stack, slot),
    }
  }

  fn expression(
    &mut self,
    stack: &Stack<'a>,
    value: &'a ConfigValue,
    scope: u32,
    mode: LookupMode,
  ) -> Result<Node<'a>, Halt> {
    match value {
      | ConfigValue::Object(object) => self.written_object(stack, object, scope).map(Node::Object),
      | ConfigValue::List(items, origin) => {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
          let item = self.scopes.written(stack.path.clone(), false, item, scope);
          if let ResolvedSlot::Value(value) = self.resolve_stack(&item)? {
            out.push(value);
          }
        }
        Ok(Node::Value(ConfigValue::List(out, origin.clone())))
      },
      | ConfigValue::Unresolved(Unresolved::Substitution { path, optional, origin }) => {
        self.substitution(stack, path, *optional, origin, scope, mode)
      },
      | _ => Ok(Node::Value(value.clone())),
    }
  }

  fn concatenation(
    &mut self,
    stack: &Stack<'a>,
    parts: &'a [ConcatPart],
    origin: &Origin,
    [scope, field_scope]: [u32; 2],
    mode: LookupMode,
  ) -> Result<Node<'a>, Halt> {
    let mut nodes = Vec::with_capacity(parts.len());
    for part in parts {
      let scope = if matches!(part.value(), ConfigValue::Object(_)) { field_scope } else { scope };
      nodes.push(self.expression(stack, part.value(), scope, mode)?);
    }
    self.join_parts(stack, parts, origin, nodes)
  }

  /// Joins the evaluated parts of a concatenation. Objects stay lazy when nothing else is among them.
  fn join_parts(
    &mut self,
    stack: &Stack<'a>,
    parts: &'a [ConcatPart],
    origin: &Origin,
    nodes: Vec<Node<'a>>,
  ) -> Result<Node<'a>, Halt> {
    if nodes.iter().any(|node| matches!(node, Node::Kept(_))) {
      let mut kept = Vec::with_capacity(parts.len());
      for (part, node) in parts.iter().zip(nodes) {
        kept.push(match self.finish(node)? {
          | ResolvedSlot::Value(value) => ConcatPart::new(part.gap().into(), value),
          | ResolvedSlot::Omitted => part.clone(),
        });
      }
      return Ok(Node::Kept(ConfigValue::Unresolved(Unresolved::Concatenation(kept, origin.clone()))));
    }
    if nodes.iter().all(|node| matches!(node, Node::Omitted | Node::Object(_))) {
      let mut merged: Option<Box<LazyObject<'a>>> = None;
      for node in nodes.iter().rev() {
        if let Node::Object(object) = node {
          merged = Some(match merged {
            | Some(right) => self.merge_objects(stack, right, object.as_ref().clone()),
            | None => object.clone(),
          });
        }
      }
      if let Some(object) = merged {
        return Ok(Node::Object(object));
      }
    }
    let mut values = Vec::with_capacity(parts.len());
    for (part, node) in parts.iter().zip(nodes) {
      values.push((
        part.gap(),
        match self.finish(node)? {
          | ResolvedSlot::Value(value) => Some(value),
          | ResolvedSlot::Omitted => None,
        },
      ));
    }
    match concatenate(&stack.path, values, origin)? {
      | None => Ok(Node::Omitted),
      | Some(ConfigValue::Object(object)) => self.resolved_node(stack, ConfigValue::Object(object)),
      | Some(value) => {
        self.consume(estimate_bytes(&value), 0)?;
        Ok(Node::Value(value))
      },
    }
  }

  fn substitution(
    &mut self,
    stack: &Stack<'a>,
    target: &ConfigPath,
    optional: bool,
    origin: &Origin,
    scope: u32,
    mode: LookupMode,
  ) -> Result<Node<'a>, Halt> {
    self.consume(0, 1)?;
    let own = self.active.innermost();
    let mark = self.memo.mark();
    let outcome = self.follow(stack, target, scope, mode);
    match outcome {
      | Ok(Node::Omitted) => {
        if ResolveVerdict::decide(optional, false, false, false) == ResolveVerdict::OmitOptional {
          return Ok(Node::Omitted);
        }
        if let Some(head) = self.exhausted_field(target, scope) {
          return Err(self.active.cycle(head, target));
        }
        self.missing(target, origin)
      },
      | Ok(node) => Ok(node),
      | Err(Halt::Cycle { head, .. }) if CycleVerdict::decide(optional, head, own) == CycleVerdict::Omit => {
        self.memo.roll_back(mark);
        self.active.depend_on(head);
        Ok(Node::Omitted)
      },
      | Err(halt) => Err(halt),
    }
  }

  fn missing(&self, target: &ConfigPath, origin: &Origin) -> Result<Node<'a>, Halt> {
    if self.options.allow_unresolved() {
      return Ok(Node::Kept(ConfigValue::Unresolved(Unresolved::Substitution {
        path: target.clone(),
        optional: false,
        origin: origin.clone(),
      })));
    }
    Err(ConfigError::UnresolvedSubstitution { origin: origin.clone(), path: target.render() }.into())
  }

  /// Returns the active evaluation that hides the later definitions of `target`.
  fn exhausted_field(&mut self, target: &ConfigPath, scope: u32) -> Option<usize> {
    let (visible, rest) = self.scopes.restriction_for(target.segments(), scope)?;
    if rest.is_empty() {
      self.active.index_of(&visible.path)
    } else {
      None
    }
  }

  /// Finds the merge stack of `target`. The flag tells that a restriction answered the lookup.
  fn locate(&mut self, target: &ConfigPath, scope: u32) -> Result<(Selection<'a>, bool), Halt> {
    let segments = target.segments();
    let restricted = self.scopes.restriction_for(segments, scope);
    let looks_back = restricted.is_some();
    let (mut stack, rest) = match restricted {
      | Some(found) => found,
      | None => {
        if let Some(field) = self.final_field(segments)? {
          return Ok((Selection::Field(field), false));
        }
        let Some(value) = self.root.get(&segments[0]) else {
          return Ok((Selection::Missing, false));
        };
        let path = ConfigPath::from_segments(vec![segments[0].clone()])?;
        (self.scopes.written(path, true, value, scope), &segments[1..])
      },
    };
    for segment in rest {
      match self.select(&stack, segment)? {
        | Selection::Field(field) => stack = field,
        | other => return Ok((other, looks_back)),
      }
    }
    Ok((Selection::Field(stack), looks_back))
  }

  /// Returns the field that `segments` name when it has its final value already. The final value holds
  /// in every scope, because a substitution looks backward only where a cycle leaves no final value.
  fn final_field(&mut self, segments: &[String]) -> Result<Option<Stack<'a>>, Halt> {
    let Some(value) = self.root.get(&segments[0]) else {
      return Ok(None);
    };
    let path = ConfigPath::from_segments(vec![segments[0].clone()])?;
    let mut stack = self.scopes.written(path, true, value, ScopeTable::DOCUMENT);
    for segment in &segments[1..] {
      let [Layer::Written { value: ConfigValue::Object(object), scope }] = stack.layers.as_slice() else {
        break;
      };
      if self.memo.completed(EvaluationKey::Stack(stack.id)).is_some() {
        break;
      }
      let Some(value) = object.get(segment) else {
        return Ok(None);
      };
      stack = self.written_field(&stack, segment, value, *scope)?;
    }
    if self.memo.completed(EvaluationKey::Stack(stack.id)).is_none() {
      return Ok(None);
    }
    for segment in &segments[stack.path.len()..] {
      match self.select(&stack, segment)? {
        | Selection::Field(field) => stack = field,
        | _ => return Ok(None),
      }
    }
    Ok(Some(stack))
  }

  /// Evaluates the target of a substitution in the definition of `stack`.
  fn follow(&mut self, stack: &Stack<'a>, target: &ConfigPath, scope: u32, mode: LookupMode) -> Result<Node<'a>, Halt> {
    let (selection, looks_back) = self.locate(target, scope)?;
    let field = match selection {
      | Selection::Field(field) => field,
      | Selection::Missing => return Ok(Node::Omitted),
      | Selection::Kept => {
        return Ok(Node::Kept(ConfigValue::Unresolved(Unresolved::Substitution {
          path: target.clone(),
          optional: false,
          origin: self.root.origin().clone(),
        })));
      },
    };
    if looks_back && stack.addressable && *target == stack.path {
      // A field that refers to itself merges the definitions below in its own place, so a later
      // definition can still hide their fields.
      return self.stack_node(&field, mode);
    }
    if mode == LookupMode::Path {
      let node = self.stack_node(&field, mode)?;
      return Ok(self.copied_node(stack, node));
    }
    let slot = self.resolve_stack(&field)?;
    self.copied_value(stack, slot)
  }

  /// Copies a final value to the field of `stack`, where it merges with the definitions below.
  fn copied_value(&mut self, stack: &Stack<'a>, slot: ResolvedSlot) -> Result<Node<'a>, Halt> {
    match slot {
      | ResolvedSlot::Omitted => Ok(Node::Omitted),
      | ResolvedSlot::Value(value) => {
        self.consume(estimate_bytes(&value), 0)?;
        let value = match value {
          | ConfigValue::Object(object) => ConfigValue::Object(object.reopened()),
          | other => other,
        };
        self.resolved_node(stack, value)
      },
    }
  }

  /// Looks up `key` and stops at the first layer that hides the ones below it.
  fn select(&mut self, stack: &Stack<'a>, key: &str) -> Result<Selection<'a>, Halt> {
    if let [Layer::Copied(inner)] = stack.layers.as_slice() {
      return self.select(inner, key);
    }
    if let Some(ResolvedSlot::Value(ConfigValue::Object(object))) =
      self.final_slot(stack).or_else(|| self.memo.completed_slot(stack.id))
    {
      let Some(value) = object.get(key).cloned() else {
        return Ok(Selection::Missing);
      };
      let path = field_path(stack, key)?;
      return Ok(Selection::Field(self.scopes.resolved(path, stack.addressable, value)));
    }
    let mut found: Option<Stack<'a>> = None;
    for index in 0..stack.layers.len() {
      let (field, closed) = match &stack.layers[index] {
        | Layer::Written { value: ConfigValue::Object(object), scope } => {
          self.consume(0, 1)?;
          let field = match object.get(key) {
            | Some(value) => Some(self.written_field(stack, key, value, *scope)?),
            | None => None,
          };
          (field, object.ignores_fallbacks())
        },
        | _ => match self.layer_node(stack, index, LookupMode::Path)? {
          | Node::Omitted => (None, false),
          | Node::Value(_) => (None, true),
          | Node::Kept(_) if found.is_none() => return Ok(Selection::Kept),
          | Node::Kept(_) => (None, true),
          | Node::Object(object) => (object.fields.get(key).cloned(), object.closed),
        },
      };
      if let Some(field) = field {
        let merged = match found {
          | Some(upper) => {
            let layers = upper.layers.iter().chain(&field.layers).cloned().collect();
            self.scopes.stack(upper.path.clone(), upper.addressable, layers)
          },
          | None => field,
        };
        if merged.layers.last().is_some_and(Layer::hides_layers_below) {
          return Ok(Selection::Field(merged));
        }
        found = Some(merged);
      }
      if closed {
        break;
      }
    }
    Ok(found.map_or(Selection::Missing, Selection::Field))
  }

  /// Retains the values that a completed field gives to the targets of its substitutions.
  ///
  /// `a = ${b}` means that `a` has the value of `b`. When `a` looked backward to find that value, `b`
  /// has it as well, and does not look backward a second time from its own side.
  fn define_targets(&mut self, stack: &Stack<'a>, seen: &mut Vec<u32>) {
    for index in 0..stack.layers.len() {
      for reference in self.references(stack, index) {
        if reference.scope != ScopeTable::DOCUMENT {
          self.define_target(stack, &reference, seen);
        }
      }
      if !matches!(&stack.layers[index], Layer::Written { value: ConfigValue::Unresolved(_), .. }) {
        continue;
      }
      if !matches!(self.layer_node(stack, index, LookupMode::Value), Ok(Node::Omitted | Node::Object(_))) {
        return;
      }
    }
  }

  /// Returns the substitutions in the definition at `index`, also the ones inside lists. The fields of
  /// an object have definitions of their own, so an object outside a list adds nothing.
  fn references(&mut self, stack: &Stack<'a>, index: usize) -> Vec<Reference<'a>> {
    let mut found = Vec::new();
    if let Layer::Written { value, scope } = &stack.layers[index] {
      let scope = match value {
        | ConfigValue::Unresolved(_) => self.scopes.below(stack, index, *scope, false),
        | _ => *scope,
      };
      collect_references(value, scope, false, &mut found);
    }
    found
  }

  fn define_target(&mut self, stack: &Stack<'a>, reference: &Reference<'a>, seen: &mut Vec<u32>) {
    let Reference { target, scope, nested } = *reference;
    let Ok((Selection::Field(field), looks_back)) = self.locate(target, scope) else {
      return;
    };
    if seen.contains(&field.id) {
      return;
    }
    seen.push(field.id);
    if looks_back {
      if !nested && *target == stack.path {
        self.define_targets(&field, seen);
      }
      return;
    }
    if self.reference_leads_back(target, scope, &mut Vec::new()) || self.contents_lead_back(&field) {
      return;
    }
    let Ok((Selection::Field(document), _)) = self.locate(target, ScopeTable::DOCUMENT) else {
      return;
    };
    if let Ok(slot @ ResolvedSlot::Value(_)) = self.resolve_stack(&field) {
      // The targets of `field` go first. Its value is out of date when they have another final value.
      // They got their values from this value of `field`, so they lose them when it does not hold.
      let savepoint = self.memo.savepoint();
      self.define_targets(&field, seen);
      let holds = self.agrees_with_final_fields(&field, &slot)
        && self.memo.define(EvaluationKey::Stack(document.id), &field, slot);
      if !holds {
        self.memo.withdraw(savepoint);
      }
    }
  }

  /// Returns `true` when `field` still has the value `shown` with the final values known by now.
  ///
  /// A restricted result keeps what it read before other fields got their final values, at any depth
  /// and in any kind of value. The second evaluation reads no earlier restricted result, so it differs
  /// when one of them is out of date. The field then finds its own value later.
  fn agrees_with_final_fields(&mut self, field: &Stack<'a>, shown: &ResolvedSlot) -> bool {
    let mark = self.memo.mark();
    let earlier = self.memo.set_restricted_aside();
    let again = self.resolve_stack(field);
    self.memo.roll_back(mark);
    self.memo.restore_restricted(earlier);
    again.is_ok_and(|again| again == *shown)
  }

  /// Returns `true` when mere substitutions lead from `field` to a field that shows only its earlier
  /// definitions. Such a field has the final value of its target, which it finds by looking forward.
  fn leads_back(&mut self, field: &Stack<'a>, seen: &mut Vec<(u32, bool)>) -> bool {
    if let [Layer::Copied(inner)] = field.layers.as_slice() {
      return self.leads_back(inner, seen);
    }
    if seen.contains(&(field.id, false)) {
      return false;
    }
    seen.push((field.id, false));
    for index in 0..field.layers.len() {
      let Layer::Written { value: ConfigValue::Unresolved(Unresolved::Substitution { path, .. }), scope } =
        &field.layers[index]
      else {
        continue;
      };
      let scope = self.scopes.below(field, index, *scope, false);
      if self.reference_leads_back(path, scope, seen) {
        return true;
      }
      if !matches!(self.layer_node(field, index, LookupMode::Value), Ok(Node::Omitted | Node::Object(_))) {
        return false;
      }
    }
    false
  }

  /// Returns `true` when the lookup of `path` ends at, or passes through, a field that shows only its
  /// earlier definitions.
  fn reference_leads_back(&mut self, path: &ConfigPath, scope: u32, seen: &mut Vec<(u32, bool)>) -> bool {
    match self.locate(path, scope) {
      | Ok((_, true)) => return true,
      | Ok((Selection::Field(next), false)) if self.leads_back(&next, seen) => return true,
      | _ => {},
    }
    (1..path.len()).any(|length| {
      let Ok(parent) = ConfigPath::from_segments(path.segments()[..length].to_vec()) else {
        return false;
      };
      matches!(self.locate(&parent, scope), Ok((Selection::Field(field), false)) if self.parent_leads_back(&field, seen))
    })
  }

  /// Returns `true` when a list or an object in the definitions of `field` contains an alias that leads
  /// back. A substitution that looks backward itself keeps the value it has there.
  fn contents_lead_back(&mut self, field: &Stack<'a>) -> bool {
    (0..field.layers.len()).any(|index| {
      self.references(field, index).into_iter().filter(|reference| reference.nested).any(|reference| {
        matches!(self.locate(reference.target, reference.scope), Ok((_, false)))
          && self.reference_leads_back(reference.target, reference.scope, &mut Vec::new())
      })
    })
  }

  /// Like [`Self::leads_back`], for a field whose children are looked up. A concatenation gives them the
  /// children of its parts, so its substitutions count as well. The flag in `seen` marks such a visit.
  fn parent_leads_back(&mut self, parent: &Stack<'a>, seen: &mut Vec<(u32, bool)>) -> bool {
    if let [Layer::Copied(inner)] = parent.layers.as_slice() {
      return self.parent_leads_back(inner, seen);
    }
    if seen.contains(&(parent.id, true)) {
      return false;
    }
    seen.push((parent.id, true));
    for index in 0..parent.layers.len() {
      let Layer::Written { value: ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)), scope } =
        &parent.layers[index]
      else {
        continue;
      };
      let scope = self.scopes.below(parent, index, *scope, false);
      for part in parts {
        if let ConfigValue::Unresolved(Unresolved::Substitution { path, .. }) = part.value() {
          if self.reference_leads_back(path, scope, seen) {
            return true;
          }
        }
      }
    }
    self.leads_back(parent, seen)
  }

  fn written_field(
    &mut self,
    stack: &Stack<'a>,
    key: &str,
    value: &'a ConfigValue,
    scope: u32,
  ) -> Result<Stack<'a>, Halt> {
    let path = field_path(stack, key)?;
    Ok(self.scopes.written(path, stack.addressable, value, scope))
  }

  fn written_object(
    &mut self,
    stack: &Stack<'a>,
    object: &'a ConfigObject,
    scope: u32,
  ) -> Result<Box<LazyObject<'a>>, Halt> {
    let mut fields = BTreeMap::new();
    for (key, value) in object.entries() {
      fields.insert(key.clone(), self.written_field(stack, key, value, scope)?);
    }
    Ok(Box::new(LazyObject { fields, origin: object.origin().clone(), closed: object.ignores_fallbacks() }))
  }

  fn resolved_node(&mut self, stack: &Stack<'a>, value: ConfigValue) -> Result<Node<'a>, Halt> {
    match value {
      | ConfigValue::Object(object) => {
        let mut fields = BTreeMap::new();
        for (key, value) in object.entries() {
          let path = field_path(stack, key)?;
          fields.insert(key.clone(), self.scopes.resolved(path, stack.addressable, value.clone()));
        }
        let (origin, closed) = (object.origin().clone(), object.ignores_fallbacks());
        Ok(Node::Object(Box::new(LazyObject { fields, origin, closed })))
      },
      | ConfigValue::Unresolved(_) => Ok(Node::Kept(value)),
      | _ => Ok(Node::Value(value)),
    }
  }

  /// Copies the keys of an object to the field of `stack`. Their definitions stay unevaluated.
  fn copied_node(&mut self, stack: &Stack<'a>, node: Node<'a>) -> Node<'a> {
    let Node::Object(object) = node else {
      return node;
    };
    let mut fields = BTreeMap::new();
    for (key, field) in object.fields {
      let path = field_path(stack, &key).unwrap_or_else(|_| field.path.clone());
      let copy = self.scopes.stack(path, stack.addressable, vec![Layer::Copied(field)]);
      fields.insert(key, copy);
    }
    Node::Object(Box::new(LazyObject { fields, origin: object.origin, closed: false }))
  }

  fn consume(&mut self, bytes: u64, steps: u64) -> Result<(), Halt> {
    self.budget.consume(bytes, steps).map_err(|err| {
      let limit = match err {
        | ExpansionError::BytesExceeded | ExpansionError::Exhausted => self.budget.max_bytes(),
        | ExpansionError::StepsExceeded => self.budget.max_steps(),
      };
      ConfigError::ExpansionExceeded { limit }.into()
    })
  }
}

/// Adds the substitutions in `value` to `found`.
fn collect_references<'a>(value: &'a ConfigValue, scope: u32, nested: bool, found: &mut Vec<Reference<'a>>) {
  let children: Vec<&'a ConfigValue> = match value {
    | ConfigValue::Unresolved(Unresolved::Substitution { path, .. }) => {
      found.push(Reference { target: path, scope, nested });
      return;
    },
    | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => {
      for part in parts {
        collect_references(part.value(), scope, nested, found);
      }
      return;
    },
    // No path names a field inside a list, so all definitions in there have the scope of the list.
    | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => layers.iter().collect(),
    | ConfigValue::List(items, _) => items.iter().collect(),
    | ConfigValue::Object(object) if nested => object.entries().values().collect(),
    | _ => return,
  };
  for child in children {
    collect_references(child, scope, true, found);
  }
}

/// Returns the path of a field. No path names a field inside a list, so it keeps the path of the list.
fn field_path(stack: &LayerStack<'_>, key: &str) -> Result<ConfigPath, ConfigError> {
  if !stack.addressable {
    return Ok(stack.path.clone());
  }
  let mut segments: Vec<String> = stack.path.segments().to_vec();
  segments.push(key.into());
  ConfigPath::from_segments(segments)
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
