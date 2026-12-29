// SPDX-License-Identifier: Apache-2.0

//! Substitution lookups through object paths and merge layers, with environment fallback.

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::mem::replace;

use fraktor_config_domain::{
  env::EnvLookup,
  merge::ValueKind,
  resolve::{
    cycle::{BackReference, CopiedEntry, CopiedReading, WholeReading},
    AroundLayer, CopyForm, CycleCut, CycleVerdict, LookupStep, PathWalk, ResolveVerdict, StackExhaustion,
  },
};

use super::{unresolved_error, whole_value::WholeValue, Reference, Resolver, Visit};
use crate::{
  config_error::ConfigError,
  resolve::env_fallback::{env_list, env_value},
  value::{ConcatPart, ConfigPath, ConfigValue, Unresolved},
};

/// A substitution that a lookup follows, together with what is left of the path behind it. Another child of the same
/// target is another link and closes no cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Link {
  visit: Visit,
  rest: Vec<String>,
}

/// What a reference finds.
pub(super) enum Lookup {
  /// A value of the tree, which may hold references itself.
  Tree(ConfigValue),
  Environment(ConfigValue),
  Missing,
  /// Nothing stands at the place of the `include` statement, so the path from the root is next.
  NotAtInclude,
  /// See [`ExtractOutcome::Unresolvable`].
  Unresolvable,
  /// See [`ExtractOutcome::ClosesCycle`].
  ClosesCycle,
  /// See [`ExtractOutcome::LeadsBack`].
  LeadsBack(usize),
}

#[derive(Debug, Clone)]
enum ExtractOutcome {
  /// A value, and the merge stacks around it that have nothing left to add to it.
  Found(ConfigValue, Vec<StackExhaustion>),
  MissingInObject,
  HiddenByNonObject,
  /// A required substitution on the way has no value, and unresolved substitutions are allowed.
  Unresolvable,
  /// The path leads through a concatenation that is being resolved, and nothing below it has a value.
  ClosesCycle,
  /// The path leads through a reference to an object around the field at this place of the visit stack, which is being
  /// resolved. The reference with that path closes the cycle, not the one on the way.
  LeadsBack(usize),
}

impl Resolver<'_> {
  /// The layers of the entry `field` in what stands below the layer at `place`. A failure shows once that layer is
  /// evaluated itself.
  pub(super) fn entry_below(&mut self, place: usize, field: &[String]) -> Vec<ConfigValue> {
    let layer = &self.active_layers[place];
    let (depth, below) = (layer.field.len(), layer.below.clone());
    let has_failed = self.has_failed;
    let outcome = self.in_walk(|resolver| resolver.extract_from_layers(&below, field, depth, &mut Vec::new()));
    self.has_failed = has_failed;
    match outcome {
      | Ok(ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)), _)) => layers,
      | Ok(ExtractOutcome::Found(only, _)) => vec![only],
      | _ => Vec::new(),
    }
  }

  /// What a reference reads that looks back from the layer at `place`: the lower layers of the field, and below
  /// them what the lower layers of the objects around it have there.
  pub(super) fn layers_below(
    &mut self,
    place: usize,
    seen_links: &mut Vec<Link>,
  ) -> Result<Vec<ConfigValue>, ConfigError> {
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

  pub(super) fn reads_removed_child(&mut self, path: &ConfigPath) -> bool {
    if self.env.is_none() {
      return false;
    }
    if let Some(&removed) = self.removed_before_lookup.get(path) {
      return removed;
    }
    self.removed_before_lookup.insert(path.clone(), false);
    false
  }

  /// Looks `reference` up in the tree at its current place, and after the last place in the environment. Every value at
  /// its path ends the lookup, `null` as well (`HOCON.md:614-622,1008-1049,1534-1554`).
  pub(super) fn lookup(&mut self, reference: Reference<'_>, seen_links: &mut Vec<Link>) -> Result<Lookup, ConfigError> {
    let path = reference.target();
    let back = self.visibility(path.segments(), self.chain.start()).looks_back_from();
    let cut_links = self.cut_links;
    let tree_value = match self.lookup_raw(path, seen_links)? {
      | ExtractOutcome::Found(ConfigValue::Object(object), _) => Some(ConfigValue::Object(object.after_lookup())),
      | ExtractOutcome::Found(value, _) => Some(value),
      | ExtractOutcome::MissingInObject | ExtractOutcome::HiddenByNonObject => None,
      | ExtractOutcome::Unresolvable => return Ok(Lookup::Unresolvable),
      | ExtractOutcome::ClosesCycle => return Ok(Lookup::ClosesCycle),
      | ExtractOutcome::LeadsBack(place) => return Ok(Lookup::LeadsBack(place)),
    };
    let evaluated = back.and_then(|place| self.visit_of_layer(place));
    self.cycle_cut.look_back(evaluated, tree_value.is_some());
    let closes_cycle = self.cut_links != cut_links || back.is_some_and(|place| self.is_reached_by_look_back(place));
    let from_env = match reference.place().after(tree_value.is_some(), closes_cycle) {
      | LookupStep::Root => return Ok(Lookup::NotAtInclude),
      | LookupStep::Missing => return Ok(Lookup::Missing),
      | LookupStep::Environment => self.read_env(reference, back)?,
      | LookupStep::Value => None,
    };
    let verdict =
      ResolveVerdict::decide(reference.optional, tree_value.is_some(), self.env.is_some(), from_env.is_some());
    Ok(match verdict {
      | ResolveVerdict::UseTreeValue => tree_value.map_or(Lookup::Missing, Lookup::Tree),
      | ResolveVerdict::UseEnvFallback => from_env.map_or(Lookup::Missing, Lookup::Environment),
      | ResolveVerdict::OmitOptional | ResolveVerdict::ErrorUnresolved => Lookup::Missing,
    })
  }

  /// Looks up the raw value. Only a self-reference in this substitution chain reads below an active layer.
  fn lookup_raw(&mut self, target: &ConfigPath, seen_links: &mut Vec<Link>) -> Result<ExtractOutcome, ConfigError> {
    let path = target.segments();
    let visibility = self.visibility(path, self.chain.start());
    if self.reads_removed_child(target) && visibility.reads_final_value() {
      return Ok(ExtractOutcome::MissingInObject);
    }
    if let Some(place) = visibility.looks_back_from() {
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
      | ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::Copied { field, value, reading }), exhausted) => {
        self.enter_copy_again(field, value, reading, exhausted, seen_links)
      },
      | outcome => Ok(outcome),
    }
  }

  /// A lookup that leads back to the field that is being evaluated reads the layers below the current one.
  fn enter_copy_again(
    &mut self,
    field: ConfigPath,
    value: Box<ConfigValue>,
    reading: CopiedReading,
    exhausted: Vec<StackExhaustion>,
    seen_links: &mut Vec<Link>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let place = self.visibility(field.segments(), self.chain.start()).looks_back_from();
    let Some(place) = place.filter(|&place| self.active_layers[place].field == field.segments()) else {
      return Ok(ExtractOutcome::Found(
        ConfigValue::Unresolved(Unresolved::Copied { field, value, reading }),
        exhausted,
      ));
    };
    let below = self.layers_below(place, seen_links)?;
    if below.is_empty() {
      return Ok(ExtractOutcome::MissingInObject);
    }
    let value = Box::new(ConfigValue::Unresolved(Unresolved::DelayedMerge(below, value.origin().clone())));
    Ok(ExtractOutcome::Found(ConfigValue::Unresolved(Unresolved::Copied { field, value, reading }), exhausted))
  }

  /// Runs `read` as a walk of its own.
  fn in_walk<T>(&mut self, read: impl FnOnce(&mut Self) -> T) -> T {
    let depth = self.active_layers.len();
    self.walks.push(PathWalk::new(depth));
    let result = self.in_scope(self.scope.walk(depth), read);
    self.walks.pop();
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

  /// Whether the field of the layer at `place` was itself entered by a look back.
  fn is_reached_by_look_back(&self, place: usize) -> bool {
    let field = &self.active_layers[place].field;
    self.active_layers[..place].iter().any(|above| above.field == *field)
  }

  /// The place on the visit stack of the field of the layer at `place`.
  fn visit_of_layer(&self, place: usize) -> Option<usize> {
    let field = &self.active_layers[place].field;
    self.visit_stack.as_slice().iter().position(|&id| self.id_paths[id as usize].segments() == field)
  }

  /// Reads the environment for `reference`, which looks back from the layer at `back`.
  ///
  /// Nothing is read when the reference closes a cycle: the field that it looks back in was itself entered by a look
  /// back or has no other definition, or a field around its path is a reference that is still being evaluated.
  fn read_env(&mut self, reference: Reference<'_>, back: Option<usize>) -> Result<Option<ConfigValue>, ConfigError> {
    let Some(env) = self.env else {
      return Ok(None);
    };
    let path = reference.target();
    let closes_cycle = back.map(|place| {
      let layer = &self.active_layers[place];
      EnvLookup::closes_cycle(self.is_reached_by_look_back(place), layer.is_only_append, layer.field == path.segments())
    });
    let literal_dot = path.segments().iter().any(|key| key.contains('.'));
    let lookup = EnvLookup::for_path(path.len(), literal_dot, reference.list_suffix);
    match lookup.in_chain(closes_cycle, self.active_reference_around(path.segments())) {
      | EnvLookup::Blocked => Ok(None),
      | EnvLookup::Cut(field) => {
        self.cycle_cut.cut(field);
        Ok(None)
      },
      | EnvLookup::Name => env_value(env, path),
      | EnvLookup::List => env_list(env, path.last(), || self.consume_budget(0, 1)),
    }
  }

  /// The place on the visit stack of a field around `path` that is a reference.
  fn active_reference_around(&self, path: &[String]) -> Option<usize> {
    self.visit_stack.as_slice().iter().position(|&id| {
      let field = self.id_paths[id as usize].segments();
      EnvLookup::encloses(field.len(), path.len(), path.starts_with(field), self.is_reference(field))
    })
  }

  fn is_reference(&self, field: &[String]) -> bool {
    let mut object = self.root;
    for (index, key) in field.iter().enumerate() {
      match object.get(key) {
        | Some(ConfigValue::Object(child)) => object = child,
        | Some(ConfigValue::Unresolved(Unresolved::DelayedMerge(..))) => return false,
        | Some(ConfigValue::Unresolved(_)) => return index + 1 == field.len(),
        | _ => return false,
      }
    }
    false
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
        match self.whole_value(&path[..depth], value)? {
          | WholeValue::Has(whole) => return self.extract_path(&whole, path, depth, seen_links),
          | WholeValue::HasNone => return Ok(ExtractOutcome::MissingInObject),
          | WholeValue::IsActive => return Ok(ExtractOutcome::ClosesCycle),
          | WholeValue::StaysOpen => {},
        }
        self.merge_extracted(None, parts.iter().rev().map(ConcatPart::value), |resolver, _, part| {
          resolver.extract_path(part, path, depth, seen_links)
        })
      },
      | ConfigValue::Unresolved(Unresolved::Substitution {
        path: target,
        include_keys,
        optional,
        list_suffix,
        origin,
      }) => {
        let reference = Reference {
          path: target,
          include_keys: *include_keys,
          from_root: None,
          optional: *optional,
          list_suffix: *list_suffix,
          origin,
        };
        match self.follow_substitution(reference, &path[depth..], seen_links)? {
          | ExtractOutcome::ClosesCycle => {
            let field = ConfigPath::from_segments(path[..depth].to_vec())?;
            let end = BackReference::behind(*optional, self.is_active_value(&field));
            if end == BackReference::HandsOn {
              return Ok(ExtractOutcome::ClosesCycle);
            }
            self.end_back_reference(end, reference, None).map(|_| ExtractOutcome::MissingInObject)
          },
          | outcome => Ok(outcome),
        }
      },
      | ConfigValue::Unresolved(Unresolved::Copied { field, value, .. }) => {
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
    let mut reading = WholeReading::new();
    for (index, layer) in layers.enumerate() {
      let is_whole = stack.is_some() && matches!(layer, ConfigValue::Unresolved(Unresolved::Concatenation(..)));
      if !reading.reads(is_whole) {
        continue;
      }
      match extract(self, index, layer)? {
        | ExtractOutcome::ClosesCycle => {
          reading = reading.meet_start(is_whole);
          if !reading.has_value() {
            found = None;
            read_to_end.clear();
          }
        },
        | ExtractOutcome::Found(..) | ExtractOutcome::MissingInObject | ExtractOutcome::Unresolvable
          if reading.is_complete() => {},
        | ExtractOutcome::Found(val, exhausted) => {
          let (own, outer): (Vec<_>, Vec<_>) = exhausted.into_iter().partition(|mark| mark.ends(stack));
          read_to_end.extend(outer);
          let merged = found.as_ref().map_or_else(|| val.clone(), |top| top.with_fallback(&val));
          if !own.is_empty() || matches!(layer, ConfigValue::Object(o) if o.value_kind() == ValueKind::ClosedObject) {
            return Ok(ExtractOutcome::Found(merged, read_to_end));
          }
          reading = reading.find(!matches!(merged.value_kind(), ValueKind::Object | ValueKind::Unresolved));
          found = Some(merged);
        },
        | ExtractOutcome::MissingInObject => {},
        | ExtractOutcome::HiddenByNonObject => {
          return Ok(match found {
            | Some(ConfigValue::Object(top)) => {
              ExtractOutcome::Found(ConfigValue::Object(top.hidden_from_lookup()), read_to_end)
            },
            | Some(top) => ExtractOutcome::Found(top, read_to_end),
            | None => ExtractOutcome::HiddenByNonObject,
          });
        },
        | ExtractOutcome::Unresolvable => return Ok(ExtractOutcome::Unresolvable),
        | ExtractOutcome::LeadsBack(place) => return Ok(ExtractOutcome::LeadsBack(place)),
      }
    }
    if reading.closes_cycle() {
      return Ok(ExtractOutcome::ClosesCycle);
    }
    Ok(found.map_or(ExtractOutcome::MissingInObject, |value| ExtractOutcome::Found(value, read_to_end)))
  }

  /// Follows `rest` in the value that the substitution `reference` stands for, at one place after the other.
  fn follow_substitution(
    &mut self,
    reference: Reference<'_>,
    rest: &[String],
    seen_links: &mut Vec<Link>,
  ) -> Result<ExtractOutcome, ConfigError> {
    let target = reference.target();
    match self.extract_from_substitution(reference, rest, seen_links) {
      | Ok(Some(outcome)) => Ok(outcome),
      | Ok(None) => {
        let path = reference.path_from_root()?;
        self.follow_substitution(Reference { from_root: Some(&path), ..reference }, rest, seen_links)
      },
      | Err(ConfigError::Cycle { chain })
        if !self.has_failed && decide_cycle(reference.optional, target, &chain) == CycleVerdict::OmitLink =>
      {
        Ok(ExtractOutcome::MissingInObject)
      },
      | Err(err) => Err(err),
    }
  }

  /// Follows `rest` at the current place of `reference`. Returns nothing when the path from the root is next.
  fn extract_from_substitution(
    &mut self,
    reference: Reference<'_>,
    rest: &[String],
    seen_links: &mut Vec<Link>,
  ) -> Result<Option<ExtractOutcome>, ConfigError> {
    let (sub_path, sub_opt) = (reference.target(), reference.optional);
    let layers_left = self.layers_left(self.visibility(sub_path.segments(), self.chain.start()).looks_back_from());
    let looks_back = layers_left.is_some();
    let link = Link { visit: Visit { path: sub_path.clone(), layers_left }, rest: rest.to_vec() };
    if seen_links.contains(&link) {
      if sub_opt {
        self.cut_links += 1;
        return Ok(Some(ExtractOutcome::MissingInObject));
      }
      return Err(ConfigError::Cycle { chain: build_seen_cycle_chain(seen_links, &link) });
    }
    if seen_links.len() >= self.options.max_depth() {
      return Err(ConfigError::ExpansionExceeded { limit: self.options.max_depth() as u64 });
    }
    seen_links.push(link);
    let around = replace(&mut self.walk_cut, CycleCut::new());
    let outcome = self.extract_below_substitution(reference, rest, seen_links);
    let holds_everywhere = self.walk_cut.end_visit(self.active_layers.len());
    self.walk_cut = around.join(self.walk_cut);
    seen_links.pop();
    match outcome? {
      | Some(ExtractOutcome::Found(value, exhausted)) => {
        let mut path = [sub_path.segments(), rest].concat();
        if self.keeps_entry_field(&value, &path, !rest.is_empty(), looks_back)? {
          let field = ConfigPath::from_segments(path)?;
          let copy = ConfigValue::Unresolved(Unresolved::Copied {
            field,
            value: Box::new(value),
            reading: CopiedReading::Entry,
          });
          return Ok(Some(ExtractOutcome::Found(copy, exhausted)));
        }
        let named = value.named_field(&path);
        let copy = match CopyForm::decide(value.is_free_of(&path), named, holds_everywhere) {
          | CopyForm::AsFound => value,
          | CopyForm::Reference => {
            if let Some(place) = self.visit_around(&path) {
              return Ok(Some(ExtractOutcome::LeadsBack(place)));
            }
            let is_whole = self.is_whole_value(&path, &exhausted);
            let reference = self.reference_to(path, sub_opt, &value)?;
            if is_whole {
              reference.set_apart()
            } else {
              reference
            }
          },
          | CopyForm::InItsField => value.copied_from(&mut path)?,
        };
        Ok(Some(ExtractOutcome::Found(copy, exhausted)))
      },
      | outcome => Ok(outcome),
    }
  }

  /// Whether `value`, which a lookup found for the field at `path`, is handed on with that field.
  fn keeps_entry_field(
    &self,
    value: &ConfigValue,
    path: &[String],
    is_inside: bool,
    looks_back: bool,
  ) -> Result<bool, ConfigError> {
    let is_reference = matches!(value, ConfigValue::Unresolved(Unresolved::Substitution { .. }));
    let visit = Visit { path: ConfigPath::from_segments(path.to_vec())?, layers_left: None };
    let is_visited = self.visit_ids.get(&visit).is_some_and(|&id| self.visit_stack.contains(id));
    Ok(CopiedEntry::keeps_its_field(is_reference, is_inside, looks_back, is_visited))
  }

  /// Only an optional link in the document can cut a cycle. A visit with fewer layers left can still
  /// resolve to an absent definition (`HOCON.md:630-642,714-717,849-853`).
  fn reference_to(
    &self,
    path: Vec<String>,
    link_is_optional: bool,
    value: &ConfigValue,
  ) -> Result<ConfigValue, ConfigError> {
    let visibility = self.visibility(&path, self.chain.start());
    let narrowed = visibility.looks_back_from().or(visibility.active_layer_inside());
    let visit = Visit { path: ConfigPath::from_segments(path)?, layers_left: self.layers_left(narrowed) };
    let active = self.visit_ids.get(&visit).is_some_and(|&id| self.visit_stack.contains(id));
    let optional = CopyForm::needs_optional_reference(link_is_optional, !active && value.may_be_omitted());
    Ok(ConfigValue::Unresolved(Unresolved::Substitution {
      path: visit.path,
      include_keys: 0,
      optional,
      list_suffix: false,
      origin: value.origin().clone(),
    }))
  }

  /// Whether what the outermost lookup found for the field at `path` has nothing below it. `exhausted` has the merge
  /// stacks that were read to their end on the way.
  fn is_whole_value(&self, path: &[String], exhausted: &[StackExhaustion]) -> bool {
    let Some(walk) = self.walks.first() else {
      return false;
    };
    exhausted.iter().any(|mark| {
      let layer = self.active_layers.get(mark.place());
      layer.is_some_and(|layer| mark.completes(*walk, path.starts_with(&layer.field)))
    })
  }

  fn extract_below_substitution(
    &mut self,
    reference: Reference<'_>,
    rest: &[String],
    seen_links: &mut Vec<Link>,
  ) -> Result<Option<ExtractOutcome>, ConfigError> {
    match self.lookup(reference, seen_links)? {
      | Lookup::NotAtInclude => Ok(None),
      | Lookup::Unresolvable => Ok(Some(ExtractOutcome::Unresolvable)),
      | Lookup::ClosesCycle => Ok(Some(ExtractOutcome::ClosesCycle)),
      | Lookup::LeadsBack(place) => Ok(Some(ExtractOutcome::LeadsBack(place))),
      | Lookup::Missing if reference.optional => Ok(Some(ExtractOutcome::MissingInObject)),
      | Lookup::Missing if self.options.allow_unresolved() => Ok(Some(ExtractOutcome::Unresolvable)),
      | Lookup::Missing => Err(unresolved_error(reference)),
      // What this lookup has read to its end is another path than the one that goes on with `rest`.
      | Lookup::Tree(raw_sub) | Lookup::Environment(raw_sub) => {
        let sub_path = reference.target();
        let path = [sub_path.segments(), rest].concat();
        let found = self.extract_path(&raw_sub, &path, sub_path.len(), seen_links)?;
        let place = self.visibility(sub_path.segments(), self.chain.start()).looks_back_from();
        let own = place.filter(|&place| !rest.is_empty() && self.active_layers[place].field == sub_path.segments());
        Ok(Some(match (found, own) {
          // `a = ${a}` has read all layers below the current one.
          | (ExtractOutcome::Found(value, mut exhausted), Some(place)) => {
            exhausted.push(StackExhaustion::below(place));
            ExtractOutcome::Found(value, exhausted)
          },
          | (other, _) => other,
        }))
      },
    }
  }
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
