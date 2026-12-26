// SPDX-License-Identifier: Apache-2.0

//! Interned merge stacks and lookup scopes.

use alloc::{collections::BTreeMap, rc::Rc, string::String, vec, vec::Vec};
use core::ptr;

use fraktor_config_domain::resolve::{LookupRestriction, StackWindow};

use crate::{
  resolve::{layer::Layer, layer_stack::LayerStack},
  value::{ConfigPath, ConfigValue, Unresolved},
};

type Restrictions<'a> = BTreeMap<ConfigPath, (LookupRestriction, Rc<LayerStack<'a>>)>;

/// Scopes and merge stacks of one resolution. Scope [`ScopeTable::DOCUMENT`] has no restriction.
#[derive(Debug)]
pub(crate) struct ScopeTable<'a> {
  scopes: Vec<Rc<Restrictions<'a>>>,
  scope_ids: BTreeMap<Vec<(ConfigPath, bool, u32)>, u32>,
  stack_ids: BTreeMap<Vec<(u8, usize, u32)>, u32>,
  resolved_layers: usize,
}

impl<'a> ScopeTable<'a> {
  pub(crate) const DOCUMENT: u32 = 0;

  pub(crate) fn new() -> Self {
    let mut table =
      Self { scopes: Vec::new(), scope_ids: BTreeMap::new(), stack_ids: BTreeMap::new(), resolved_layers: 0 };
    table.intern_scope(BTreeMap::new());
    table
  }

  pub(crate) fn stack(
    &mut self,
    path: ConfigPath,
    addressable: bool,
    mut layers: Vec<Layer<'a>>,
  ) -> Rc<LayerStack<'a>> {
    if let Some(last) = layers.iter().position(Layer::hides_layers_below) {
      layers.truncate(last + 1);
    }
    let restricted = layers.iter().any(|layer| match layer {
      | Layer::Written { scope, .. } => *scope != Self::DOCUMENT,
      | Layer::Copied(inner) => inner.restricted,
      | Layer::Resolved { .. } => false,
    });
    let id = match layers.as_slice() {
      | [Layer::Copied(inner)] => inner.id,
      | _ => {
        let key = layers.iter().map(|layer| match layer {
          | Layer::Written { value, scope } => (0, ptr::from_ref(*value) as usize, *scope),
          | Layer::Copied(inner) => (1, 0, inner.id),
          | Layer::Resolved { id, .. } => (2, *id, 0),
        });
        let next = self.stack_ids.len() as u32;
        *self.stack_ids.entry(key.collect()).or_insert(next)
      },
    };
    Rc::new(LayerStack { id, path, addressable, restricted, layers })
  }

  /// Returns the id of the merge stack with the definitions of `stack` and no restriction, when that
  /// merge stack exists.
  pub(crate) fn unrestricted_id(&self, stack: &LayerStack<'a>) -> Option<u32> {
    if !stack.restricted {
      return Some(stack.id);
    }
    if let [Layer::Copied(inner)] = stack.layers.as_slice() {
      return self.unrestricted_id(inner);
    }
    let mut key = Vec::with_capacity(stack.layers.len());
    for layer in &stack.layers {
      key.push(match layer {
        | Layer::Written { value, .. } => (0, ptr::from_ref(*value) as usize, Self::DOCUMENT),
        | Layer::Copied(inner) => (1, 0, self.unrestricted_id(inner)?),
        | Layer::Resolved { id, .. } => (2, *id, 0),
      });
    }
    self.stack_ids.get(&key).copied()
  }

  /// Returns the merge stack of a written field value.
  pub(crate) fn written(
    &mut self,
    path: ConfigPath,
    addressable: bool,
    value: &'a ConfigValue,
    scope: u32,
  ) -> Rc<LayerStack<'a>> {
    let layers = match value {
      | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => {
        layers.iter().map(|value| Layer::Written { value, scope }).collect()
      },
      | _ => vec![Layer::Written { value, scope }],
    };
    self.stack(path, addressable, layers)
  }

  pub(crate) fn resolved(&mut self, path: ConfigPath, addressable: bool, value: ConfigValue) -> Rc<LayerStack<'a>> {
    self.resolved_layers += 1;
    let layer = Layer::Resolved { id: self.resolved_layers, value: Rc::new(value) };
    self.stack(path, addressable, vec![layer])
  }

  /// Restricts lookups of the field of `stack` to the definitions below the one at `index`.
  pub(crate) fn below(&mut self, stack: &LayerStack<'a>, index: usize, scope: u32, whole_field: bool) -> u32 {
    let window = StackWindow::below(index, stack.layers.len());
    if window.is_empty() || !stack.addressable {
      return scope;
    }
    let layers = stack.layers[window.start()..window.end()].to_vec();
    let visible = self.stack(stack.path.clone(), true, layers);
    let restriction = if whole_field {
      LookupRestriction::whole_field(visible.layers.len())
    } else {
      LookupRestriction::subtree(visible.layers.len())
    };
    let mut restrictions = self.scopes[scope as usize].as_ref().clone();
    narrow(&mut restrictions, stack.path.clone(), restriction, visible);
    self.intern_scope(restrictions)
  }

  /// Returns the restricted merge stack that answers a lookup of `segments`, and the segments left.
  pub(crate) fn restriction_for<'p>(
    &mut self,
    segments: &'p [String],
    scope: u32,
  ) -> Option<(Rc<LayerStack<'a>>, &'p [String])> {
    let restrictions = Rc::clone(&self.scopes[scope as usize]);
    let (path, (_, visible)) = restrictions
      .iter()
      .filter(|(path, (restriction, _))| {
        segments.starts_with(path.segments()) && restriction.covers(segments.len() - path.len())
      })
      .max_by_key(|(path, _)| path.len())?;
    Some((self.enter_scope(visible, scope), &segments[path.len()..]))
  }

  /// Adds the restrictions of `scope` to every definition of `stack`.
  fn enter_scope(&mut self, stack: &Rc<LayerStack<'a>>, scope: u32) -> Rc<LayerStack<'a>> {
    let mut layers = Vec::with_capacity(stack.layers.len());
    for layer in &stack.layers {
      layers.push(match layer {
        | Layer::Written { value, scope: own } => Layer::Written { value, scope: self.join(*own, scope) },
        | Layer::Copied(inner) => Layer::Copied(self.enter_scope(inner, scope)),
        | resolved @ Layer::Resolved { .. } => resolved.clone(),
      });
    }
    self.stack(stack.path.clone(), stack.addressable, layers)
  }

  fn join(&mut self, left: u32, right: u32) -> u32 {
    if left == right || left == Self::DOCUMENT {
      return right;
    }
    let mut restrictions = self.scopes[left as usize].as_ref().clone();
    for (path, (restriction, visible)) in self.scopes[right as usize].iter() {
      narrow(&mut restrictions, path.clone(), *restriction, Rc::clone(visible));
    }
    self.intern_scope(restrictions)
  }

  fn intern_scope(&mut self, restrictions: Restrictions<'a>) -> u32 {
    let key = restrictions
      .iter()
      .map(|(path, (restriction, visible))| (path.clone(), restriction.covers(1), visible.id))
      .collect();
    let next = self.scopes.len() as u32;
    let id = *self.scope_ids.entry(key).or_insert(next);
    if id == next {
      self.scopes.push(Rc::new(restrictions));
    }
    id
  }
}

/// Replaces the restriction of `path` when the new one shows less of the same merge stack.
///
/// Layer counts of unrelated stacks do not compare. A shorter one of them can show a definition that
/// the current restriction hides, so the current one stays.
fn narrow<'a>(
  restrictions: &mut Restrictions<'a>,
  path: ConfigPath,
  restriction: LookupRestriction,
  visible: Rc<LayerStack<'a>>,
) {
  if restrictions
    .get(&path)
    .is_none_or(|(current, shown)| restriction.narrows(*current) && shown.ends_with_definitions_of(&visible))
  {
    restrictions.insert(path, (restriction, visible));
  }
}
