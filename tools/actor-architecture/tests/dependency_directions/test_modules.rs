// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::{btree_map::Entry, BTreeMap, BTreeSet},
  fs,
};

use archunit::{CargoProject, DependencyReference, ImportKind};
use syn::{spanned::Spanned, Attribute, Item};

use super::{cfg_predicate, test_source, ActorCrateLayout};

pub(super) struct ProductionModules<'a> {
  pub(super) files: BTreeSet<&'a str>,
  pub(super) violations: Vec<String>,
}

pub(super) fn production_modules<'a>(
  project: &'a CargoProject,
  references: &'a [DependencyReference],
  layout: &ActorCrateLayout,
) -> ProductionModules<'a> {
  let mut findings = Vec::new();
  let mut pending = Vec::new();
  for target in project.targets().iter().filter(|target| !target.is_dev_only()) {
    let file = target.source().identifier();
    if layout.actor_crate(file).is_none() {
      continue;
    }
    if test_source(file) {
      findings.push(format!("{file}: non-test Cargo target uses a test source file"));
    } else {
      pending.push(file);
    }
  }

  let mut imports = BTreeMap::<_, BTreeSet<_>>::new();
  for reference in references.iter().filter(|reference| reference.kind() == ImportKind::Mod) {
    let source = reference.source();
    if let Some(target) = reference.internal_target() {
      let module = reference.referenced_path().rsplit("::").next().expect("module name");
      imports.entry(source).or_default().insert((reference.line(), module, target));
    }
  }

  let mut files = BTreeSet::new();
  while let Some(file) = pending.pop() {
    if !files.insert(file) {
      continue;
    }
    let Some(imports) = imports.get(file) else { continue };
    let source = fs::read_to_string(project.root().join(file)).expect("read module declarations");
    let parsed = syn::parse_file(&source).expect("parse module declarations");
    let mut declarations = ModuleDeclarations::default();
    declarations.inspect(&parsed.items, &mut Vec::new());
    findings.extend(declarations.duplicates.iter().map(|(first, line, name)| {
      format!(
        "{file}:{line}: ArchUnitRust cannot inspect repeated module {name} (first declaration at line {first}); put cfg on items within one module"
      )
    }));
    for &(line, module, target) in imports {
      if target == file || declarations.test_only.get(&(line, module.to_owned())) == Some(&true) {
        continue;
      }
      if test_source(target) {
        findings.push(format!("{file}:{line}: module {target} must be gated by cfg(test)"));
      } else {
        pending.push(target);
      }
    }
  }
  ProductionModules { files, violations: findings }
}

#[derive(Default)]
struct ModuleDeclarations {
  test_only: BTreeMap<(usize, String), bool>,
  duplicates: Vec<(usize, usize, String)>,
}

impl ModuleDeclarations {
  fn inspect<'a>(&mut self, items: &'a [Item], cfgs: &mut Vec<&'a Attribute>) {
    let mut siblings = BTreeMap::new();
    for item in items {
      let Item::Mod(module) = item else { continue };
      let enclosing = cfgs.len();
      cfgs.extend(module.attrs.iter().filter(|attr| attr.path().is_ident("cfg")));
      let guarded = cfg_predicate::requires_test(cfgs);
      let line = module.span().start().line;
      let name = module.ident.to_string();
      self.test_only.entry((line, name.clone())).and_modify(|previous| *previous &= guarded).or_insert(guarded);
      match siblings.entry(name) {
        | Entry::Vacant(entry) => {
          entry.insert((line, guarded));
        },
        | Entry::Occupied(mut entry) => {
          let (first, all_test_only) = entry.get_mut();
          *all_test_only &= guarded;
          if !*all_test_only {
            let first = *first;
            self.duplicates.push((first, line, entry.key().clone()));
          }
        },
      }
      if let Some((_, children)) = &module.content {
        self.inspect(children, cfgs);
      }
      cfgs.truncate(enclosing);
    }
  }
}
