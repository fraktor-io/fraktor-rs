// SPDX-License-Identifier: Apache-2.0
//! Assigns every fact of the sources to a crate group and adds the facts up. Facts that belong to
//! no group stay visible in a row of their own, so the rows always add up to the total.

use std::collections::{BTreeMap, BTreeSet};

use crate_boundary_domain::maturity::{classify, Coverage, Layers, Maturity};

use super::sources::{Sources, Status, Suite};

#[cfg(test)]
#[path = "matrix_test.rs"]
mod tests;

#[derive(Debug)]
pub(super) struct Matrix {
  /// The most mature group first, then by name.
  pub(super) groups: Vec<Group>,
  pub(super) unassigned: Evidence,
  pub(super) total: Evidence,
  /// The number of runnable examples in every directory below `examples/examples/`.
  pub(super) areas: BTreeMap<String, u32>,
}

#[derive(Debug)]
pub(super) struct Group {
  pub(super) name: String,
  pub(super) maturity: Maturity,
  pub(super) roles: BTreeSet<String>,
  pub(super) evidence: Evidence,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Evidence {
  pub(super) suites: Suites,
  pub(super) passing: u32,
  pub(super) interfaces: u32,
  pub(super) specs: u32,
  /// Names instead of a number, because one target can verify files of two groups.
  pub(super) lean_targets: BTreeSet<String>,
  pub(super) examples: u32,
}

/// The number of reference suites in each state.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct Suites {
  pub(super) green: u32,
  pub(super) red: u32,
  pub(super) unported: u32,
  pub(super) not_built: u32,
  pub(super) do_not_port: u32,
}

impl Suites {
  fn add(&mut self, status: Status) {
    let count = match status {
      | Status::Green => &mut self.green,
      | Status::Red => &mut self.red,
      | Status::Unported => &mut self.unported,
      | Status::NotBuilt => &mut self.not_built,
      | Status::DoNotPort => &mut self.do_not_port,
    };
    *count += 1;
  }

  /// The pass rate of the ledger (`ledger/tools/rollup.py`): suites that are not built or not
  /// ported on purpose are no part of the denominator.
  pub(super) fn coverage(self) -> Coverage {
    Coverage { green: self.green, counted: self.green + self.red + self.unported }
  }
}

/// The evidence of every group, of the facts without a group, and of all facts.
struct Tally {
  groups: BTreeMap<String, Evidence>,
  unassigned: Evidence,
  total: Evidence,
}

impl Tally {
  fn add(&mut self, group: Option<&str>, change: impl Fn(&mut Evidence)) {
    change(group.and_then(|group| self.groups.get_mut(group)).unwrap_or(&mut self.unassigned));
    change(&mut self.total);
  }
}

impl Matrix {
  pub(super) fn new(sources: Sources) -> Self {
    let mut roles: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut packages = BTreeMap::new();
    for found in &sources.crates {
      roles.entry(found.group.clone()).or_default().insert(found.role.clone());
      packages.insert(found.package.as_str(), found.group.as_str());
    }
    let names: BTreeSet<&str> = roles.keys().map(String::as_str).collect();
    let mut tally = Tally {
      groups: roles.keys().map(|group| (group.clone(), Evidence::default())).collect(),
      unassigned: Evidence::default(),
      total: Evidence::default(),
    };

    let modules = module_groups(&sources.suites, &names, &packages);
    for suite in &sources.suites {
      tally.add(modules.get(suite.module.as_str()).copied(), |evidence| {
        evidence.suites.add(suite.status);
        evidence.passing += suite.passing_cases;
      });
    }
    for spec in &sources.specs {
      tally.add(Some(&spec.group), |evidence| {
        evidence.specs += 1;
        evidence.interfaces += u32::from(spec.interface);
      });
    }
    for target in &sources.lean_targets {
      let known: Vec<_> = target.groups.iter().map(String::as_str).filter(|group| names.contains(group)).collect();
      let owners = if known.is_empty() { vec![None] } else { known.into_iter().map(Some).collect() };
      for owner in owners {
        tally.add(owner, |evidence| {
          evidence.lean_targets.insert(target.name.clone());
        });
      }
    }
    let mut areas = BTreeMap::new();
    for area in sources.examples {
      tally.add(area_group(&area, &names), |evidence| evidence.examples += 1);
      *areas.entry(area).or_insert(0) += 1;
    }

    let evidence = roles.into_iter().zip(tally.groups.into_values());
    let mut groups: Vec<_> = evidence.map(|((name, roles), evidence)| Group::new(name, roles, evidence)).collect();
    groups.sort_by(|left, right| (left.maturity, &left.name).cmp(&(right.maturity, &right.name)));
    Self { groups, unassigned: tally.unassigned, total: tally.total, areas }
  }
}

impl Group {
  fn new(name: String, roles: BTreeSet<String>, evidence: Evidence) -> Self {
    let maturity = classify(layers(&roles), evidence.suites.coverage(), evidence.examples);
    Self { name, maturity, roles, evidence }
  }
}

fn layers(roles: &BTreeSet<String>) -> Layers {
  if roles.contains("bundle") {
    Layers::Bundled
  } else if roles.iter().all(|role| role == "domain") {
    Layers::DomainOnly
  } else {
    Layers::Partial
  }
}

/// The group of every module that has one. All suites of a module go to the same group.
fn module_groups<'a>(
  suites: &'a [Suite],
  groups: &BTreeSet<&'a str>,
  packages: &BTreeMap<&'a str, &'a str>,
) -> BTreeMap<&'a str, &'a str> {
  let mut porting: BTreeMap<&str, BTreeMap<&str, u32>> = BTreeMap::new();
  for suite in suites {
    let porters = porting.entry(&suite.module).or_default();
    if let Some(group) = suite.package.as_deref().and_then(|package| packages.get(package)) {
      *porters.entry(group).or_default() += 1;
    }
  }
  let group = |(module, porters): (&'a str, BTreeMap<&'a str, u32>)| {
    let named = named_group(module, groups);
    let most = porters.into_iter().rev().max_by_key(|(_, suites)| *suites).map(|(group, _)| group);
    named.or(most).map(|group| (module, group))
  };
  porting.into_iter().filter_map(group).collect()
}

/// The group with the most words that are all words of the module: `actor-testkit-typed` is of
/// `actor-typed`, and of `actor-typed-testkit` once that group exists. Between two groups with the
/// same number of words, the one that starts the module name wins, then the first by name.
fn named_group<'a>(module: &str, groups: &BTreeSet<&'a str>) -> Option<&'a str> {
  let words: BTreeSet<&str> = module.split('-').collect();
  let matching = groups.iter().rev().filter(|group| group.split('-').all(|word| words.contains(word)));
  matching.max_by_key(|group| (group.split('-').count(), module.starts_with(**group))).copied()
}

/// `actor/typed` is of `actor-typed`, and `actor/adaptor` of `actor`: the longest leading part of
/// the area that names a group.
fn area_group<'a>(area: &str, groups: &BTreeSet<&'a str>) -> Option<&'a str> {
  let parts: Vec<&str> = area.split('/').collect();
  (1..=parts.len()).rev().find_map(|length| groups.get(parts[..length].join("-").as_str()).copied())
}
