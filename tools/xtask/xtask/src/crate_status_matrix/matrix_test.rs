// SPDX-License-Identifier: Apache-2.0
use super::{
  super::sources::{Crate, LeanTarget, Spec},
  *,
};

const GROUPS: [&str; 8] = [
  "actor/bundle fraktor-actor",
  "actor/testkit fraktor-testkit",
  "actor-typed/kernel fraktor-actor-typed-kernel",
  "actor-typed/testkit fraktor-testkit-typed",
  "cluster/domain fraktor-cluster-domain",
  "cluster-sharding/domain fraktor-cluster-sharding-domain",
  "persistence/bundle fraktor-persistence",
  "persistence-typed/kernel fraktor-persistence-typed-kernel",
];

fn crates(entries: &[&str]) -> Vec<Crate> {
  let parse = |entry: &&str| {
    let (path, package) = entry.split_once(' ').unwrap();
    let (group, role) = path.split_once('/').unwrap();
    Crate { group: group.to_owned(), role: role.to_owned(), package: package.to_owned() }
  };
  entries.iter().map(parse).collect()
}

fn suite(module: &str, status: Status, passing_cases: u32, package: Option<&str>) -> Suite {
  Suite { module: module.to_owned(), status, passing_cases, package: package.map(str::to_owned) }
}

fn evidence<'a>(matrix: &'a Matrix, group: &str) -> &'a Evidence {
  &matrix.groups.iter().find(|found| found.name == group).unwrap().evidence
}

/// The group that gets the only suite of `module`.
fn owner(entries: &[&str], module: &str, package: Option<&str>) -> Option<String> {
  let suites = vec![suite(module, Status::Green, 1, package)];
  let matrix = Matrix::new(Sources { crates: crates(entries), suites, ..Sources::default() });
  assert_eq!(matrix.total.suites.green, 1);
  let owners: Vec<_> = matrix.groups.iter().filter(|group| group.evidence.suites.green == 1).collect();
  assert_eq!(owners.len() as u32 + matrix.unassigned.suites.green, 1);
  owners.first().map(|group| group.name.clone())
}

#[test]
fn a_module_goes_to_the_most_specific_group_that_its_name_covers() {
  for (module, group) in [
    ("actor", "actor"),
    ("actor-tests", "actor"),
    ("actor-typed-tests", "actor-typed"),
    ("actor-testkit-typed", "actor-typed"),
    ("cluster-metrics", "cluster"),
    ("cluster-typed", "cluster"),
    ("cluster-sharding-typed", "cluster-sharding"),
    ("persistence-query", "persistence"),
    ("persistence-typed-tests", "persistence-typed"),
  ] {
    assert_eq!(owner(&GROUPS, module, None).as_deref(), Some(group), "{module}");
  }
}

#[test]
fn a_group_that_is_split_off_later_takes_over_its_modules() {
  let split = [
    &GROUPS[..],
    &[
      "actor-typed-testkit/bundle fraktor-actor-typed-testkit",
      "persistence-query/kernel fraktor-persistence-query-kernel",
    ],
  ]
  .concat();
  assert_eq!(owner(&split, "actor-testkit-typed", None).as_deref(), Some("actor-typed-testkit"));
  assert_eq!(owner(&split, "persistence-query", None).as_deref(), Some("persistence-query"));
  assert_eq!(owner(&split, "persistence", None).as_deref(), Some("persistence"));
}

#[test]
fn a_module_that_names_no_group_goes_to_the_crate_that_ports_it() {
  assert_eq!(owner(&GROUPS, "testkit", Some("fraktor-testkit")).as_deref(), Some("actor"));
  assert_eq!(owner(&GROUPS, "testkit", None), None);
  assert_eq!(owner(&GROUPS, "testkit", Some("fraktor-unknown")), None);
}

#[test]
fn suites_of_one_module_stay_together() {
  let suites = vec![
    suite("testkit", Status::Green, 2, Some("fraktor-testkit")),
    suite("testkit", Status::Red, 1, Some("fraktor-testkit")),
    suite("testkit", Status::Green, 4, Some("fraktor-testkit-typed")),
    suite("testkit", Status::Unported, 0, None),
  ];
  let matrix = Matrix::new(Sources { crates: crates(&GROUPS), suites, ..Sources::default() });
  assert_eq!(evidence(&matrix, "actor").suites, Suites { green: 2, red: 1, unported: 1, ..Suites::default() });
  assert_eq!(evidence(&matrix, "actor").passing, 7);
  assert_eq!(evidence(&matrix, "actor-typed").suites, Suites::default());
}

#[test]
fn suites_left_out_on_purpose_do_not_lower_the_coverage() {
  let states = [Status::Green, Status::Red, Status::Unported, Status::NotBuilt, Status::DoNotPort, Status::DoNotPort];
  let suites = states.map(|status| suite("actor", status, 0, None)).into();
  let matrix = Matrix::new(Sources { crates: crates(&GROUPS), suites, ..Sources::default() });
  let suites = evidence(&matrix, "actor").suites;
  assert_eq!(suites, Suites { green: 1, red: 1, unported: 1, not_built: 1, do_not_port: 2 });
  assert_eq!(suites.coverage(), Coverage { green: 1, counted: 3 });

  let suites = vec![suite("actor", Status::DoNotPort, 0, None), suite("actor", Status::NotBuilt, 0, None)];
  let matrix = Matrix::new(Sources { crates: crates(&GROUPS), suites, ..Sources::default() });
  assert_eq!(evidence(&matrix, "actor").suites.coverage(), Coverage::default());
}

#[test]
fn a_lean_target_of_two_groups_counts_in_both_and_once_in_the_total() {
  let target = |name: &str, groups: &[&str]| LeanTarget {
    name: name.to_owned(),
    groups: groups.iter().map(|group| (*group).to_owned()).collect(),
  };
  let lean_targets = vec![target("Both", &["actor", "actor-typed"]), target("One", &["actor"]), target("Shared", &[])];
  let matrix = Matrix::new(Sources { crates: crates(&GROUPS), lean_targets, ..Sources::default() });
  assert_eq!(evidence(&matrix, "actor").lean_targets.len(), 2);
  assert_eq!(evidence(&matrix, "actor-typed").lean_targets.len(), 1);
  assert_eq!(matrix.unassigned.lean_targets.len(), 1);
  assert_eq!(matrix.total.lean_targets.len(), 3);
}

#[test]
fn examples_and_specs_count_for_their_group() {
  let examples = ["actor/typed", "actor/classic", "actor/adaptor", "actor/typed", "wasm"].map(str::to_owned).into();
  let specs = [("actor", true), ("actor", false), ("gone", true)]
    .map(|(group, interface)| Spec { group: group.to_owned(), interface })
    .into();
  let matrix = Matrix::new(Sources { crates: crates(&GROUPS), examples, specs, ..Sources::default() });
  assert_eq!(evidence(&matrix, "actor-typed").examples, 2);
  assert_eq!(evidence(&matrix, "actor").examples, 2);
  assert_eq!((matrix.unassigned.examples, matrix.total.examples), (1, 5));
  assert_eq!(matrix.areas["actor/typed"], 2);
  assert_eq!((evidence(&matrix, "actor").interfaces, evidence(&matrix, "actor").specs), (1, 2));
  assert_eq!((matrix.unassigned.specs, matrix.total.interfaces, matrix.total.specs), (1, 2, 3));
}

#[test]
fn groups_are_ordered_by_maturity_and_name_for_any_input_order() {
  let names = |entries: &[&str]| {
    let examples = vec!["persistence".to_owned()];
    let matrix = Matrix::new(Sources { crates: crates(entries), examples, ..Sources::default() });
    matrix.groups.iter().map(|group| (group.name.clone(), group.maturity)).collect::<Vec<_>>()
  };
  let reversed: Vec<_> = GROUPS.iter().rev().copied().collect();
  let expected = [
    ("persistence", Maturity::Beta),
    ("actor", Maturity::InProgress),
    ("actor-typed", Maturity::InProgress),
    ("persistence-typed", Maturity::InProgress),
    ("cluster", Maturity::DomainOnly),
    ("cluster-sharding", Maturity::DomainOnly),
  ]
  .map(|(name, maturity)| (name.to_owned(), maturity));
  assert_eq!(names(&GROUPS), expected);
  assert_eq!(names(&reversed), expected);
}
