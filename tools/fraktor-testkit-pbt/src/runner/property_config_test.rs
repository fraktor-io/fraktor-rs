// SPDX-License-Identifier: Apache-2.0

use std::path::PathBuf;

use super::PropertyConfig;
use crate::shrink::ShrinkBudget;

#[test]
fn defaults_and_builders_work() {
  let budget = ShrinkBudget::new(100, 20);
  let config = PropertyConfig::new("my_prop", 0x1000)
    .with_cases(16)
    .with_steps_per_case(80)
    .with_shrink_budget(budget)
    .with_persist_path("out/failure.pbt");
  assert_eq!(config.property_name(), "my_prop");
  assert_eq!(config.base_seed(), 0x1000);
  assert_eq!(config.seed_for_case(3), 0x1003);
  assert_eq!(config.cases(), 16);
  assert_eq!(config.steps_per_case(), 80);
  assert_eq!(config.shrink_budget(), budget);
  assert_eq!(config.persist_path(), Some(&PathBuf::from("out/failure.pbt")));
}

#[test]
fn overrides_select_single_seed_and_persist_dir() {
  let config = PropertyConfig::new("double/linked list", 1).with_cases(64).apply_overrides(
    Some("0xDEADBEEF"),
    None,
    Some("50"),
    Some("tmp-dir"),
  );
  assert_eq!(config.base_seed(), 0xDEAD_BEEF);
  assert_eq!(config.cases(), 1);
  assert_eq!(config.steps_per_case(), 50);
  assert_eq!(config.persist_path(), Some(&PathBuf::from("tmp-dir/double_linked_list.pbt")));

  let multi = PropertyConfig::new("p", 1).apply_overrides(Some("42"), Some("8"), None, None);
  assert_eq!(multi.base_seed(), 42);
  assert_eq!(multi.cases(), 8);
}
