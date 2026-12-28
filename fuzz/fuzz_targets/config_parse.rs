// SPDX-License-Identifier: Apache-2.0

//! Fuzz target for the HOCON/JSON core parser (`Config::parse_str_with_budget` and
//! `ConfigValue::parse_str_with_budget`, #1007).
//!
//! Feeds arbitrary bytes as both raw UTF-8 (when valid) and lossy UTF-8, asserting that every
//! parse ends cleanly in `Ok`, `ConfigError::Parse`, or `ConfigError::WrongType` without panicking under bounded nesting,
//! byte, and token budgets.

#![no_main]

use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};
use fraktor_config_kernel_domain::text::NestingBudget;
use libfuzzer_sys::fuzz_target;

const MAX_INPUT: usize = 64 * 1024;

fn check_parse_oracle(text: &str, budget: NestingBudget) {
  match Config::parse_str_with_budget(text, budget) {
    | Ok(cfg) => {
      let rendered = cfg.to_string();
      assert!(rendered.starts_with('{') && rendered.ends_with('}'));
    },
    | Err(ConfigError::Parse { .. } | ConfigError::WrongType { .. }) => {},
    | Err(other) => panic!("unexpected error kind from Config::parse_str_with_budget: {other:?}"),
  }
  match ConfigValue::parse_str_with_budget(text, budget) {
    | Ok(val) => {
      let rendered = val.render_json();
      assert!(!rendered.is_empty());
    },
    | Err(ConfigError::Parse { .. } | ConfigError::WrongType { .. }) => {},
    | Err(other) => panic!("unexpected error kind from ConfigValue::parse_str_with_budget: {other:?}"),
  }
}

fuzz_target!(|data: &[u8]| {
  if data.len() > MAX_INPUT {
    return;
  }
  let standard = NestingBudget::new(32, MAX_INPUT as u64, 16_384);
  let tight = NestingBudget::new(4, 64, 32);
  if let Ok(text) = core::str::from_utf8(data) {
    check_parse_oracle(text, standard);
    check_parse_oracle(text, tight);
  } else {
    let lossy = String::from_utf8_lossy(data);
    check_parse_oracle(&lossy, standard);
    check_parse_oracle(&lossy, tight);
  }
});
