// SPDX-License-Identifier: Apache-2.0

//! Fuzz target for the HOCON/JSON core parser (`Config::parse_str_with_budget` and
//! `ConfigValue::parse_str_with_budget`, #1007).
//!
//! Feeds arbitrary bytes as both raw UTF-8 (when valid) and lossy UTF-8, asserting that every
//! parse ends cleanly in `Ok`, `ConfigError::Parse`, or `ConfigError::WrongType` without panicking under bounded nesting,
//! byte, and token budgets. What parses is rendered with every combination of options and parsed again (#1024).

#![no_main]

use fraktor_config_domain::text::NestingBudget;
use fraktor_config_kernel::{render::RenderOptions, resolve::ResolveOptions, value::ConfigValue, Config, ConfigError};
use libfuzzer_sys::fuzz_target;

const MAX_INPUT: usize = 64 * 1024;

/// Text rendered with any options parses back to a tree that resolves alike, and a resolved tree comes back equal.
/// Parsing drops the layers of an unresolved merge that no lookup can reach, so only the second tree renders alike.
fn assert_render_round_trip(config: &Config) {
  // Indentation, comments, and escapes make the text longer than the input, so its budget is roomy.
  let budget = NestingBudget::new(64, 1 << 30, 1 << 24);
  let parse = |text: &str| Config::parse_str_with_budget(text, budget).expect("rendered text parses");
  let resolved = config.resolve_with(ResolveOptions::new().with_max_bytes(65_536).with_max_steps(2048)).ok();
  let concise = parse(&config.render(RenderOptions::concise())).to_string();
  for bits in 0..8u8 {
    let [formatted, origin_comments, json] = [1, 2, 4].map(|bit| bits & bit != 0);
    let options =
      RenderOptions::concise().with_formatted(formatted).with_origin_comments(origin_comments).with_json(json);
    let text = config.render(options);
    let again = parse(&text);
    assert!(!config.is_resolved() || again == *config, "{options:?}\n{text}");
    assert_eq!(again.to_string(), concise, "{options:?}\n{text}");
    assert!(resolved.as_ref().is_none_or(|resolved| again.resolve().as_ref() == Ok(resolved)), "{options:?}\n{text}");
  }
}

fn check_parse_oracle(text: &str, budget: NestingBudget) {
  match Config::parse_str_with_budget(text, budget) {
    | Ok(cfg) => {
      let rendered = cfg.to_string();
      assert!(rendered.starts_with('{') && rendered.ends_with('}'));
      assert_render_round_trip(&cfg);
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
