// SPDX-License-Identifier: Apache-2.0
//! Reads the setup of `check-tests` for `workflows_domain::check_tests_setup`, which decides about
//! it.
use serde_json::Value;
use workflows_domain::check_tests_setup::{classify_action, classify_word, setup_fault, SetupAction, SetupFault};

use super::registry_cache::JobCache;

fn action(step: &Value) -> Option<&str> {
  step["uses"].as_str().map(|uses| uses.split('@').next().unwrap_or(uses))
}

pub(super) fn only_used_setup(steps: &[Value]) -> bool {
  let names: Vec<_> = steps.iter().filter_map(action).collect();
  let actions: Vec<_> = names.iter().copied().map(classify_action).collect();
  let texts: Vec<_> = steps.iter().filter_map(|step| step["run"].as_str()).flat_map(str::split_whitespace).collect();
  let words: Vec<_> = texts.iter().copied().map(classify_word).collect();
  let jobs_at = steps.iter().position(|step| action(step).map(classify_action) == Some(SetupAction::CargoBuildJobs));
  let cache = JobCache::read("check-tests", "check-tests-xtask", steps, jobs_at);
  match setup_fault(&actions, &words, cache.facts()) {
    | None => return true,
    | Some(SetupFault::UnusedAction(at)) => {
      eprintln!("check-tests uses {}, which none of its steps needs", names[at])
    },
    | Some(SetupFault::ShardTool(at)) => eprintln!("check-tests runs {}, which only the test shards need", texts[at]),
    | Some(SetupFault::Cache(fault)) => {
      cache.explain(fault);
      eprintln!("expected check-tests to cache only the registry of tools/xtask, before cargo-build-jobs");
    },
  }
  false
}
