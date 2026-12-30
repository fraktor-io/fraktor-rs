// SPDX-License-Identifier: Apache-2.0

//! Checks the folder of every example, and the Classic and Typed pairs that both README files list.

use std::{collections::BTreeSet, path::Path};

use crate::example_inventory::{example_name, manifest_dir, read, relative_stems};

/// The folders below `examples/examples/` that may hold examples.
const FOLDERS: [&str; 9] = [
  "actor/adaptor",
  "actor/classic",
  "actor/typed",
  "coordination",
  "edge",
  "persistence/typed",
  "remote",
  "stream/classic",
  "stream/typed",
];

/// Pairs whose names differ only in the `classic_` or `typed_` prefix.
const SAME_NAME: [&str; 18] = [
  "aggregator",
  "consistent_hashing_router",
  "coordinated_shutdown",
  "dispatcher_selection",
  "fsm_buncher",
  "graceful_stop",
  "hotswap_become",
  "iot_tutorial",
  "logging",
  "mailbox_selection",
  "mini_bank_account",
  "mini_chatroom",
  "mini_rate_limiter",
  "per_session_child",
  "receive_timeout",
  "scheduler",
  "supervision_strategies",
  "tail_chopping",
];

/// Pairs that serve the same purpose under different names.
const DIFFERENT_NAME: [(&str, &str); 9] = [
  ("classic_01_hello", "typed_intro_hello_world"),
  ("classic_02_request_response_ask", "typed_request_response"),
  ("classic_backoff_supervisor", "typed_supervision_backoff"),
  ("classic_event_stream_dead_letter", "typed_event_stream"),
  ("classic_lifecycle_stop_watch", "typed_lifecycle_watch"),
  ("classic_pipe_to", "typed_pipe_to_self"),
  ("classic_router_pool_group", "typed_routers"),
  ("classic_stash_protocol", "typed_stash_buffer"),
  ("classic_timers", "typed_timer_buncher"),
];

/// Pairs where each model meets the same need with a mechanism of its own.
const DIFFERENT_MECHANISM: [(&str, &str); 2] =
  [("classic_03_selection_identify", "typed_receptionist"), ("classic_event_bus", "typed_pubsub_topic")];

const CLASSIC_ONLY: [&str; 12] = [
  "classic_custom_routing_logic",
  "classic_fault_handling_sample",
  "classic_worker_pool",
  "stream_custom_graph_stage_sample",
  "stream_graph_dsl",
  "stream_io_framing_compression",
  "stream_kill_switch_hub",
  "stream_linear_operators_cookbook",
  "stream_materializer_attributes_sample",
  "stream_quickstart_sample",
  "stream_supervision_error_handling",
  "stream_tcp_echo",
];

const TYPED_ONLY: [&str; 16] = [
  "persistence_durable_state_typed",
  "persistence_event_sourced_typed",
  "stream_typed_actor_flow_ask",
  "stream_typed_actor_sink_ack",
  "stream_typed_actor_source_backpressure",
  "stream_typed_interop",
  "stream_typed_pubsub_materializer",
  "typed_actor_ask",
  "typed_actor_ask_with_status",
  "typed_adapted_response",
  "typed_behavior_interceptor",
  "typed_standalone_ask",
  "typed_standalone_ask_with_status",
  "typed_style_guide",
  "typed_supervision_bubbling",
  "typed_supervision_lifecycle",
];

fn owned(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
  pairs.iter().map(|(classic, typed)| (classic.to_string(), typed.to_string())).collect()
}

fn same_name_pairs() -> Vec<(String, String)> {
  SAME_NAME.iter().map(|purpose| (format!("classic_{purpose}"), format!("typed_{purpose}"))).collect()
}

fn declared_pairs() -> Vec<(String, String)> {
  [same_name_pairs(), owned(&DIFFERENT_NAME), owned(&DIFFERENT_MECHANISM)].concat()
}

fn folder(stem: &str) -> &str {
  stem.rsplit_once('/').map_or("", |(folder, _)| folder)
}

fn examples_of_role(stems: &BTreeSet<String>, role: &str) -> BTreeSet<String> {
  stems
    .iter()
    .filter(|stem| folder(stem).ends_with(&format!("/{role}")))
    .map(|stem| example_name(stem).to_string())
    .collect()
}

/// Lists every example of `role` that `declared` misses, names twice, or names without a file.
fn role_violations(role: &str, on_disk: &BTreeSet<String>, declared: &[String]) -> Vec<String> {
  let unique: BTreeSet<String> = declared.iter().cloned().collect();
  let mut violations: Vec<String> =
    on_disk.difference(&unique).map(|name| format!("`{name}` is in no pair and not in the {role}-only list")).collect();
  violations.extend(unique.difference(on_disk).map(|name| format!("`{name}` is no {role} example")));
  violations.extend(
    unique
      .iter()
      .filter(|name| declared.iter().filter(|other| other == name).count() > 1)
      .map(|name| format!("`{name}` is declared more than once")),
  );
  violations
}

/// Returns the example names linked in each table row of the section that starts at `anchor`.
fn linked_rows(readme: &str, anchor: &str) -> Vec<Vec<String>> {
  let marker = format!("<a id=\"{anchor}\"></a>");
  let (_, section) = readme.split_once(&marker).unwrap_or_else(|| panic!("README has no `{marker}`"));
  section
    .lines()
    .skip_while(|line| !line.starts_with('|'))
    .take_while(|line| line.starts_with('|'))
    .map(|row| {
      row
        .split("](examples/")
        .skip(1)
        .filter_map(|link| link.split_once(".rs)"))
        .map(|(stem, _)| example_name(stem).to_string())
        .collect::<Vec<_>>()
    })
    .filter(|names| !names.is_empty())
    .collect()
}

fn sorted_rows(pairs: Vec<(String, String)>) -> Vec<Vec<String>> {
  let mut rows: Vec<Vec<String>> = pairs.into_iter().map(|(classic, typed)| vec![classic, typed]).collect();
  rows.sort();
  rows
}

fn assert_readme_lists(path: &Path, anchor: &str, expected: Vec<Vec<String>>) {
  let mut rows = linked_rows(&read(path), anchor);
  rows.sort();
  assert_eq!(rows, expected, "{}: the `{anchor}` table differs from the declared mapping", path.display());
}

#[test]
fn every_example_is_in_a_known_folder() {
  for stem in relative_stems(&manifest_dir().join("examples"), "rs") {
    assert!(FOLDERS.contains(&folder(&stem)), "`{stem}` is in none of the folders {FOLDERS:?}");
  }
}

#[test]
fn every_classic_and_typed_example_is_paired_or_listed_as_single() {
  let stems = relative_stems(&manifest_dir().join("examples"), "rs");
  let pairs = declared_pairs();
  let singles = |names: &[&str]| names.iter().map(|name| name.to_string()).collect::<Vec<_>>();
  let classic = [pairs.iter().map(|(classic, _)| classic.clone()).collect(), singles(&CLASSIC_ONLY)].concat();
  let typed = [pairs.iter().map(|(_, typed)| typed.clone()).collect(), singles(&TYPED_ONLY)].concat();

  let mut violations = role_violations("classic", &examples_of_role(&stems, "classic"), &classic);
  violations.extend(role_violations("typed", &examples_of_role(&stems, "typed"), &typed));
  assert!(violations.is_empty(), "wrong pair mapping:\n{}", violations.join("\n"));
}

#[test]
fn readme_tables_match_the_declared_mapping() {
  for file in ["README.md", "README.ja.md"] {
    let path = manifest_dir().join(file);
    assert_readme_lists(&path, "pairs-same-name", sorted_rows(same_name_pairs()));
    assert_readme_lists(&path, "pairs-different-name", sorted_rows(owned(&DIFFERENT_NAME)));
    assert_readme_lists(&path, "pairs-different-mechanism", sorted_rows(owned(&DIFFERENT_MECHANISM)));
    assert_readme_lists(&path, "classic-only", CLASSIC_ONLY.iter().map(|name| vec![name.to_string()]).collect());
    assert_readme_lists(&path, "typed-only", TYPED_ONLY.iter().map(|name| vec![name.to_string()]).collect());
  }
}

#[test]
fn wrong_mappings_are_reported() {
  let on_disk = BTreeSet::from(["classic_a".to_string(), "classic_b".to_string()]);
  let declared = ["classic_b", "classic_b", "classic_c"].map(str::to_string);

  assert_eq!(
    role_violations("classic", &on_disk, &declared),
    vec![
      "`classic_a` is in no pair and not in the classic-only list".to_string(),
      "`classic_c` is no classic example".to_string(),
      "`classic_b` is declared more than once".to_string(),
    ]
  );
}
