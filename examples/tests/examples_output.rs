// SPDX-License-Identifier: Apache-2.0

//! Integration tests that execute every example in `fraktor-examples` and verify its stdout
//! against `examples/expected/<group>/<role>/<example>.out`.

use std::{
  collections::{BTreeMap, BTreeSet},
  future::Future,
  io,
  path::{Path, PathBuf},
  pin::pin,
  process::Command,
  sync::mpsc,
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

use fraktor_examples::{run_example, run_example_async, verify_output};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use crate::example_inventory::{
  example_name, examples_by_name, manifest_dir, read, registered_examples, relative_stems,
};

fn read_expected(stem: &str) -> String {
  read(&manifest_dir().join("expected").join(format!("{stem}.out")))
}

fn json_string(value: &str) -> Option<String> {
  let mut chars = value.strip_prefix('"')?.chars();
  let mut decoded = String::new();
  loop {
    let character = match chars.next()? {
      | '"' => return Some(decoded),
      | '\\' => match chars.next()? {
        | escaped @ ('"' | '\\' | '/') => escaped,
        | 'b' => '\x08',
        | 'f' => '\x0c',
        | 'n' => '\n',
        | 'r' => '\r',
        | 't' => '\t',
        | 'u' => {
          let codepoint = u32::from_str_radix(&chars.by_ref().take(4).collect::<String>(), 16).ok()?;
          char::from_u32(codepoint)?
        },
        | _ => return None,
      },
      | character => character,
    };
    decoded.push(character);
  }
}

fn example_executable(message: &str) -> Option<PathBuf> {
  if !message.starts_with(r#"{"reason":"compiler-artifact","#) || !message.contains(r#""kind":["example"]"#) {
    return None;
  }
  let (_, value) = message.split_once(r#","executable":"#)?;
  json_string(value).map(PathBuf::from)
}

fn build_examples(workspace_root: &Path, all_features: bool) -> BTreeMap<String, PathBuf> {
  let mut args = vec![
    "build",
    "--examples",
    "--quiet",
    "--locked",
    "-p",
    "fraktor-examples",
    "--profile",
    "test",
    "--message-format=json-render-diagnostics",
  ];
  if all_features {
    args.push("--all-features");
  }
  let output = Command::new(env!("CARGO"))
    .current_dir(workspace_root)
    .args(args)
    .output()
    .expect("failed to start Cargo to build the examples");

  assert!(
    output.status.success(),
    "building the examples exited with {}\nstderr:\n{}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );
  let messages = String::from_utf8(output.stdout).expect("Cargo build messages must be UTF-8");
  let mut executables = BTreeMap::new();
  for path in messages.lines().filter_map(example_executable) {
    let name = path.file_stem().and_then(|stem| stem.to_str()).expect("example executable must have a UTF-8 name");
    assert!(!executables.contains_key(name), "Cargo built more than one executable for example `{name}`");
    executables.insert(name.to_owned(), path);
  }
  executables
}

fn run_example_binary(workspace_root: &Path, executable: &Path, example: &str) -> String {
  let output = Command::new(executable)
    .current_dir(workspace_root)
    .output()
    .unwrap_or_else(|err| panic!("failed to execute {}: {err}", executable.display()));

  assert!(
    output.status.success(),
    "example `{example}` exited with {}\nstderr:\n{}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );
  String::from_utf8(output.stdout).unwrap_or_else(|err| panic!("example `{example}` emitted non-utf8 stdout: {err}"))
}

#[test]
fn examples_expected_files_and_cargo_entries_match_one_to_one() {
  let root = manifest_dir();
  let examples: BTreeSet<String> = examples_by_name().into_values().collect();
  let expected = relative_stems(&root.join("expected"), "out");
  assert_eq!(examples, expected, "examples/examples/<path>.rs and examples/expected/<path>.out must match");

  let manifest = read(&root.join("Cargo.toml"));
  assert!(manifest.lines().any(|line| line == "autoexamples = false"), "Cargo.toml must list each example itself");
  let entries = registered_examples(&manifest);
  let mut registered = BTreeSet::new();
  for (name, path) in &entries {
    let stem = path
      .strip_prefix("examples/")
      .and_then(|path| path.strip_suffix(".rs"))
      .unwrap_or_else(|| panic!("example `{name}` has the path `{path}` outside examples/"));
    assert_eq!(name, example_name(stem), "the name and the file of an [[example]] entry must match");
    registered.insert(stem.to_string());
  }
  assert_eq!(entries.len(), registered.len(), "Cargo.toml registers an example more than once");
  assert_eq!(examples, registered, "examples/examples/<path>.rs and the [[example]] entries must match");
}

#[test]
fn every_example_documents_its_run_command() {
  let examples_dir = manifest_dir().join("examples");
  for (example, stem) in examples_by_name() {
    let source_path = examples_dir.join(format!("{stem}.rs"));
    let source = read(&source_path);
    let expected_cmd = format!("cargo run -p fraktor-examples --example {example}");
    let has_header_cmd = source
      .lines()
      .take_while(|line| {
        let trimmed = line.trim();
        trimmed.is_empty() || trimmed.starts_with("//")
      })
      .any(|line| line.starts_with("//!") && line.contains(&expected_cmd));
    assert!(has_header_cmd, "{} must document `{expected_cmd}` in its leading `//!` header", source_path.display());
  }
}

#[test]
fn every_example_matches_its_expected_stdout() {
  let root = manifest_dir();
  let examples = examples_by_name();
  let workspace_root = root.parent().expect("examples crate sits under workspace root");
  let executables = build_examples(workspace_root, true);
  thread::scope(|scope| {
    for (example, stem) in &examples {
      let executable = executables.get(example).unwrap_or_else(|| panic!("Cargo did not build example `{example}`"));
      scope.spawn(move || {
        let actual = run_example_binary(workspace_root, executable, example);
        verify_output(example, &actual, &read_expected(stem)).unwrap_or_else(|err| panic!("{err}"));
      });
    }
  });
}

#[test]
fn cargo_example_executable_path_keeps_windows_separators() {
  let message = r#"{"reason":"compiler-artifact","target":{"kind":["example"]},"executable":"C:\\build root\\x86_64-pc-windows-msvc\\debug\\examples\\smoke_hello.exe"}"#;
  let expected = Path::new(r"C:\build root\x86_64-pc-windows-msvc\debug\examples\smoke_hello.exe");
  assert_eq!(example_executable(message).as_deref(), Some(expected));
}

#[test]
fn broken_expected_output_fails_verification() {
  let result = verify_output("smoke_hello", "hello, fraktor\n", "hello, broken\n");
  let err = result.expect_err("corrupted expected output must fail verification");
  assert!(err.contains("hello, broken"), "error should include expected output: {err}");
  assert!(err.contains("hello, fraktor"), "error should include actual output: {err}");
}

fn wait_until_another_thread_locks_stdout() -> io::Result<()> {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let (reached, other) = mpsc::channel();
  thread::spawn(move || {
    drop(io::stdout().lock());
    match reached.send(()) {
      | Ok(()) | Err(_) => {},
    }
  });
  other.recv_timeout(limit).map_err(io::Error::other)
}

/// The threads of an actor system may log to the standard output, and the end
/// of the system waits for them. An example that kept the output for itself
/// could wait forever (#2628).
#[test]
fn another_thread_reaches_the_standard_output_while_an_example_runs() {
  let run = run_example(|_| wait_until_another_thread_locks_stdout());

  assert!(run.is_ok(), "the other thread waits for the example: {run:?}");
}

#[test]
fn another_thread_reaches_the_standard_output_while_an_async_example_runs() {
  let example = pin!(run_example_async(async |_| wait_until_another_thread_locks_stdout()));
  let run = example.poll(&mut Context::from_waker(Waker::noop()));

  assert!(matches!(run, Poll::Ready(Ok(()))), "the other thread waits for the example: {run:?}");
}

#[test]
fn typed_behavior_examples_are_deterministic_across_repeated_runs() {
  let root = manifest_dir();
  let workspace_root = root.parent().expect("examples crate sits under workspace root");
  let executables = build_examples(workspace_root, true);
  let stems = examples_by_name();
  let examples = [
    "typed_fsm_buncher",
    "typed_stash_buffer",
    "typed_lifecycle_watch",
    "typed_behavior_interceptor",
    "typed_adapted_response",
    "typed_actor_ask",
    "typed_actor_ask_with_status",
    "typed_standalone_ask",
    "typed_standalone_ask_with_status",
    "typed_supervision_strategies",
    "typed_supervision_lifecycle",
    "typed_supervision_backoff",
    "typed_supervision_bubbling",
    "typed_timer_buncher",
    "typed_tail_chopping",
    "typed_mini_rate_limiter",
    "typed_logging",
    "typed_mailbox_selection",
    "typed_dispatcher_selection",
    "typed_per_session_child",
    "typed_pipe_to_self",
    "typed_pubsub_topic",
    "typed_receptionist",
    "typed_event_stream",
    "typed_routers",
    "typed_aggregator",
    "typed_coordinated_shutdown",
    "typed_scheduler",
    "typed_graceful_stop",
    "typed_receive_timeout",
    "persistence_durable_state_typed",
    "persistence_event_sourced_typed",
    "typed_consistent_hashing_router",
    "typed_hotswap_become",
    "stream_typed_actor_flow_ask",
    "stream_typed_actor_sink_ack",
    "stream_typed_actor_source_backpressure",
    "stream_typed_pubsub_materializer",
  ];

  for example in examples {
    let executable = executables.get(example).unwrap_or_else(|| panic!("Cargo did not build example `{example}`"));
    let expected = read_expected(&stems[example]);
    let first = run_example_binary(workspace_root, executable, example);
    let second = run_example_binary(workspace_root, executable, example);
    assert_eq!(first, second, "example `{example}` produced non-deterministic stdout across runs");
    verify_output(example, &first, &expected).unwrap_or_else(|err| panic!("{err}"));
  }
}

#[test]
fn remote_examples_are_deterministic_across_repeated_runs() {
  let root = manifest_dir();
  let workspace_root = root.parent().expect("examples crate sits under workspace root");
  let executables = build_examples(workspace_root, true);
  let stems = examples_by_name();
  let examples = ["remote_ping_pong", "remote_actor_selection", "remote_association_lifecycle"];

  for example in examples {
    let executable = executables.get(example).unwrap_or_else(|| panic!("Cargo did not build example `{example}`"));
    let expected = read_expected(&stems[example]);
    let first = run_example_binary(workspace_root, executable, example);
    let second = run_example_binary(workspace_root, executable, example);
    assert_eq!(first, second, "example `{example}` produced non-deterministic stdout across runs");
    verify_output(example, &first, &expected).unwrap_or_else(|err| panic!("{err}"));
  }
}

#[test]
fn edge_examples_are_deterministic_across_repeated_runs() {
  let root = manifest_dir();
  let workspace_root = root.parent().expect("examples crate sits under workspace root");
  let executables = build_examples(workspace_root, true);
  let stems = examples_by_name();
  let examples = ["edge_gateway_lifecycle"];

  for example in examples {
    let executable = executables.get(example).unwrap_or_else(|| panic!("Cargo did not build example `{example}`"));
    let expected = read_expected(&stems[example]);
    let first = run_example_binary(workspace_root, executable, example);
    let second = run_example_binary(workspace_root, executable, example);
    assert_eq!(first, second, "example `{example}` produced non-deterministic stdout across runs");
    verify_output(example, &first, &expected).unwrap_or_else(|err| panic!("{err}"));
  }
}
