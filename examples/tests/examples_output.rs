// SPDX-License-Identifier: Apache-2.0

//! Integration tests that execute every example in `fraktor-examples` and verify its stdout
//! against `examples/expected/<example>.out`.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::{Path, PathBuf},
  process::Command,
  sync::mpsc,
  thread,
  time::Duration,
};

use fraktor_examples::{run_example, verify_output};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn manifest_dir() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn stems_with_extension(dir: &Path, extension: &str) -> BTreeSet<String> {
  let entries = fs::read_dir(dir).unwrap_or_else(|err| panic!("failed to read {}: {err}", dir.display()));
  entries
    .map(|entry| entry.unwrap_or_else(|err| panic!("failed to read entry in {}: {err}", dir.display())).path())
    .filter(|path| path.is_file() && path.extension().and_then(|ext| ext.to_str()) == Some(extension))
    .map(|path| {
      path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_else(|| panic!("non-utf8 filename: {}", path.display()))
        .to_string()
    })
    .collect()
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
fn examples_and_expected_files_match_one_to_one() {
  let root = manifest_dir();
  let examples = stems_with_extension(&root.join("examples"), "rs");
  let expected = stems_with_extension(&root.join("expected"), "out");

  assert!(!examples.is_empty(), "expected at least one runnable example under examples/examples/");
  assert_eq!(examples, expected, "examples/examples/*.rs and examples/expected/*.out must have identical stems");
}

#[test]
fn every_example_documents_its_run_command() {
  let examples_dir = manifest_dir().join("examples");
  for example in stems_with_extension(&examples_dir, "rs") {
    let source_path = examples_dir.join(format!("{example}.rs"));
    let source =
      fs::read_to_string(&source_path).unwrap_or_else(|err| panic!("failed to read {}: {err}", source_path.display()));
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
  let examples = stems_with_extension(&root.join("examples"), "rs");
  assert!(!examples.is_empty(), "expected at least one runnable example under examples/examples/");

  let workspace_root = root.parent().expect("examples crate sits under workspace root");
  let executables = build_examples(workspace_root, true);
  let expected_dir = &root.join("expected");
  thread::scope(|scope| {
    for example in &examples {
      let executable = executables.get(example).unwrap_or_else(|| panic!("Cargo did not build example `{example}`"));
      scope.spawn(move || {
        let expected_path = expected_dir.join(format!("{example}.out"));
        let expected = fs::read_to_string(&expected_path)
          .unwrap_or_else(|err| panic!("failed to read {}: {err}", expected_path.display()));
        let actual = run_example_binary(workspace_root, executable, example);
        verify_output(example, &actual, &expected).unwrap_or_else(|err| panic!("{err}"));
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

/// The threads of an actor system may log to the standard output, and the end
/// of the system waits for them. An example that kept the output for itself
/// could wait forever (#2628).
#[test]
fn another_thread_reaches_the_standard_output_while_an_example_runs() {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let run = run_example(|_| {
    let (reached, other) = mpsc::channel();
    thread::spawn(move || {
      drop(io::stdout().lock());
      reached.send(()).ok();
    });
    other.recv_timeout(limit).map_err(io::Error::other)
  });

  assert!(run.is_ok(), "the other thread waits for the example: {run:?}");
}

#[test]
fn typed_behavior_examples_are_deterministic_across_repeated_runs() {
  let root = manifest_dir();
  let workspace_root = root.parent().expect("examples crate sits under workspace root");
  let executables = build_examples(workspace_root, true);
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
  ];

  for example in examples {
    let executable = executables.get(example).unwrap_or_else(|| panic!("Cargo did not build example `{example}`"));
    let expected_path = root.join("expected").join(format!("{example}.out"));
    let expected = fs::read_to_string(&expected_path)
      .unwrap_or_else(|err| panic!("failed to read {}: {err}", expected_path.display()));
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
  let examples = ["remote_ping_pong", "remote_actor_selection", "remote_association_lifecycle"];

  for example in examples {
    let executable = executables.get(example).unwrap_or_else(|| panic!("Cargo did not build example `{example}`"));
    let expected_path = root.join("expected").join(format!("{example}.out"));
    let expected = fs::read_to_string(&expected_path)
      .unwrap_or_else(|err| panic!("failed to read {}: {err}", expected_path.display()));
    let first = run_example_binary(workspace_root, executable, example);
    let second = run_example_binary(workspace_root, executable, example);
    assert_eq!(first, second, "example `{example}` produced non-deterministic stdout across runs");
    verify_output(example, &first, &expected).unwrap_or_else(|err| panic!("{err}"));
  }
}
