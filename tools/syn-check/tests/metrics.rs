// SPDX-License-Identifier: Apache-2.0

use std::{
  env, fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  process::{self, Command},
  slice,
};

use syn_check::metrics::{FunctionMetric, MetricsOptions, Scope, analyze_source, run};

struct TempDir {
  path: PathBuf,
}

impl TempDir {
  fn new(prefix: &str) -> Self {
    Self::new_in(&env::temp_dir(), prefix)
  }

  fn new_in(base: &Path, prefix: &str) -> Self {
    Self { path: reserve_temp_dir_in(base, prefix) }
  }

  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.path));
  }
}

fn reserve_temp_dir_in(base: &Path, prefix: &str) -> PathBuf {
  let pid = process::id();
  let mut attempt = 0_u32;
  loop {
    let dir = base.join(format!("{prefix}-{pid}-{attempt}"));
    match fs::create_dir(&dir) {
      | Ok(()) => return dir,
      | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create temporary directory {}: {error}", dir.display()),
    }
  }
}

fn metric_for<'a>(report: &'a [FunctionMetric], name: &str) -> &'a FunctionMetric {
  report
    .iter()
    .find(|metric| metric.function == name)
    .unwrap_or_else(|| panic!("function `{name}` not found in metrics: {report:?}"))
}

#[test]
fn simple_function_has_cyclomatic_1_and_cognitive_0() {
  let src = r#"
    pub fn simple(x: i32) -> i32 {
      let y = x + 1;
      y * 2
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);
  let m = metric_for(&metrics.functions, "simple");
  assert_eq!(m.cyclomatic, 1);
  assert_eq!(m.cognitive, 0);
  assert_eq!(m.scope, Scope::Prod);
  assert_eq!(m.crate_name, "demo");
}

#[test]
fn nested_if_for_and_match_arms_match_theoretical_values() {
  let src = r#"
    pub fn nested(items: &[Option<i32>]) -> i32 {
      let mut total = 0;
      for item in items {
        if total >= 0 {
          match item {
            Some(v) if *v > 10 => total += *v,
            Some(v) => total += *v,
            _ if total == 0 => total += 1,
            _ => {}
          }
        }
      }
      total
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);
  let m = metric_for(&metrics.functions, "nested");
  // Cyclomatic: base(1) + for(1) + if(1) + 3 non-wildcard/guarded arms (Some+guard, Some, _+guard; plain _ is 0) = 6
  assert_eq!(m.cyclomatic, 6);
  // Cognitive: for(+1, nest 0->1) + if(+1+1=2, nest 1->2) + match(+1+2=3, nest 2->3) = 6
  assert_eq!(m.cognitive, 6);
}

#[test]
fn else_if_and_else_add_flat_cognitive_increment() {
  let src = r#"
    pub fn classify(a: bool, b: bool) -> i32 {
      if a {
        1
      } else if b {
        2
      } else {
        3
      }
    }

    pub fn nested_in_else(a: bool, b: bool, c: bool, d: bool) -> i32 {
      if a {
        1
      } else if b {
        if c { 2 } else { 3 }
      } else {
        if d { 4 } else { 5 }
      }
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);

  let flat = metric_for(&metrics.functions, "classify");
  // Cyclomatic: base(1) + if(1) + else if(1) = 3 (else adds 0)
  assert_eq!(flat.cyclomatic, 3);
  // Cognitive: if(+1) + else if(+1) + else(+1) = 3
  assert_eq!(flat.cognitive, 3);

  let nested = metric_for(&metrics.functions, "nested_in_else");
  // Cyclomatic: base(1) + 4 ifs/else-ifs = 5
  assert_eq!(nested.cyclomatic, 5);
  // Cognitive: if(+1) + else if(+1) + inner if(+2) + inner else(+1) + else(+1) + inner if(+2) + inner else(+1) = 9
  assert_eq!(nested.cognitive, 9);
}

#[test]
fn logical_operator_sequences_count_transitions_and_try_operator() {
  let src = r#"
    pub fn same_op(a: bool, b: bool, c: bool) -> bool {
      a && b && c
    }

    pub fn mixed_ops(a: bool, b: bool, c: bool, d: bool) -> bool {
      a && b || c && d
    }

    pub fn unary_not_breaks_sequence(a: bool, b: bool, c: bool) -> bool {
      a && !(b && c)
    }

    pub fn with_try(x: Option<i32>, y: Option<i32>) -> Option<i32> {
      Some(x? + y?)
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);

  let same = metric_for(&metrics.functions, "same_op");
  assert_eq!(same.cyclomatic, 3); // 1 + 2 &&
  assert_eq!(same.cognitive, 1); // single && sequence

  let mixed = metric_for(&metrics.functions, "mixed_ops");
  assert_eq!(mixed.cyclomatic, 4); // 1 + 3 logical ops
  assert_eq!(mixed.cognitive, 3); // && (+1), || (+1), && (+1)

  let broken = metric_for(&metrics.functions, "unary_not_breaks_sequence");
  assert_eq!(broken.cyclomatic, 3); // 1 + 2 &&
  assert_eq!(broken.cognitive, 2); // outer && (+1), inner && after `!` (+1)

  let try_fn = metric_for(&metrics.functions, "with_try");
  assert_eq!(try_fn.cyclomatic, 3); // 1 + 2 `?`
  assert_eq!(try_fn.cognitive, 0);
}

#[test]
fn labeled_break_and_continue_add_cognitive_complexity() {
  let src = r#"
    pub fn labeled_jumps() {
      'outer: loop {
        for x in 0..10 {
          if x == 5 {
            break 'outer;
          }
          if x == 2 {
            continue 'outer;
          }
          if x == 1 {
            break;
          }
        }
      }
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);
  let m = metric_for(&metrics.functions, "labeled_jumps");
  // Cyclomatic: base(1) + loop(1) + for(1) + 3*if(3) = 6
  assert_eq!(m.cyclomatic, 6);
  // Cognitive: loop(+1, n0->1) + for(+2, n1->2) + 3*if(+3 each = +9) + break 'outer(+1) + continue 'outer(+1) = 14
  assert_eq!(m.cognitive, 14);
}

#[test]
fn direct_recursion_adds_one_for_free_and_method_calls() {
  let src = r#"
    pub fn factorial(n: u64) -> u64 {
      if n <= 1 {
        1
      } else {
        n * factorial(n - 1)
      }
    }

    pub struct Counter;

    impl Counter {
      pub fn countdown(&self, n: u32) -> u32 {
        if n == 0 {
          0
        } else {
          self.countdown(n - 1)
        }
      }
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);

  let fact = metric_for(&metrics.functions, "factorial");
  assert_eq!(fact.cyclomatic, 2);
  assert_eq!(fact.cognitive, 3); // if(+1) + else(+1) + factorial(+1)

  let countdown = metric_for(&metrics.functions, "Counter::countdown");
  assert_eq!(countdown.cyclomatic, 2);
  assert_eq!(countdown.cognitive, 3); // if(+1) + else(+1) + self.countdown(+1)
}

#[test]
fn closures_and_nested_functions_increase_nesting_without_structural_increment() {
  let src = r#"
    pub fn with_closure(xs: &[i32]) -> usize {
      xs.iter()
        .filter(|x| {
          if **x > 0 {
            true
          } else {
            false
          }
        })
        .count()
    }

    pub fn with_nested_fn(x: i32) -> i32 {
      fn helper(v: i32) -> i32 {
        if v > 0 { 1 } else { 0 }
      }
      helper(x)
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);
  assert_eq!(metrics.functions.len(), 2);

  let closure_fn = metric_for(&metrics.functions, "with_closure");
  assert_eq!(closure_fn.cyclomatic, 2); // base(1) + if(1)
  assert_eq!(closure_fn.cognitive, 3); // closure(+0, n0->1) + if(+1+1=2) + else(+1)

  let nested_fn = metric_for(&metrics.functions, "with_nested_fn");
  assert_eq!(nested_fn.cyclomatic, 2); // base(1) + if(1)
  assert_eq!(nested_fn.cognitive, 3); // nested fn(+0, n0->1) + if(+1+1=2) + else(+1)
}

#[test]
fn prod_and_test_scopes_are_separated_by_attributes_and_paths() {
  let src = r#"
    pub fn prod_fn(x: bool) -> i32 {
      if x { 1 } else { 0 }
    }

    #[test]
    fn unit_test() {
      if true {}
    }

    #[cfg(test)]
    mod tests {
      pub fn helper(a: bool) -> i32 {
        if a { 1 } else { 2 }
      }
    }
  "#;
  let mixed = analyze_source(Path::new("crates/fraktor-actor/src/sample.rs"), src);
  assert_eq!(metric_for(&mixed.functions, "prod_fn").scope, Scope::Prod);
  assert_eq!(metric_for(&mixed.functions, "unit_test").scope, Scope::Test);
  assert_eq!(metric_for(&mixed.functions, "helper").scope, Scope::Test);

  for test_path in [
    "crates/fraktor-actor/src/sample_test.rs",
    "crates/fraktor-actor/tests/integration.rs",
    "examples/examples/demo.rs",
  ] {
    let m = analyze_source(Path::new(test_path), "pub fn f() { if true {} }");
    assert_eq!(metric_for(&m.functions, "f").scope, Scope::Test, "expected test scope for {test_path}");
  }
}

#[test]
fn report_renders_valid_json_and_prometheus_with_bounded_labels() {
  let root = TempDir::new("syn-check-metrics-test");
  let dir = root.path();
  let prod_file = dir.join("crates/demo-crate/src/lib.rs");
  let test_file = dir.join("crates/demo-crate/src/lib_test.rs");
  fs::create_dir_all(prod_file.parent().unwrap()).unwrap();
  fs::write(&prod_file, "pub fn alpha(a: bool, b: bool) -> i32 { if a && b { 1 } else { 0 } }\n").unwrap();
  fs::write(&test_file, "fn beta() { if true {} }\n").unwrap();

  let report = run(&[dir.to_path_buf()], &MetricsOptions { repo: "fraktor-rs".to_string(), top: 20 }).unwrap();
  let json = report.to_json();
  assert_eq!(json["repo"], "fraktor-rs");
  assert_eq!(json["summary"].as_array().unwrap().len(), 2);
  let worst = json["worst_functions"].as_array().unwrap();
  assert_eq!(worst.len(), 2);
  assert_eq!(worst[0]["function"], "alpha");
  assert_eq!(worst[0]["crate"], "demo-crate");
  assert_eq!(worst[0]["scope"], "prod");
  assert_eq!(worst[0]["cyclomatic"], 3);
  assert_eq!(worst[0]["cognitive"], 3);

  let prom = report.to_prometheus();
  assert!(prom.contains("# HELP fraktor_code_cyclomatic_max "));
  assert!(prom.contains("# TYPE fraktor_code_cyclomatic_max gauge"));
  assert!(prom.contains(r#"fraktor_code_cyclomatic_max{repo="fraktor-rs",crate="demo-crate",scope="prod"} 3"#));
  assert!(prom.contains(r#"fraktor_code_cognitive_max{repo="fraktor-rs",crate="demo-crate",scope="prod"} 3"#));
  assert!(prom.contains(r#"fraktor_code_functions_total{repo="fraktor-rs",crate="demo-crate",scope="test"} 1"#));
  assert!(prom.contains(r#"fraktor_code_sloc_total{repo="fraktor-rs",crate="demo-crate",scope="prod"} 1"#));
  assert_eq!(json["totals"]["prod"]["total_sloc"], 1);
  assert!(!prom.contains("function="), "Prometheus labels must not contain high-cardinality function names");
}

#[test]
fn same_name_calls_on_other_types_or_fields_are_not_counted_as_recursion() {
  let src = r#"
    pub struct TimerKey(String);
    impl From<&str> for TimerKey {
      fn from(s: &str) -> Self {
        Self(String::from(s))
      }
    }

    pub struct Props {
      inner: String,
    }
    impl Clone for Props {
      fn clone(&self) -> Self {
        Self { inner: self.inner.clone() }
      }
    }

    pub struct Counter;
    impl Counter {
      pub fn step(n: u32) -> u32 {
        if n == 0 { 0 } else { Self::step(n - 1) }
      }
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);
  assert_eq!(metric_for(&metrics.functions, "TimerKey::from").cognitive, 0);
  assert_eq!(metric_for(&metrics.functions, "Props::clone").cognitive, 0);
  assert_eq!(metric_for(&metrics.functions, "Counter::step").cognitive, 3);
}

#[test]
fn cfg_any_with_test_and_feature_stays_prod_while_cfg_all_is_test() {
  let src = r#"
    #[cfg(any(test, feature = "std"))]
    pub fn available_in_std() -> i32 {
      if true { 1 } else { 0 }
    }

    #[cfg(all(test, feature = "std"))]
    pub fn only_in_test_with_std() -> i32 {
      if true { 1 } else { 0 }
    }
  "#;
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);
  assert_eq!(metric_for(&metrics.functions, "available_in_std").scope, Scope::Prod);
  assert_eq!(metric_for(&metrics.functions, "only_in_test_with_std").scope, Scope::Test);
}

#[test]
fn sloc_excludes_blank_and_comment_only_lines() {
  let src = "\n// line comment\n/* block\n   /* nested */\n   comment */\npub fn a<'a>(_: &'a str) -> i32 { // trailing\n  let q = '\"';\n  let b = b'\"';\n  let r = r#\"/* not comment */ \" \"#;\n  // comment after char and raw string\n  let _ = (q, b, r);\n  1\n}\n";
  let metrics = analyze_source(Path::new("crates/demo/src/lib.rs"), src);
  assert_eq!(metrics.file_metric.lines, 13);
  assert_eq!(metrics.file_metric.sloc, 7);
}

#[test]
fn absolute_paths_with_tests_or_tools_ancestors_classify_using_root_relative_path() {
  let root = TempDir::new("syn-check-metrics-ancestors");
  let dir = root.path().join("tests/tools/repo");
  let prod_file = dir.join("crates/demo-crate/src/lib.rs");
  let bench_file = dir.join("benches/perf.rs");
  fs::create_dir_all(prod_file.parent().unwrap()).unwrap();
  fs::create_dir_all(bench_file.parent().unwrap()).unwrap();
  fs::write(&prod_file, "pub fn ok() -> i32 { 1 }\n").unwrap();
  fs::write(&bench_file, "pub fn bench_it() -> i32 { 2 }\n").unwrap();

  let report = run(slice::from_ref(&dir), &MetricsOptions::default()).unwrap();
  assert_eq!(report.summaries.len(), 2);
  let prod = report.summaries.iter().find(|s| s.crate_name == "demo-crate").unwrap();
  assert_eq!(prod.scope, Scope::Prod);

  let crate_only = run(&[dir.join("crates/demo-crate")], &MetricsOptions::default()).unwrap();
  assert_eq!(crate_only.summaries.len(), 1);
  assert_eq!(crate_only.summaries[0].crate_name, "demo-crate");
  assert_eq!(crate_only.summaries[0].scope, Scope::Prod);

  let benches_only = run(&[dir.join("benches")], &MetricsOptions::default()).unwrap();
  assert_eq!(benches_only.summaries.len(), 1);
  assert_eq!(benches_only.summaries[0].scope, Scope::Test);
}

#[test]
fn metrics_cli_exits_nonzero_on_parse_failure() {
  let root = TempDir::new("syn-check-metrics-bad");
  let dir = root.path();
  let bad_file = dir.join("crates/demo/src/bad.rs");
  fs::create_dir_all(bad_file.parent().unwrap()).unwrap();
  fs::write(&bad_file, "pub fn broken( {\n").unwrap();

  let status =
    Command::new(env!("CARGO_BIN_EXE_syn-check")).args(["metrics", "--format", "json"]).arg(dir).status().unwrap();
  assert_eq!(status.code(), Some(1));
}

#[test]
fn temp_dir_allocates_fresh_name_without_touching_existing_dir() {
  let sandbox = TempDir::new("syn-check-metrics-collision");
  let prefix = "syn-check-metrics-test";
  let existing = sandbox.path().join(format!("{prefix}-{}-0", process::id()));
  fs::create_dir(&existing).expect("create pre-existing dir");
  let sentinel = existing.join("sentinel.txt");
  fs::write(&sentinel, "keep").expect("write sentinel");

  let allocated_path = {
    let allocated = TempDir::new_in(sandbox.path(), prefix);
    assert_ne!(allocated.path(), existing);
    assert!(allocated.path().is_dir());
    assert_eq!(fs::read_to_string(&sentinel).expect("read sentinel"), "keep");
    allocated.path().to_path_buf()
  };

  assert!(!allocated_path.exists());
  assert!(existing.is_dir());
  assert_eq!(fs::read_to_string(&sentinel).expect("sentinel survives drop"), "keep");
}
