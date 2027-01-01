use std::{env, path::PathBuf, process::ExitCode};

use syn_check::{
  cohesion_lock::CohesionLock,
  layout::Layout,
  lock_issues::{self, IssueStates},
  metrics,
  metrics::MetricsOptions,
  options::Options,
};
const USAGE: &str = "\
usage:
  syn-check [options] <path>...
  syn-check [options] --workspace [<workspace-dir>]
  syn-check metrics [metrics-options] <path>...
  syn-check lock-issues [--offline] [<checkout>]

Checks every .rs file under the given paths. The target code is not compiled.

options:
  --workspace            discover all workspace crates under crates/ (and examples/) via cargo metadata
  --layout <ng|legacy>   repository layout for path-based rules (default: ng)
  --rules <id,id,...>    run only these rules (default: every rule enabled by default)
  --format <json|text>   output format (default: json)
  --cohesion-baseline <path>  use an independent lock file for an external source tree
  --cohesion-base-lock <path> compare directory roots with <base>/tools/syn-check/cohesion.lock and its files
                         (and with the drop-isolation.lock next to it)
  --ledger <path>        read the rules ledger from <path> instead of the built-in rules.json;
                         refused when a path is in a checkout with its own tools/syn-check/rules.json
  --list-rules           print the rule ids and exit
  -h, --help             print this help and exit

metrics-options:
  --format <json|prometheus>   output format (default: json)
  --repo <name>                repository label (default: fraktor-rs)
  --top <n>                    worst functions limit in JSON output (default: 20)
  -h, --help                   print this help and exit

lock-issues:
  Every row of cohesion.lock and drop-isolation.lock in <checkout>/tools/syn-check (default
  checkout: .) must name an open burn-down issue. The closed state is read with `gh issue view`.
  --offline                    skip only the closed-issue check, and say so on stderr

exit status: 0 no errors (warnings may be present), 1 violations or unparsable files, 2 usage or I/O error
";

enum Format {
  Json,
  Text,
}

enum MetricsFormat {
  Json,
  Prometheus,
}

enum Command {
  Help,
  ListRules,
  Check {
    roots: Vec<PathBuf>,
    workspace: bool,
    options: Options,
    lock: CohesionLock,
    ledger: Option<PathBuf>,
    format: Format,
  },
  Metrics {
    roots: Vec<PathBuf>,
    options: MetricsOptions,
    format: MetricsFormat,
  },
  LockIssues {
    checkout: PathBuf,
    states: IssueStates,
  },
}

fn parse(args: impl Iterator<Item = String>) -> Result<Command, String> {
  let mut iter = args.peekable();
  if iter.peek().is_some_and(|first| first == "metrics") {
    iter.next();
    return parse_metrics(iter);
  }
  if iter.peek().is_some_and(|first| first == "lock-issues") {
    iter.next();
    return parse_lock_issues(iter);
  }
  parse_check(iter)
}

fn parse_metrics(mut args: impl Iterator<Item = String>) -> Result<Command, String> {
  let mut roots = Vec::new();
  let mut options = MetricsOptions::default();
  let mut format = MetricsFormat::Json;
  while let Some(arg) = args.next() {
    let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
    match arg.as_str() {
      | "-h" | "--help" => return Ok(Command::Help),
      | "--format" => {
        format = match value("--format")?.as_str() {
          | "json" => MetricsFormat::Json,
          | "prometheus" => MetricsFormat::Prometheus,
          | other => return Err(format!("unknown metrics format `{other}`")),
        };
      },
      | "--repo" => options.repo = value("--repo")?,
      | "--top" => {
        let raw = value("--top")?;
        options.top = raw.parse::<usize>().map_err(|_| format!("invalid --top value `{raw}`"))?;
      },
      | option if option.starts_with('-') => return Err(format!("unknown option `{option}`")),
      | path => roots.push(PathBuf::from(path)),
    }
  }
  if roots.is_empty() {
    return Err("no path given".to_string());
  }
  Ok(Command::Metrics { roots, options, format })
}

fn parse_lock_issues(args: impl Iterator<Item = String>) -> Result<Command, String> {
  let mut checkout = None;
  let mut states = IssueStates::Github;
  for arg in args {
    match arg.as_str() {
      | "-h" | "--help" => return Ok(Command::Help),
      | "--offline" => states = IssueStates::Offline,
      | option if option.starts_with('-') => return Err(format!("unknown option `{option}`")),
      | path if checkout.is_none() => checkout = Some(PathBuf::from(path)),
      | path => return Err(format!("lock-issues takes one checkout, got another: `{path}`")),
    }
  }
  Ok(Command::LockIssues { checkout: checkout.unwrap_or_else(|| PathBuf::from(".")), states })
}

fn parse_check(mut args: impl Iterator<Item = String>) -> Result<Command, String> {
  let mut roots = Vec::new();
  let mut workspace = false;
  let mut options = Options::default();
  let mut lock = CohesionLock::Embedded;
  let mut ledger = None;
  let mut format = Format::Json;
  while let Some(arg) = args.next() {
    let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
    match arg.as_str() {
      | "-h" | "--help" => return Ok(Command::Help),
      | "--workspace" => workspace = true,
      | "--cohesion-baseline" | "--cohesion-base-lock" => {
        if !matches!(lock, CohesionLock::Embedded) {
          return Err("specify only one cohesion lock".into());
        }
        let path = PathBuf::from(value(&arg)?);
        lock = if arg == "--cohesion-baseline" { CohesionLock::External(path) } else { CohesionLock::Base(path) };
      },
      | "--ledger" => ledger = Some(PathBuf::from(value("--ledger")?)),
      | "--list-rules" => return Ok(Command::ListRules),
      | "--layout" => {
        let name = value("--layout")?;
        options.layout = Layout::parse(&name).ok_or_else(|| format!("unknown layout `{name}`"))?;
      },
      | "--rules" => {
        options.rules =
          Some(value("--rules")?.split(',').map(|id| id.trim().to_string()).filter(|id| !id.is_empty()).collect());
      },
      | "--format" => {
        format = match value("--format")?.as_str() {
          | "json" => Format::Json,
          | "text" => Format::Text,
          | other => return Err(format!("unknown format `{other}`")),
        };
      },
      | option if option.starts_with('-') => return Err(format!("unknown option `{option}`")),
      | path => roots.push(PathBuf::from(path)),
    }
  }
  if workspace {
    if roots.len() > 1 {
      return Err("--workspace takes at most one workspace directory".to_string());
    }
  } else if roots.is_empty() {
    return Err("no path given".to_string());
  }
  Ok(Command::Check { roots, workspace, options, lock, ledger, format })
}

fn run_check(
  roots: Vec<PathBuf>,
  workspace: bool,
  options: Options,
  lock: CohesionLock,
  ledger: Option<PathBuf>,
  format: Format,
) -> ExitCode {
  let resolved = if workspace {
    let dir = roots.first().map(PathBuf::as_path).unwrap_or_else(|| std::path::Path::new("."));
    match syn_check::resolve_workspace_roots(dir) {
      | Ok(resolved) => resolved,
      | Err(error) => {
        eprintln!("syn-check: {error}");
        return ExitCode::from(2);
      },
    }
  } else {
    roots
  };
  let report = match syn_check::run_with_ledger(&resolved, &options, &lock, ledger.as_deref()) {
    | Ok(report) => report,
    | Err(error) => {
      eprintln!("syn-check: {error}");
      return ExitCode::from(2);
    },
  };
  match format {
    | Format::Json => println!("{}", report.to_json()),
    | Format::Text => print!("{}", report.to_text()),
  }
  if env::var("GITHUB_ACTIONS").as_deref() == Ok("true") {
    // On stderr, so that the JSON on stdout stays whole.
    for annotation in report.annotations() {
      eprintln!("{annotation}");
    }
  }
  if report.is_clean() { ExitCode::SUCCESS } else { ExitCode::from(1) }
}

fn main() -> ExitCode {
  match parse(env::args().skip(1)) {
    | Ok(Command::Help) => {
      print!("{USAGE}");
      ExitCode::SUCCESS
    },
    | Ok(Command::ListRules) => {
      for (id, default_enabled) in syn_check::rule_ids() {
        println!("{id}{}", if default_enabled { "" } else { " (off by default)" });
      }
      ExitCode::SUCCESS
    },
    | Ok(Command::Check { roots, workspace, options, lock, ledger, format }) => {
      run_check(roots, workspace, options, lock, ledger, format)
    },
    | Ok(Command::Metrics { roots, options, format }) => match metrics::run(&roots, &options) {
      | Ok(report) => {
        match format {
          | MetricsFormat::Json => println!("{}", report.to_json()),
          | MetricsFormat::Prometheus => print!("{}", report.to_prometheus()),
        }
        if report.parse_failures.is_empty() { ExitCode::SUCCESS } else { ExitCode::from(1) }
      },
      | Err(error) => {
        eprintln!("syn-check: {error}");
        ExitCode::from(2)
      },
    },
    | Ok(Command::LockIssues { checkout, states }) => {
      if states == IssueStates::Offline {
        eprintln!("syn-check lock-issues: --offline skipped the closed-issue check");
      }
      match lock_issues::check(&checkout, states) {
        | Ok(findings) => {
          for finding in &findings {
            println!("{finding}");
          }
          if findings.is_empty() { ExitCode::SUCCESS } else { ExitCode::from(1) }
        },
        | Err(error) => {
          eprintln!("syn-check: {error}");
          ExitCode::from(2)
        },
      }
    },
    | Err(message) => {
      eprintln!("syn-check: {message}\n\n{USAGE}");
      ExitCode::from(2)
    },
  }
}
