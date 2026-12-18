use std::{env, path::PathBuf, process::ExitCode};

use syn_check::{layout::Layout, metrics::MetricsOptions, options::Options};

use syn_check::metrics;
const USAGE: &str = "\
usage:
  syn-check [options] <path>...
  syn-check metrics [metrics-options] <path>...

Checks every .rs file under the given paths. The target code is not compiled.

options:
  --layout <ng|legacy>   repository layout for path-based rules (default: ng)
  --rules <id,id,...>    run only these rules (default: every rule enabled by default)
  --format <json|text>   output format (default: json)
  --cohesion-baseline <path>  use an independent lock file for an external source tree
  --complexity-baseline <path>  use an independent function complexity lock for an external source tree
  --list-rules           print the rule ids and exit
  -h, --help             print this help and exit

metrics-options:
  --format <json|prometheus>   output format (default: json)
  --repo <name>                repository label (default: fraktor-rs)
  --top <n>                    worst functions limit in JSON output (default: 20)
  -h, --help                   print this help and exit

exit status: 0 no violations, 1 violations or unparsable files, 2 usage or I/O error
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
  Check { roots: Vec<PathBuf>, options: Options, baselines: [Option<PathBuf>; 2], format: Format },
  Metrics { roots: Vec<PathBuf>, options: MetricsOptions, format: MetricsFormat },
}

fn parse(args: impl Iterator<Item = String>) -> Result<Command, String> {
  let mut iter = args.peekable();
  if iter.peek().is_some_and(|first| first == "metrics") {
    iter.next();
    return parse_metrics(iter);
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

fn parse_check(mut args: impl Iterator<Item = String>) -> Result<Command, String> {
  let mut roots = Vec::new();
  let mut options = Options::default();
  let mut baselines = [None, None];
  let mut format = Format::Json;
  while let Some(arg) = args.next() {
    let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
    match arg.as_str() {
      | "-h" | "--help" => return Ok(Command::Help),
      | "--cohesion-baseline" => baselines[0] = Some(PathBuf::from(value("--cohesion-baseline")?)),
      | "--complexity-baseline" => baselines[1] = Some(PathBuf::from(value("--complexity-baseline")?)),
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
  if roots.is_empty() {
    return Err("no path given".to_string());
  }
  Ok(Command::Check { roots, options, baselines, format })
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
    | Ok(Command::Check { roots, options, baselines: [cohesion, complexity], format }) => {
      match syn_check::run_with_baseline(&roots, &options, cohesion.as_deref(), complexity.as_deref()) {
        | Ok(report) => {
          match format {
            | Format::Json => println!("{}", report.to_json()),
            | Format::Text => print!("{}", report.to_text()),
          }
          if report.is_clean() { ExitCode::SUCCESS } else { ExitCode::from(1) }
        },
        | Err(error) => {
          eprintln!("syn-check: {error}");
          ExitCode::from(2)
        },
      }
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
    | Err(message) => {
      eprintln!("syn-check: {message}\n\n{USAGE}");
      ExitCode::from(2)
    },
  }
}
