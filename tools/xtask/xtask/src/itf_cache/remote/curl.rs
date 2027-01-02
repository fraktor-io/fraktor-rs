// SPDX-License-Identifier: Apache-2.0
//! HTTP and HTTPS requests through `curl`, which every CI image and developer machine has (#4084).

use std::{
  io::Write,
  path::Path,
  process::{Command, Stdio},
};

#[cfg(test)]
#[path = "curl_test.rs"]
mod tests;

/// The file that takes a body nobody reads. `curl` opens it itself, so it needs the native name.
pub(super) const NULL_DEVICE: &str = if cfg!(windows) { "NUL" } else { "/dev/null" };

/// The first word of each line in which `curl` tells how a request ended. The line needs `curl`
/// 7.75 of 2021 or newer; an older one leaves the exit code out, and then no request counts as
/// answered.
const STATUS_TOKEN: &str = "FRAKTOR_STATUS";

/// What `curl` does with the body of the request or the response.
pub(super) enum Transfer<'a> {
  /// `HEAD`: no body.
  Head,
  /// `GET` into a file.
  Download(&'a Path),
  /// `PUT` of a file.
  Upload(&'a Path),
}

/// How long a request may take.
#[derive(Clone, Copy)]
pub(super) enum Patience {
  /// 2 seconds to connect and 5 in total.
  Probe,
  /// 10 seconds to connect, and as long as data arrives.
  Transfer,
}

pub(super) struct Request<'a> {
  pub(super) url:       String,
  pub(super) headers:   Vec<(&'static str, String)>,
  pub(super) transfer:  Transfer<'a>,
  pub(super) patience:  Patience,
  /// Follows redirects. A signed request must not, because its signature names one host.
  pub(super) redirects: bool,
}

/// One line of a `curl` configuration, with the value in quotes.
fn setting(name: &str, value: &str) -> Result<String, String> {
  if value.contains(['\n', '\r', '\0']) {
    return Err(format!("line break in the curl setting `{name}`"));
  }
  Ok(format!("{name} = \"{}\"\n", value.replace('\\', "\\\\").replace('"', "\\\"")))
}

/// The settings of the request with this index in its batch.
fn configuration(index: usize, request: &Request<'_>) -> Result<String, String> {
  let path = |path: &Path| path.to_str().map(str::to_owned).ok_or_else(|| format!("{} is not UTF-8", path.display()));
  let report = format!("{STATUS_TOKEN} {index} %{{http_code}} %{{exitcode}} %{{errormsg}}\\n");
  let mut lines = vec![setting("url", &request.url)?, setting("write-out", &report)?];
  for (name, value) in &request.headers {
    lines.push(setting("header", &format!("{name}: {value}"))?);
  }
  match request.transfer {
    | Transfer::Head => lines.extend(["head\n".to_owned(), setting("output", NULL_DEVICE)?]),
    | Transfer::Download(target) => lines.push(setting("output", &path(target)?)?),
    | Transfer::Upload(source) => {
      // An empty `Expect` keeps curl from waiting for `100 Continue`.
      lines.extend([setting("upload-file", &path(source)?)?, setting("header", "Expect:")?]);
      lines.push(setting("output", NULL_DEVICE)?);
    },
  }
  let limits: &[(&str, &str)] = match request.patience {
    | Patience::Probe => &[("connect-timeout", "2"), ("max-time", "5")],
    | Patience::Transfer => &[("connect-timeout", "10"), ("speed-limit", "1024"), ("speed-time", "30"), ("retry", "2")],
  };
  for (name, value) in limits {
    lines.push(setting(name, value)?);
  }
  let secure = request.url.starts_with("https://");
  let schemes = if secure { "=https" } else { "=http,https" };
  lines.extend([setting("proto", schemes)?, setting("proto-redir", schemes)?]);
  if request.redirects {
    lines.push("location\n".to_owned());
  }
  Ok(lines.concat())
}

/// How the request with this index ended, if `line` says so. The status of the response is not
/// enough: `curl` reports `200` also for a body that was cut off.
fn outcome(index: usize, line: &str) -> Option<Result<u16, String>> {
  let mut words = line.strip_suffix('\n')?.splitn(5, ' ');
  if words.next()? != STATUS_TOKEN || words.next()? != index.to_string() {
    return None;
  }
  let (status, exit_code) = (words.next()?.parse().ok()?, words.next()?.parse::<u8>().ok()?);
  let message = words.next()?;
  Some(if exit_code == 0 { Ok(status) } else { Err(format!("curl: ({exit_code}) {message}")) })
}

/// The results of `count` requests. Every request from the first line on that is missing, cut off,
/// or not its own has failed with `otherwise`, so no request gets the status of another one.
fn outcomes(report: &str, count: usize, otherwise: &str) -> Vec<Result<u16, String>> {
  let lines = report.split_inclusive('\n').enumerate();
  let mut outcomes: Vec<_> = lines.take(count).map_while(|(index, line)| outcome(index, line)).collect();
  outcomes.resize(count, Err(otherwise.to_owned()));
  outcomes
}

/// Runs `curl` and returns its standard output, and why the requests that it does not name there
/// have failed.
fn run(configuration: &str) -> Result<(String, String), String> {
  let mut child = Command::new("curl")
    .args(["-q", "--silent", "--show-error", "--config", "-"])
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .map_err(|err| format!("start curl: {err}"))?;
  // `curl` reads all of its input before it sends the first request. The pipe closes here.
  let configured = child.stdin.take().map(|mut input| input.write_all(configuration.as_bytes()));
  let output = child.wait_with_output().map_err(|err| format!("wait for curl: {err}"))?;
  // The last message alone, because this reason may stand for many requests.
  let errors = String::from_utf8_lossy(&output.stderr);
  let last = errors.lines().last().unwrap_or_default();
  let reason = match configured {
    | Some(Err(err)) => format!("configure curl: {err}; {last}"),
    | _ => format!("no result from curl ({}): {last}", output.status),
  };
  Ok((String::from_utf8_lossy(&output.stdout).into_owned(), reason))
}

/// Sends the requests one after the other in one process, which keeps the connection open between
/// them (#4258), and returns the status of each response in the order of the requests. A request
/// that fails does not end the others. The configuration, with the signatures in it, goes through
/// stdin, because every user of the machine can read arguments.
pub(super) fn send_batch(requests: &[Request<'_>]) -> Vec<Result<u16, String>> {
  let configurations: Result<Vec<String>, String> =
    requests.iter().enumerate().map(|(index, request)| configuration(index, request)).collect();
  let sent = configurations.and_then(|parts| run(&parts.join("next\n")));
  let results = match sent {
    | Ok((report, otherwise)) => outcomes(&report, requests.len(), &otherwise),
    | Err(err) => vec![Err(err); requests.len()],
  };
  let named =
    |(request, result): (&Request<'_>, Result<u16, String>)| result.map_err(|err| format!("{}: {err}", request.url));
  requests.iter().zip(results).map(named).collect()
}

/// Sends one request and returns the status of the response.
pub(super) fn send(request: Request<'_>) -> Result<u16, String> {
  send_batch(&[request]).remove(0)
}
