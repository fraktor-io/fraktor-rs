// SPDX-License-Identifier: Apache-2.0
//! HTTP and HTTPS requests through `curl`, which every CI image and developer machine has (#4084).

use std::{
  io::Write,
  path::Path,
  process::{Command, Stdio},
};

/// The file that takes a body nobody reads. `curl` opens it itself, so it needs the native name.
pub(super) const NULL_DEVICE: &str = if cfg!(windows) { "NUL" } else { "/dev/null" };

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
  pub(super) url:       &'a str,
  pub(super) headers:   &'a [(&'a str, &'a str)],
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

fn configuration(request: &Request<'_>) -> Result<String, String> {
  let path = |path: &Path| path.to_str().map(str::to_owned).ok_or_else(|| format!("{} is not UTF-8", path.display()));
  let mut lines = vec![setting("url", request.url)?];
  for (name, value) in request.headers {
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

/// Sends the request and returns the status of the response. The configuration, with the signature
/// in it, goes through stdin, because every user of the machine can read arguments.
pub(super) fn send(request: &Request<'_>) -> Result<u16, String> {
  let configuration = configuration(request)?;
  let failed = |detail: &str| format!("{}: {detail}", request.url);
  let mut child = Command::new("curl")
    .args(["-q", "--silent", "--show-error", "--write-out", "%{http_code}", "--config", "-"])
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .map_err(|err| failed(&format!("start curl: {err}")))?;
  let mut input = child.stdin.take().ok_or_else(|| failed("curl has no stdin"))?;
  input.write_all(configuration.as_bytes()).map_err(|err| failed(&format!("configure curl: {err}")))?;
  drop(input);
  let output = child.wait_with_output().map_err(|err| failed(&format!("wait for curl: {err}")))?;
  if !output.status.success() {
    return Err(failed(String::from_utf8_lossy(&output.stderr).trim()));
  }
  let status = String::from_utf8_lossy(&output.stdout);
  status.trim().parse().map_err(|_| failed(&format!("unexpected status `{status}`")))
}
