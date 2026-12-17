// SPDX-License-Identifier: Apache-2.0

/// Each PR-Agent command runs at most this many times before the step gives up on it.
pub const MAX_ATTEMPTS: u8 = 2;

/// The only reasons the agent step may print. No variant carries runtime text, so the endpoint,
/// the token, and client output cannot reach the log through a diagnostic.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Diagnostic {
  MissingEndpoint,
  VersionMismatch,
  EndpointConnRefused,
  EndpointTimeout,
  EndpointHttp5xx,
  EndpointHttpError,
  CommandFailed,
}

impl Diagnostic {
  pub const ALL: [Self; 7] = [
    Self::MissingEndpoint,
    Self::VersionMismatch,
    Self::EndpointConnRefused,
    Self::EndpointTimeout,
    Self::EndpointHttp5xx,
    Self::EndpointHttpError,
    Self::CommandFailed,
  ];

  pub const fn code(self) -> &'static str {
    match self {
      | Self::MissingEndpoint => "missing_endpoint",
      | Self::VersionMismatch => "version_mismatch",
      | Self::EndpointConnRefused => "endpoint_conn_refused",
      | Self::EndpointTimeout => "endpoint_timeout",
      | Self::EndpointHttp5xx => "endpoint_http_5xx",
      | Self::EndpointHttpError => "endpoint_http_error",
      | Self::CommandFailed => "command_failed",
    }
  }
}

/// How a run ends. Only a runner or image integrity fault fails the job: the inference backend is
/// advisory, and a failed run of a `workflow_run` or `issue_comment` workflow is shown on `main`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
  Pass,
  AdvisoryWarn(Diagnostic),
  HardFail(Diagnostic),
}

/// Runner and image integrity faults fail closed; every other fault is an advisory outage.
pub fn fails_closed(diagnostic: Diagnostic) -> bool {
  matches!(diagnostic, Diagnostic::MissingEndpoint | Diagnostic::VersionMismatch)
}

/// Classifies the endpoint probe from curl's exit status and the HTTP status it wrote; `None` is healthy.
pub fn classify_probe(curl_exit: u8, http_code: u16) -> Option<Diagnostic> {
  if curl_exit == 7 {
    Some(Diagnostic::EndpointConnRefused)
  } else if curl_exit == 28 {
    Some(Diagnostic::EndpointTimeout)
  } else if curl_exit != 0 {
    Some(Diagnostic::EndpointHttpError)
  } else {
    match http_code / 100 {
      | 2 => None,
      | 5 => Some(Diagnostic::EndpointHttp5xx),
      | _ => Some(Diagnostic::EndpointHttpError),
    }
  }
}

/// The preflight checks in step order: configured endpoint, pinned client version, then a reachable endpoint.
pub fn preflight(endpoint_set: bool, version_ok: bool, curl_exit: u8, http_code: u16) -> Option<Diagnostic> {
  if !endpoint_set {
    Some(Diagnostic::MissingEndpoint)
  } else if !version_ok {
    Some(Diagnostic::VersionMismatch)
  } else {
    classify_probe(curl_exit, http_code)
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Attempt {
  Succeeded,
  Retry(u8),
  Exhausted,
}

/// Decides what follows attempt number `attempt`, counted from 1, of one command.
pub fn after_attempt(attempt: u8, succeeded: bool) -> Attempt {
  if succeeded {
    Attempt::Succeeded
  } else if attempt < MAX_ATTEMPTS {
    Attempt::Retry(attempt + 1)
  } else {
    Attempt::Exhausted
  }
}

/// Combines the preflight result with whether any command exhausted its attempts.
pub fn run_outcome(preflight: Option<Diagnostic>, command_exhausted: bool) -> Outcome {
  match preflight {
    | Some(diagnostic) if fails_closed(diagnostic) => Outcome::HardFail(diagnostic),
    | Some(diagnostic) => Outcome::AdvisoryWarn(diagnostic),
    | None if command_exhausted => Outcome::AdvisoryWarn(Diagnostic::CommandFailed),
    | None => Outcome::Pass,
  }
}

pub fn exit_code(outcome: Outcome) -> u8 {
  match outcome {
    | Outcome::HardFail(_) => 1,
    | Outcome::Pass | Outcome::AdvisoryWarn(_) => 0,
  }
}
