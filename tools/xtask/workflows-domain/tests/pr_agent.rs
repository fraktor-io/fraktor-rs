// SPDX-License-Identifier: Apache-2.0
use workflows_domain::{
  after_attempt, classify_probe, exit_code, fails_closed, preflight, run_outcome, Attempt, Diagnostic, Outcome,
  MAX_ATTEMPTS,
};

#[test]
fn probe_classification_covers_every_curl_exit_and_status() {
  for curl_exit in 0..=u8::MAX {
    for http_code in 0..=999 {
      let expected = match (curl_exit, http_code) {
        | (7, _) => Some(Diagnostic::EndpointConnRefused),
        | (28, _) => Some(Diagnostic::EndpointTimeout),
        | (0, 200..=299) => None,
        | (0, 500..=599) => Some(Diagnostic::EndpointHttp5xx),
        | _ => Some(Diagnostic::EndpointHttpError),
      };
      assert_eq!(classify_probe(curl_exit, http_code), expected, "curl {curl_exit} http {http_code}");
    }
  }
}

#[test]
fn integrity_faults_fail_closed_and_outages_never_fail_main() {
  for endpoint_set in [false, true] {
    for version_ok in [false, true] {
      for (curl_exit, http_code) in [(0, 200), (7, 0), (28, 0), (6, 0), (0, 503), (0, 404)] {
        for exhausted in [false, true] {
          let found = preflight(endpoint_set, version_ok, curl_exit, http_code);
          let outcome = run_outcome(found, exhausted);
          let integrity = !endpoint_set || !version_ok;
          assert_eq!(exit_code(outcome), u8::from(integrity), "{outcome:?}");
          assert_eq!(matches!(outcome, Outcome::HardFail(_)), integrity);
          if !endpoint_set {
            assert_eq!(outcome, Outcome::HardFail(Diagnostic::MissingEndpoint));
          }
        }
      }
    }
  }
  assert_eq!(run_outcome(None, true), Outcome::AdvisoryWarn(Diagnostic::CommandFailed));
  assert_eq!(run_outcome(None, false), Outcome::Pass);
}

#[test]
fn retries_are_bounded() {
  for attempt in 1..=u8::MAX {
    assert_eq!(after_attempt(attempt, true), Attempt::Succeeded);
    match after_attempt(attempt, false) {
      | Attempt::Retry(next) => assert!(attempt < next && next <= MAX_ATTEMPTS),
      | Attempt::Exhausted => assert!(attempt >= MAX_ATTEMPTS),
      | Attempt::Succeeded => panic!("a failed attempt cannot succeed"),
    }
  }
}

#[test]
fn diagnostics_are_fixed_distinct_secret_free_codes() {
  let codes: Vec<_> = Diagnostic::ALL.iter().map(|d| d.code()).collect();
  for (index, code) in codes.iter().enumerate() {
    assert!(code.bytes().all(|b| b.is_ascii_lowercase() || b == b'_' || b.is_ascii_digit()), "{code}");
    assert!(!codes[..index].contains(code), "{code}");
  }
  let closed: Vec<_> = Diagnostic::ALL.into_iter().filter(|d| fails_closed(*d)).collect();
  assert_eq!(closed, [Diagnostic::MissingEndpoint, Diagnostic::VersionMismatch]);
}
