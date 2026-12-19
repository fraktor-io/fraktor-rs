// SPDX-License-Identifier: Apache-2.0
//! Decisions of the advisory Claude review workflow (`.github/workflows/claude-review.yml`).
//!
//! `decide` holds every reason the workflow may skip a review and is proved in Lean
//! (`tools/lean/ClaudeReview.lean`). The string helpers bind the path scope, the head marker and
//! the text that may be published to one definition each.
#![no_std]
extern crate alloc;

use alloc::{format, string::String};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
  Review,
  NoKey,
  Fork,
  OutOfScope,
  Reviewed,
}

/// Everything the gate observes about a `pull_request` run (`opened` or `ready_for_review`).
/// `in_scope` and `reviewed` are read from the pull request that `same_repository` was read from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Request {
  pub key_present: bool,
  pub same_repository: bool,
  pub in_scope: bool,
  pub reviewed: bool,
}

/// Reviews only a same-repository pull request while a key is registered, whose change touches a
/// reviewed path and whose head has no summary yet.
pub fn decide(request: Request) -> Decision {
  if !request.key_present {
    Decision::NoKey
  } else if !request.same_repository {
    Decision::Fork
  } else if !request.in_scope {
    Decision::OutOfScope
  } else if request.reviewed {
    Decision::Reviewed
  } else {
    Decision::Review
  }
}

impl Decision {
  pub const ALL: [Self; 5] = [Self::Review, Self::NoKey, Self::Fork, Self::OutOfScope, Self::Reviewed];

  pub const fn code(self) -> &'static str {
    match self {
      | Self::Review => "review",
      | Self::NoKey => "no_key",
      | Self::Fork => "fork",
      | Self::OutOfScope => "out_of_scope",
      | Self::Reviewed => "reviewed",
    }
  }

  /// The notice shown on the run page. No variant carries runtime text.
  pub const fn notice(self) -> &'static str {
    match self {
      | Self::Review => "the advisory review runs",
      | Self::NoKey => "no CLAUDE_API_KEY_1 to CLAUDE_API_KEY_3 secret is registered, so the review is skipped",
      | Self::Fork => "fork pull requests are not reviewed",
      | Self::OutOfScope => "the pull request changes no reviewed path",
      | Self::Reviewed => "this head was already reviewed",
    }
  }
}

/// Paths whose change starts an automatic review. `on.pull_request.paths` must equal this list.
pub const SCOPE: [&str; 7] = [
  "crates/**/*.rs",
  "specs/quint/**/*.qnt",
  "tools/lean/**/*.lean",
  "tools/xtask/**/*.rs",
  "tools/syn-check/**/*.rs",
  ".github/workflows/*.yml",
  "Cargo.toml",
];

/// GitHub's path filter syntax as used by `SCOPE`: `**/` is any run of directories, `*` any run
/// of characters within one path segment.
pub fn glob(pattern: &[u8], path: &[u8]) -> bool {
  if let Some(rest) = pattern.strip_prefix(b"**/") {
    return glob(rest, path)
      || path.iter().position(|&c| c == b'/').is_some_and(|slash| glob(pattern, &path[slash + 1..]));
  }
  match pattern.split_first() {
    | None => path.is_empty(),
    | Some((b'*', rest)) => (0..=path.len()).take_while(|&i| i == 0 || path[i - 1] != b'/').any(|i| glob(rest, &path[i..])),
    | Some((c, rest)) => path.first() == Some(c) && glob(rest, &path[1..]),
  }
}

pub fn in_scope(path: &str) -> bool {
  SCOPE.iter().any(|pattern| glob(pattern.as_bytes(), path.as_bytes()))
}

/// Only comments by the workflow token count as an earlier summary.
pub const BOT: &str = "github-actions[bot]";
const MARKER_OPEN: &str = "<!-- claude-review sha=";
const MARKER_CLOSE: &str = " -->";

pub fn is_sha(text: &str) -> bool {
  text.len() == 40 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A summary marks `sha` only by its first line, which `sanitize` keeps the model from writing.
pub fn marks(login: &str, body: &str, sha: &str) -> bool {
  login == BOT
    && is_sha(sha)
    && body.lines().next().and_then(|line| line.strip_prefix(MARKER_OPEN)?.strip_suffix(MARKER_CLOSE)) == Some(sha)
}

const SECRET_PREFIXES: [&str; 7] = ["ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_", "sk-ant-"];
/// GitHub rejects a comment body above 65,536 characters.
pub const LIMIT: usize = 60_000;

/// Redacts token-shaped words, disarms HTML comments (and so any marker), and caps the length.
pub fn sanitize(text: &str) -> String {
  let mut out = String::with_capacity(text.len().min(LIMIT));
  let mut rest = text;
  while let Some(c) = rest.chars().next() {
    if rest.starts_with("<!--") {
      out.push_str("&lt;!--");
      rest = &rest[4..];
    } else if SECRET_PREFIXES.iter().any(|prefix| rest.starts_with(prefix)) {
      let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-')).unwrap_or(rest.len());
      out.push_str("[redacted]");
      rest = &rest[end..];
    } else {
      out.push(c);
      rest = &rest[c.len_utf8()..];
    }
    if out.len() >= LIMIT {
      out.push_str("\n\n(truncated)");
      break;
    }
  }
  out
}

/// The published comment, or `None` when the review returned nothing to publish.
pub fn comment(sha: &str, summary: &str) -> Option<String> {
  let summary = sanitize(summary);
  if !is_sha(sha) || summary.trim().is_empty() {
    return None;
  }
  Some(format!(
    "{MARKER_OPEN}{sha}{MARKER_CLOSE}\n### Claude advisory review (non-blocking)\n\nReviewed head `{sha}`.\n\n{summary}\n"
  ))
}

/// One of the repository secrets `CLAUDE_API_KEY_1` to `CLAUDE_API_KEY_3`, or none.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyChoice {
  Key1,
  Key2,
  Key3,
  NoKey,
}

/// The keys a run tries, in order. Only registered keys appear, each once, then `NoKey`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyOrder {
  pub first: KeyChoice,
  pub second: KeyChoice,
  pub third: KeyChoice,
}

/// How far the registered keys are rotated for the current time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Shift {
  Zero,
  One,
  Two,
}

/// The registered keys in their fixed order.
pub fn registered(key1: bool, key2: bool, key3: bool) -> KeyOrder {
  let none = KeyChoice::NoKey;
  let (first, second, third) = if key1 {
    if key2 {
      (KeyChoice::Key1, KeyChoice::Key2, if key3 { KeyChoice::Key3 } else { none })
    } else if key3 {
      (KeyChoice::Key1, KeyChoice::Key3, none)
    } else {
      (KeyChoice::Key1, none, none)
    }
  } else if key2 {
    (KeyChoice::Key2, if key3 { KeyChoice::Key3 } else { none }, none)
  } else if key3 {
    (KeyChoice::Key3, none, none)
  } else {
    (none, none, none)
  };
  KeyOrder { first, second, third }
}

/// How many keys are registered.
pub fn registered_count(key1: bool, key2: bool, key3: bool) -> u64 {
  if key1 {
    if key2 {
      if key3 { 3 } else { 2 }
    } else if key3 {
      2
    } else {
      1
    }
  } else if key2 {
    if key3 { 2 } else { 1 }
  } else if key3 {
    1
  } else {
    0
  }
}

/// The interval number `turn` advances the rotation by one place among `count` keys.
pub fn shift(turn: u64, count: u64) -> Shift {
  if count < 1 {
    Shift::Zero
  } else {
    let place = turn % count;
    if place < 1 {
      Shift::Zero
    } else if place < 2 {
      Shift::One
    } else {
      Shift::Two
    }
  }
}

/// Rotates the registered prefix of `order`. A shift of two only occurs with three keys.
pub fn rotate(order: KeyOrder, by: Shift) -> KeyOrder {
  match by {
    | Shift::Zero => order,
    | Shift::One => match order.third {
      | KeyChoice::NoKey => KeyOrder { first: order.second, second: order.first, third: order.third },
      | _ => KeyOrder { first: order.second, second: order.third, third: order.first },
    },
    | Shift::Two => KeyOrder { first: order.third, second: order.first, third: order.second },
  }
}

/// The keys to try at `unix_seconds`: the registered keys, rotated by one place every 60
/// seconds, so concurrent runs spread over the keys without any shared state.
pub fn try_order(unix_seconds: u64, key1: bool, key2: bool, key3: bool) -> KeyOrder {
  let turn = unix_seconds / 60;
  rotate(registered(key1, key2, key3), shift(turn, registered_count(key1, key2, key3)))
}

/// How many keys a run has tried so far.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tried {
  Zero,
  One,
  Two,
  Three,
}

/// How one attempt ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
  Reviewed,
  KeyFailure,
  OtherFailure,
}

/// What a run does next.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Step {
  Try(KeyChoice),
  Reviewed,
  Stopped,
  Exhausted,
  Unconfigured,
}

/// A failed attempt moves on only when the key itself failed: authentication, rate limit, or
/// exhausted credit. A failure of the review or of the pull request content stops the run.
pub fn classify(succeeded: bool, key_error: bool) -> Outcome {
  if succeeded {
    Outcome::Reviewed
  } else if key_error {
    Outcome::KeyFailure
  } else {
    Outcome::OtherFailure
  }
}

fn attempt(key: KeyChoice, none_left: Step) -> Step {
  match key {
    | KeyChoice::NoKey => none_left,
    | _ => Step::Try(key),
  }
}

/// The next step after `tried` attempts, the last of which ended in `last`.
pub fn next_step(order: KeyOrder, tried: Tried, last: Outcome) -> Step {
  match tried {
    | Tried::Zero => attempt(order.first, Step::Unconfigured),
    | _ => match last {
      | Outcome::Reviewed => Step::Reviewed,
      | Outcome::OtherFailure => Step::Stopped,
      | Outcome::KeyFailure => match tried {
        | Tried::One => attempt(order.second, Step::Exhausted),
        | Tried::Two => attempt(order.third, Step::Exhausted),
        | _ => Step::Exhausted,
      },
    },
  }
}

/// The SDK error codes that mean the key, not the review, failed.
pub fn is_key_error(code: &str) -> bool {
  ApiError::parse(code).is_key_error()
}

impl KeyChoice {
  /// The secret's number, or `none`.
  pub const fn code(self) -> &'static str {
    match self {
      | Self::Key1 => "1",
      | Self::Key2 => "2",
      | Self::Key3 => "3",
      | Self::NoKey => "none",
    }
  }

  pub fn parse(code: &str) -> Option<Self> {
    match code {
      | "1" => Some(Self::Key1),
      | "2" => Some(Self::Key2),
      | "3" => Some(Self::Key3),
      | "none" => Some(Self::NoKey),
      | _ => None,
    }
  }
}

impl Step {
  /// The reason a run ends, for the job summary.
  pub const fn reason(self) -> &'static str {
    match self {
      | Self::Try(_) => "try",
      | Self::Reviewed => "reviewed",
      | Self::Stopped => "stopped: the review failed for a reason other than its key",
      | Self::Exhausted => "skipped: every registered key failed (authentication, rate limit, or credit)",
      | Self::Unconfigured => "skipped: no CLAUDE_API_KEY_1 to CLAUDE_API_KEY_3 secret is registered",
    }
  }
}

/// The model the review attempts use when `vars.CLAUDE_REVIEW_MODEL` is empty.
pub const DEFAULT_MODEL: &str = "claude-opus-5-5";
/// The longest model name the gate passes on.
pub const MODEL_LIMIT: usize = 100;

/// What the gate does with `vars.CLAUDE_REVIEW_MODEL` (`tools/xtask/specs/claude_review_model.qnt`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelChoice {
  /// The variable is empty, so the attempts use `DEFAULT_MODEL`.
  Default,
  /// A plain name, which the attempts use as it is.
  Named,
  /// The action splits `claude_args` like a shell, so a value with a separator, a quote or a
  /// leading `-` could add a flag the contract never reviewed. The run stops instead.
  Rejected,
}

/// What the gate observes about `vars.CLAUDE_REVIEW_MODEL`: the spec's `Value`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ModelValue {
  pub empty: bool,
  /// Starts with `-`, so it would read as a flag.
  pub leading_dash: bool,
  /// Holds a character other than letters, digits, `.`, `-`, `_` and `:`. Only those never split
  /// or quote a shell word.
  pub separator: bool,
  /// Longer than `MODEL_LIMIT`.
  pub too_long: bool,
}

pub fn observe_model(var: &str) -> ModelValue {
  let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':');
  ModelValue {
    empty: var.is_empty(),
    leading_dash: var.starts_with('-'),
    separator: !var.chars().all(plain),
    too_long: var.len() > MODEL_LIMIT,
  }
}

/// The choice for an observed value, proved in Lean (`tools/lean/ClaudeReview.lean`): a name is
/// used only when it is plain, and the default only when the variable is empty.
pub fn choose_model(value: ModelValue) -> ModelChoice {
  if value.empty {
    ModelChoice::Default
  } else if value.leading_dash || value.separator || value.too_long {
    ModelChoice::Rejected
  } else {
    ModelChoice::Named
  }
}

pub fn model_choice(var: &str) -> ModelChoice {
  choose_model(observe_model(var))
}

/// The model name the attempts use, or `None` when the run must stop.
pub fn model(var: &str) -> Option<&str> {
  match model_choice(var) {
    | ModelChoice::Default => Some(DEFAULT_MODEL),
    | ModelChoice::Named => Some(var),
    | ModelChoice::Rejected => None,
  }
}

impl ModelChoice {
  /// The spec's name for the choice.
  pub const fn code(self) -> &'static str {
    match self {
      | Self::Default => "default",
      | Self::Named => "named",
      | Self::Rejected => "rejected",
    }
  }
}

/// The API error code on the last attempt's CLI API-error message: the SDK's documented
/// `SDKAssistantMessageError` codes, each kept apart so an unavailable model and an account on hold
/// read differently. Only these fixed codes are ever printed or published, never the message text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApiError {
  AuthenticationFailed,
  OauthOrgNotAllowed,
  AccountOnHold,
  VerificationRequired,
  BillingError,
  RateLimit,
  Overloaded,
  InvalidRequest,
  ModelNotFound,
  ServerError,
  Unknown,
  MaxOutputTokens,
  CloudCredentialError,
  /// A code this version does not know.
  Unrecognized,
  /// The attempt ended without an API-error message.
  Absent,
}

impl ApiError {
  /// The SDK's codes, in its order.
  pub const DOCUMENTED: [Self; 13] = [
    Self::AuthenticationFailed,
    Self::OauthOrgNotAllowed,
    Self::AccountOnHold,
    Self::VerificationRequired,
    Self::BillingError,
    Self::RateLimit,
    Self::Overloaded,
    Self::InvalidRequest,
    Self::ModelNotFound,
    Self::ServerError,
    Self::Unknown,
    Self::MaxOutputTokens,
    Self::CloudCredentialError,
  ];

  pub const fn code(self) -> &'static str {
    match self {
      | Self::AuthenticationFailed => "authentication_failed",
      | Self::OauthOrgNotAllowed => "oauth_org_not_allowed",
      | Self::AccountOnHold => "account_on_hold",
      | Self::VerificationRequired => "verification_required",
      | Self::BillingError => "billing_error",
      | Self::RateLimit => "rate_limit",
      | Self::Overloaded => "overloaded",
      | Self::InvalidRequest => "invalid_request",
      | Self::ModelNotFound => "model_not_found",
      | Self::ServerError => "server_error",
      | Self::Unknown => "unknown",
      | Self::MaxOutputTokens => "max_output_tokens",
      | Self::CloudCredentialError => "cloud_credential_error",
      | Self::Unrecognized => "unrecognized",
      | Self::Absent => "none",
    }
  }

  /// Any text maps to a variant, so a value read from a log or an output is never echoed.
  pub fn parse(code: &str) -> Self {
    match code {
      | "" | "none" => Self::Absent,
      | _ => Self::DOCUMENTED.iter().copied().find(|e| e.code() == code).unwrap_or(Self::Unrecognized),
    }
  }

  /// The key, not the review, failed: authentication, rate limit, or exhausted credit. Every other
  /// code, an account on hold included, stops the run instead of trying another key.
  pub const fn is_key_error(self) -> bool {
    matches!(self, Self::AuthenticationFailed | Self::RateLimit | Self::BillingError)
  }
}

/// What the gate observes about one secret through workflow expressions, never its value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyShape {
  pub registered: bool,
  /// The workflow passed the shape flags; an older workflow file does not.
  pub checked: bool,
  /// Starts with `sk-ant-api`, the prefix of a Console API key.
  pub api_prefix: bool,
  /// Holds a space, a line break or a tab anywhere, a trailing newline from a paste included.
  pub whitespace: bool,
}

/// The gate's verdict on one secret (`tools/xtask/specs/claude_review_diagnosis.qnt`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyCheck {
  Unset,
  Unchecked,
  Whitespace,
  NotApiKey,
  WellFormed,
}

pub fn check_key(shape: KeyShape) -> KeyCheck {
  if !shape.registered {
    KeyCheck::Unset
  } else if !shape.checked {
    KeyCheck::Unchecked
  } else if shape.whitespace {
    KeyCheck::Whitespace
  } else if !shape.api_prefix {
    KeyCheck::NotApiKey
  } else {
    KeyCheck::WellFormed
  }
}

impl KeyCheck {
  pub const ALL: [Self; 5] = [Self::Unset, Self::Unchecked, Self::Whitespace, Self::NotApiKey, Self::WellFormed];

  pub const fn code(self) -> &'static str {
    match self {
      | Self::Unset => "unset",
      | Self::Unchecked => "unchecked",
      | Self::Whitespace => "whitespace",
      | Self::NotApiKey => "not_api_key",
      | Self::WellFormed => "well_formed",
    }
  }

  /// Anything but a known code, an empty output included, is `Unchecked`.
  pub fn parse(code: &str) -> Self {
    Self::ALL.iter().copied().find(|c| c.code() == code).unwrap_or(Self::Unchecked)
  }
}

/// Where the CLI took its key from: `apiKeySource` of the session's init message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeySource {
  /// `ANTHROPIC_API_KEY`, the variable the action fills from `anthropic_api_key`.
  Environment,
  /// `none`, or no session started.
  Absent,
  /// Any other source.
  Other,
}

impl KeySource {
  pub fn parse(source: Option<&str>) -> Self {
    match source {
      | Some("ANTHROPIC_API_KEY") => Self::Environment,
      | None | Some("none") => Self::Absent,
      | Some(_) => Self::Other,
    }
  }

  pub const fn code(self) -> &'static str {
    match self {
      | Self::Environment => "env",
      | Self::Absent => "none",
      | Self::Other => "other",
    }
  }
}

/// Why an attempt's key was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Diagnosis {
  NotAuthentication,
  Whitespace,
  NotApiKey,
  NotPassed,
  Unchecked,
  Revoked,
  /// The API accepted the key but its organization's budget is used up (`billing_error`).
  OutOfCredit,
}

/// Narrows a rejected key in order: its shape, then whether the CLI saw it, then the key itself.
/// A used-up budget is named `OutOfCredit` whatever the shape or source, since the API accepted
/// the key; only an authentication failure is narrowed. `check` is the attempted key's own verdict.
pub fn diagnose(check: KeyCheck, source: KeySource, error: ApiError) -> Diagnosis {
  match error {
    | ApiError::BillingError => Diagnosis::OutOfCredit,
    | ApiError::AuthenticationFailed => match check {
      | KeyCheck::Whitespace => Diagnosis::Whitespace,
      | KeyCheck::NotApiKey => Diagnosis::NotApiKey,
      | KeyCheck::Unset | KeyCheck::Unchecked | KeyCheck::WellFormed => match source {
        | KeySource::Environment => match check {
          | KeyCheck::WellFormed => Diagnosis::Revoked,
          | _ => Diagnosis::Unchecked,
        },
        | _ => Diagnosis::NotPassed,
      },
    },
    | _ => Diagnosis::NotAuthentication,
  }
}

impl Diagnosis {
  pub const ALL: [Self; 7] = [
    Self::NotAuthentication,
    Self::Whitespace,
    Self::NotApiKey,
    Self::NotPassed,
    Self::Unchecked,
    Self::Revoked,
    Self::OutOfCredit,
  ];

  pub const fn code(self) -> &'static str {
    match self {
      | Self::NotAuthentication => "not_authentication",
      | Self::Whitespace => "whitespace",
      | Self::NotApiKey => "not_api_key",
      | Self::NotPassed => "not_passed",
      | Self::Unchecked => "unchecked",
      | Self::Revoked => "revoked",
      | Self::OutOfCredit => "out_of_credit",
    }
  }

  /// Anything but a known code, an empty output included, is `NotAuthentication`.
  pub fn parse(code: &str) -> Self {
    Self::ALL.iter().copied().find(|d| d.code() == code).unwrap_or(Self::NotAuthentication)
  }

  /// What the diagnosis says about the key. Only a rejected key gets a remedy; any other error
  /// says the key is not blamed.
  pub const fn advice(self) -> &'static str {
    match self {
      | Self::NotAuthentication => "the API error is not an authentication failure, so the key is not blamed",
      | Self::Whitespace => "the secret holds a space or a line break; set it again without them",
      | Self::NotApiKey => "the secret does not start with `sk-ant-api`; store a Console API key",
      | Self::NotPassed => "the CLI did not read the key from `ANTHROPIC_API_KEY`; check the attempt's `anthropic_api_key` input",
      | Self::Unchecked => "the workflow passed no shape flags for the secret, so its shape is unknown",
      | Self::Revoked => {
        "the key passed the shape checks and reached the CLI, yet the API rejected it; it may be revoked, deleted, \
         expired or mistyped, so check it in the Console and create a new key if needed"
      },
      | Self::OutOfCredit => {
        "the API accepted the key but its budget is used up (credit balance too low); add credit or raise the spend \
         limit in the Console, the key itself need not be replaced"
      },
    }
  }
}

/// How a workflow expression selects from `secrets` (`tools/xtask/specs/claude_review_secret_reads.qnt`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SecretSelector {
  /// `secrets.NAME`.
  Property,
  /// `secrets['NAME']`.
  Quoted,
  /// A computed name, `secrets.*` or the whole context: Actions sends the runner every secret.
  Other,
}

/// One `secrets` reference in a workflow expression.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SecretRead {
  pub selector: SecretSelector,
  /// An enclosing `toJSON(...)` holds it, which CodeQL reports as exposing every secret.
  pub serialized: bool,
}

/// A read `xtask check-workflows` accepts: a literal name, never serialized.
pub fn literal_read(read: SecretRead) -> bool {
  match read.selector {
    | SecretSelector::Property | SecretSelector::Quoted => !read.serialized,
    | SecretSelector::Other => false,
  }
}
