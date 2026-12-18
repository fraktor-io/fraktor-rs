// SPDX-License-Identifier: Apache-2.0
pub const GATE: &str = "51f168049c2764fea7811fe4f66b599aed9fcca5dfa0f22ebdb13da5b3624460";
pub const ROUTE: &str = r#"${{ github.event_name == 'merge_group'
  && fromJSON('["self-hosted", "linux", "fraktor-mq"]')
  || github.event_name == 'schedule'
  && fromJSON('["self-hosted", "linux", "fraktor", "fraktor-pr"]')
  || (github.event_name == 'pull_request'
      && github.event.pull_request.head.repo.full_name == github.repository
      && fromJSON('["self-hosted", "linux", "fraktor", "fraktor-pr"]')
      || 'ubuntu-latest') }}"#;
pub const SELECT: &str = r#"${{ !cancelled() && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'check') && needs.pr-ci-jobs.outputs.docs-only != 'true' && !(github.event_name == 'pull_request' && github.event.pull_request.draft) }}"#;
// Each digest covers the complete step mapping with sorted keys, excluding the independently checked action revision.
pub const CHECK_TESTS: &[(&str, &str)] = &[
  ("Record the job's start", "ee580e2f295b93b31989c1758d6729355e9598d9bcd0bc67bd3a968bfdb50eec"),
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Verify PR test merge parents", "b48c57d21ec2726f230d81566431d034cc92469b0a439df66c0bc80c6e83ed24"),
  ("Verify merge group parents", "774e8f7741f727232ba5978a0487ef1a4207bf924c066f12a6c8ce113b4a2d55"),
  (
    "Ignored tests name no issue this PR closes (#1557)",
    "eb4c1b1bbb3d3ed2bb3fb41b0e1f25375f4104aba26c63ae570a98f8b5f57e29",
  ),
  ("Report Quint and MBT gaps", "14ff6ff4d49fdff7d2c7334b7714427c695495a830a7c25b6885d063c0dc49f7"),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Swatinem/rust-cache", "94566edcbfddb87b7c32b06b0fb6d5d86be615cfed66c327c5e5e98f89768423"),
  ("Replay draft decisions", "c880465e4cd2028dd77e9be920f0f8ea2be363fe0be026e9b0ac326ce2ac3e53"),
  ("Download nextest archive", "64f99bdd89a93f4b3997eff8fa65b71ec9edf519bedc47c325f299cc6f750bd5"),
  ("install-nextest", "7850101a3bb817db087405b33fd8b60f0b5ea888737944f3050b0e66532d0aaf"),
  ("check-inventory", "b72574950bb387d4fd82f63905340c2950fe335bcea132a9b82585a0660af1d3"),
  ("check-run", "27e54e5946e2f88346c5a07da6135143a1aab0dc07ccfcf6d911487d00a83823"),
  ("cargo test (port contracts with tokio)", "4094b01a09e6942550aa4b3a2a8a271a9894b42c6a44c058e4c5274de917e60a"),
  ("cargo test (tracing logger)", "e7cef846be1f886095de5ea461cc24d69ed61957c86edc5ebfb04f1ec4a0efdd"),
  ("Workflow replays", "3092dc54a65233b876fa3eb4d562d0edb7700e5c99ed9eada6f68d12f44544e0"),
  ("quint shards domain (#2620)", "b3fb56ce6db3eacd3ddc6e12e76a68aa5ff2b19d22f3f1e9ec2c4883423f1269"),
  ("syn-check tests", "fd8ec9b89c9b82b1ba9de9c7bbdcb976f8803c6288e62066daa3eb1416ef745e"),
  ("MBT replays are selected", "c7417dbfa88cca3e877f627ae459baf4f6dce2c2f871dfa7a44d6227ea0e1b13"),
  ("Report candidate MBT replay selection", "7845abb5affc67d6d9153c6af90ff945ad606d6a07691e97b1746b7928f260f6"),
  ("Run time against the limit", "6080c46970c1ca22745de2619cdff5d766f02c0878134a0506ae4b7d911c3a22"),
  ("Record tests evidence", "572506b19386be15875a7def5e3172e72bd5cbf4795a63bff4123684d2eb16e2"),
];
pub const CHECK_LINTS: &[(&str, &str)] = &[
  ("Record the job's start", "ee580e2f295b93b31989c1758d6729355e9598d9bcd0bc67bd3a968bfdb50eec"),
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Verify PR test merge parents", "b48c57d21ec2726f230d81566431d034cc92469b0a439df66c0bc80c6e83ed24"),
  ("Verify merge group parents", "774e8f7741f727232ba5978a0487ef1a4207bf924c066f12a6c8ce113b4a2d55"),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Swatinem/rust-cache", "28a079d0778efaf17fc068c369c63bfbf4147d9cec6851d3bf7c01e01b81e723"),
  ("actor Cargo dependency directions (#930)", "367ad79f47ed3f7c3cd9bfdf789f9e749a6f152052b9cbf0a9481aa027dd903d"),
  ("actor source dependency directions (#930)", "4558a985177296d2a97ea3512713a9a2043a64d8ded13b1c894ee57b95da6f34"),
  ("execution host definers carry links (#999)", "bf9faa34b79c1e27af03f34856c0f2360ed47dcacd9b368bf1b3da67b773974d"),
  ("kernel source tests manifest (#1021)", "5f0fcfecf7c1ffa9a965915a5a6b6e15df5c1e73aedb1f5aeedb8992d91200e8"),
  ("cargo clippy", "02508e4203ee3ba8902df816611aa3fea25f09ebc2d9534627532ad90b49bb41"),
  ("cargo clippy (kernel crate alone,", "1c67fe0bf897bb28132d75816c31a51e3b1bf5658e3b73c289c63f063724fc46"),
  ("cargo fmt", "6931f6b80a794f5cdc6edd6577d8ef2362933a418abac13f4ded1d6de5f01336"),
  ("cargo check (no_std, thumbv7em)", "dbf8d13a0090e689b6d91326b1a671d01f0fb5c709aebd60731249acec07616f"),
  (
    "cargo check (no_std, thumbv7em, blocking waits)",
    "64f6325806a79cf805621ab8a85b7b42164ba5abfcdde5c7fbd3859927b52d14",
  ),
  ("no-test-support verify (#440)", "bb53c2c7657eea1c24c09fc872fb28dbb49930e3e13d3032dba1fc9a26e194fc"),
  ("lock discipline trial (#1286,", "8ab0f5724f58896d4718b9901188f2268c207e03315b77d3af5e31d0b98bf413"),
  ("Workspace doctests", "449131704699117eac995dce55c41d9871fbee2388d77c3780e085d80f3ea9b5"),
  ("No syn-check suppression comments", "1e87700701c8362c355d686b7e03a47d96304f2c3077e966804df51e61700cda"),
  ("syn checker at the base", "2c85f3742ece21449b87cd46ba588d354748d63f486da99e3b651b1bcb4e9d66"),
  ("syn checker", "7cac9591d7081bd6dce6dcf46573bc41cf49980bc1495d3fead41f5908a9a91d"),
  ("PR public API additions", "dbfe2ee7695bcd9bfe622c1cd89ef5b5370749a1985cc25c3a5c099d5c1f7664"),
  ("Run time against the limit", "6080c46970c1ca22745de2619cdff5d766f02c0878134a0506ae4b7d911c3a22"),
  ("Record lints evidence", "0c8ddfdb12e3c5649b804c58c83def0eba8b67c8200402537a14eadd33e044a1"),
];
pub const CHECK: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Validate workflow and dependencies", "9af0c3470ad99fc3926f279ea1be2e7024cb1b18711e9abdec6e20b3709a03c2"),
  ("Verify check evidence", "681ed9996e910c59a0a4b127b1f9e95562caf791a0fd996f7cc1cdc02f2b8e7d"),
  ("Publish verified completion", "e86b6776dbfee0182983164a90944c15efea4d47dc67ac6563d9395472d8d4ee"),
];
pub const TESTS: &[&str] =
  &["Inventory", "Nextest", "Port", "Tracing", "Draft", "Workflow", "Shards", "SynTests", "Replays"];
pub const LINTS: &[&str] = &[
  "Docs",
  "Clippy",
  "KernelClippy",
  "Fmt",
  "Thumb",
  "Blocking",
  "Support",
  "Lock",
  "Dependencies",
  "Architecture",
  "Hosts",
  "Manifest",
  "Suppression",
  "BaseSyn",
  "Syn",
];

/// Both workers must appear together and the public check job is always required.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layout {
  Single,
  B2,
}

impl Layout {
  pub fn detect(check: bool, tests: bool, lints: bool) -> Option<Self> {
    match (check, tests, lints) {
      | (true, false, false) => Some(Self::Single),
      | (true, true, true) => Some(Self::B2),
      | _ => None,
    }
  }
}

/// The jobs of ci.yml that run `syn-check lock-issues`. Each reads issue states with its own token,
/// so it needs `issues: read` and `GH_TOKEN` (#1172).
pub const ISSUE_READERS: &[&str] = &["check-lints"];
pub const SELECTED: &[&str] = &[
  "kernel-no-std",
  "id-allocator",
  "execution-host-link-check",
  "embedded-link-check",
  "fsm-timer-scan-coverage",
  "condition-one-coverage",
];
pub const LOCAL: &[&str] = &["check", "fast-gates", "docs-check", "no-std-reentry"];
pub const CI_ONLY: &[&str] =
  &["pr-ci-jobs", "quint-parts", "quint", "windows", "cargo-mutants", "bug-pr-mbt", "ignored-tests"];
pub const SINGLE: &[(&str, &str)] = &[
  ("Record the job's start", "ee580e2f295b93b31989c1758d6729355e9598d9bcd0bc67bd3a968bfdb50eec"),
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Verify PR test merge parents", "b48c57d21ec2726f230d81566431d034cc92469b0a439df66c0bc80c6e83ed24"),
  ("Verify merge group parents", "774e8f7741f727232ba5978a0487ef1a4207bf924c066f12a6c8ce113b4a2d55"),
  (
    "Ignored tests name no issue this PR closes (#1557)",
    "eb4c1b1bbb3d3ed2bb3fb41b0e1f25375f4104aba26c63ae570a98f8b5f57e29",
  ),
  ("Report Quint and MBT gaps", "14ff6ff4d49fdff7d2c7334b7714427c695495a830a7c25b6885d063c0dc49f7"),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Swatinem/rust-cache", "b8ed98f067d8ff6b70b4e48d120ff3ac094a05ee744c30119e9730ec3373a75c"),
  ("actor Cargo dependency directions (#930)", "8bb06a00a3b30060e01c10fea6f03918422589c21bd7d87f8ef09a8364ae4f7e"),
  ("actor source dependency directions (#930)", "7e8a2cecd50e2cd40a5a59f203a4209d2fe8055f5f242e7db2b09bf632782a54"),
  ("execution host definers carry links (#999)", "9d08b230011f060f873f5802f794f0836aac3f5cf7a80becfaedfdea210cbdc4"),
  ("kernel source tests manifest (#1021)", "806a806215c62976128ed333e442685cf0e5e965efc74c70210d9230e3323905"),
  ("Replay draft decisions", "e48e1ecb83726ee0a7685b4541e587b83ca383d109809c5c70004a4424772481"),
  ("cargo test", "57064581951f5def1e3dceffc4466db9d123859a9fb8f323215e6692688a0fc3"),
  ("cargo test (port contracts with tokio)", "c0986ae357910a9d6fec2e70439a3b50c77f65a60133b5a8b1097dffda5e3a17"),
  ("cargo test (tracing logger)", "11b3ec851e60717efe442fb0f3885928878a3f05d872a8f1dc5016b500fdcc60"),
  ("cargo clippy", "d2b4b2620ae6d2ff10fb5dd4ff869b385fab13fbe3b09a270df88fcbb85be23f"),
  ("cargo clippy (kernel crate alone,", "1f7137c619fdb39fc794f938220cbab4da5900677d166a4e1c46c925df6f6040"),
  ("cargo fmt", "0c8d73889b5f7d0f0310b92e9ca5c6ea2d724ee4db7d589a968ea432d1d728cf"),
  ("cargo check (no_std, thumbv7em)", "44032602c87a8e8d3278a3672d057e1da652997d410924f363c3bf8b80ef1c9f"),
  (
    "cargo check (no_std, thumbv7em, blocking waits)",
    "d6615711ba6d9e76d28339381988aaecc1dee2188ceadee4ba9ec2528f2b54c0",
  ),
  ("no-test-support verify (#440)", "87a26318341ff1a221449c7187cfb0951dae823b8268d78b0d92e4a5a4bda974"),
  ("lock discipline trial (#1286,", "fa73708189ff9b4889c708730cb78575b20b83e4dc8e18074008ee85fe56417a"),
  ("Workflow replays", "7886db8c03de6a7eecb78dec6e585015656e6e38d833af78b05020c077167468"),
  ("quint shards domain (#2620)", "6090b7255d1b6bbba94d49bd2d9f4fa45fa2ceba19f296c9eb6b72b327aa3fc3"),
  ("syn-check tests", "b462c5bddd56547b119f4b54f08ceed56842bf5a19a05cfb307ee86a84ebc6b1"),
  ("No syn-check suppression comments", "d6ede9b3f5a148dd07c822f9d3072a2c5d6940b505731b3114cf44390ea4d93c"),
  ("syn checker at the base", "10dcb29d94fde2dfe0b359f907ffdcf8c517dbff62d9227a3372ea205ca2ee68"),
  ("PR public API additions", "dbfe2ee7695bcd9bfe622c1cd89ef5b5370749a1985cc25c3a5c099d5c1f7664"),
  ("MBT replays are selected", "d09071b3befe18867ac6cd93828c31b3ad8154d91620f67e6ff85170302bb299"),
  ("Report candidate MBT replay selection", "7845abb5affc67d6d9153c6af90ff945ad606d6a07691e97b1746b7928f260f6"),
  ("Run time against the limit", "6080c46970c1ca22745de2619cdff5d766f02c0878134a0506ae4b7d911c3a22"),
];
pub const FAST_GATES: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Fetch the commits the gates compare with", "d57bfaca9928617c901b7807cee5a2cac7b3ad099eff47b144256d1c9cc74e35"),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Swatinem/rust-cache", "b8ed98f067d8ff6b70b4e48d120ff3ac094a05ee744c30119e9730ec3373a75c"),
  ("cargo fmt", "f76e3d7f0ee9b30d1610b76ac4bed2939f38b8a1418e4d04433c790589b0ca79"),
  ("actions/setup-node", "b1114cddb40652f2e575ea03f067c255e591fcb57dc96f5a9a1c6d9ef3c8fece"),
  ("j5ik2o/ci/actions/aislop-bootstrap-verify", "d229917c58c700b4d67bbe88c751eb0e7a4b2b518d1c2b75f361fdf2d7d023dd"),
  ("npm ci", "2158a9cc1051d8f01cd16b4db29cee6f50833c819f0ac8dbb9e9670da228e21b"),
  ("Pekko source", "e9216b8db9416fe14b37ea6d86c8f7821da73ece060b47c82dcd26d6b0d76a83"),
  ("Fast gates (python, ledger, license, hygiene)", "8ed4165f68a14f5bcf8994965e264671cd86d1f427751f42f7f4cfe79e7f14c3"),
  ("Install pinned cargo-deny (#2675)", "a5d365e290c0563106d2a1f554cd0eb6194e38c8eabe0abd8259c10a99612f81"),
  ("Dependency licenses (#2675)", "d82172236027a7c046ddb3a8d81d64fd900111574b7a83ce2d27460c6b2163ed"),
  ("check:aislop", "a21114c678ebfec350b09f3e2aa6c708ee982e7b070b3074f0279a76b44c763b"),
];
pub const DOCS_CHECK: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Verify PR test merge parents", "b48c57d21ec2726f230d81566431d034cc92469b0a439df66c0bc80c6e83ed24"),
  ("Verify merge group parents", "774e8f7741f727232ba5978a0487ef1a4207bf924c066f12a6c8ce113b4a2d55"),
  (
    "Ignored tests name no issue this PR closes (#1557)",
    "eb4c1b1bbb3d3ed2bb3fb41b0e1f25375f4104aba26c63ae570a98f8b5f57e29",
  ),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Fast gates (docs-only)", "2865f0f9ff1d264079007b40136724c97de3c45329e0ee5aadf6a7e7fe59662f"),
];
pub const EVENTS: &[(&str, &str)] = &[
  ("sonarqube-cloud.yml", "2db9d4418ad34bf773176bc213bca7077bd495a2454c23096478ba6ce9a68b28"),
  ("ci.yml", "e6f804823de3a6e063554767b8e7c6468d08367b76d8ac67ec3197097f4a6b3e"),
  ("lean-verify.yml", "d54583a9f2550f737d70639be1c967cfeecbeac488e4a9c328638df6e9ade589"),
  ("main-pr-ci.yml", "ba861a59828d2d9c924c1667f22705c5931ee7d0a8a326a437cfe90f452b87a9"),
  ("quint-verify.yml", "c5bc8ea90ac9e36c88e8ac0eb4717e68e80bf5284e754d9cd162599a85ac3bc3"),
];
pub const SONAR: &[(&str, &str)] = &[
  ("Skip other refs", "022969c2ce785b5b6051732e22fdad9ac0def36b1be0cb7de80589070cf665f5"),
  ("Skip automatic analysis", "263f521526380b23d2d76b1f93006b0a85b32c482e3ecea7e5a242b40d468577"),
  ("Require token for dispatch", "563b9f5f5bfa306c420f9b822358a9163d7f5ef2382614387b5823ff5b36ff28"),
  ("actions/checkout", "6d9cdb8aaf2383c0afa1d94b75b1ff53886e79df1051b6f99498d9e5eaff2752"),
  ("Read current main", "600ecf662101ef657415d2a14ff654498ab7591b0b570e53aefaabb77da1577e"),
  ("Skip stale analysis", "008aa595e5e4e45397336e52c1b7edf2b2295eb0a7904bae2c5ba3aaa4e632e4"),
  ("SonarSource/sonarqube-scan-action", "bb29603bf39dfb0ebf0bd79c6d4f34c4303c62a21db46e98690fc15a9a927c17"),
];

pub const IGNORED_TESTS: &[(&str, Option<&str>, &str)] = &[
  (
    "workspace",
    None,
    r#"PATH="$PWD/node_modules/.bin:$PATH" cargo test --locked --workspace --no-fail-fast -- --ignored"#,
  ),
  (
    "kernel source tests",
    Some("${{ !cancelled() }}"),
    concat!(
      r#"PATH="$PWD/node_modules/.bin:$PATH" cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml "#,
      "--lib --no-default-features --features test-support,blocking-api --no-fail-fast -- --ignored",
    ),
  ),
];
/// The reviewed concurrency group of every workflow a push to main starts, with whitespace collapsed (#1217).
/// GitHub keeps at most one pending run per group and ends the replaced one as `cancelled`, so each group gives a
/// push to main a group of its own by naming `github.sha`.
pub const MAIN_PUSH_GROUPS: &[(&str, &str)] = &[
  (
    "main-smoke.yml",
    "${{ format('main-smoke-{0}', github.sha) }}",
  ),
  (
    "codeql.yml",
    "${{ github.run_attempt != '1' && format('codeql-rerun-{0}', github.run_id) || github.event_name == 'push' && \
     format('codeql-push-{0}', github.sha) || format('codeql-{0}', github.event.pull_request.number || github.ref) }}",
  ),
  (
    "codspeed.yml",
    "${{ github.event_name == 'pull_request' && github.run_attempt == '1' && github.event.pull_request.draft == false \
     && format('codspeed-pr-{0}', github.event.pull_request.number) || github.event_name == 'push' && \
     format('codspeed-push-{0}', github.sha) || format('codspeed-run-{0}', github.run_id) }}",
  ),
  (
    "docs-ci.yml",
    "${{ github.event_name == 'merge_group' && format('docs-ci-merge-group-{0}', github.event.merge_group.head_sha) \
     || github.event_name == 'pull_request' && github.run_attempt == '1' && format('docs-ci-pr-{0}', \
     github.event.pull_request.number) || github.event_name == 'push' && github.ref == 'refs/heads/main' && \
     github.run_attempt == '1' && format('docs-ci-push-main-{0}', github.sha) || format('docs-ci-run-{0}-{1}', \
     github.run_id, github.run_attempt) }}",
  ),
  (
    "lean-verify.yml",
    "${{ github.event_name == 'pull_request' && github.run_attempt == '1' && format('lean-verify-pr-{0}', \
     github.event.pull_request.number) || (github.event_name == 'schedule' || github.event_name == \
     'workflow_dispatch') && 'lean-verify-full' || github.event_name == 'push' && format('lean-verify-push-{0}', \
     github.sha) || format('lean-verify-run-{0}', github.run_id) }}",
  ),
  (
    "line-count.yml",
    "${{ github.event_name == 'push' && format('line-count-push-{0}', github.sha) || format('line-count-{0}', \
     github.ref) }}",
  ),
  (
    "pr-readiness.yml",
    "${{ github.event_name == 'push' && format('pr-readiness-push-{0}', github.sha) || 'pr-readiness' }}",
  ),
  (
    "pr-readiness-tests.yml",
    "${{ github.event_name == 'push' && format('pr-readiness-tests-push-{0}', github.sha) || \
     format('pr-readiness-tests-run-{0}', github.run_id) }}",
  ),
  (
    "scorecard.yml",
    "${{ github.event_name == 'push' && format('scorecard-push-{0}', github.sha) || format('scorecard-{0}', \
     github.ref) }}",
  ),
  (
    "sonarqube-cloud.yml",
    "${{ github.event_name == 'push' && format('sonarqube-cloud-push-{0}', github.sha) || \
     format('sonarqube-cloud-{0}', github.ref) }}",
  ),
  (
    "security.yml",
    "${{ github.run_attempt != '1' && format('security-rerun-{0}', github.run_id) || github.event_name == 'push' && \
     format('security-push-{0}', github.sha) || format('security-{0}', github.event.pull_request.number || \
     github.ref) }}",
  ),
];
/// The `cancel-in-progress` values that are false on a push, so no run started by a push to main is cancelled.
pub const MAIN_PUSH_CANCEL: &[&str] = &["false", "${{ github.event.action == 'synchronize' }}"];
/// The cron of ci.yml's heavy checks on main: once an hour, never on a push (#1217).
pub const HEAVY_SCHEDULE: &str = "17 * * * *";
/// The only jobs of main-smoke.yml, the light test of each push to main. `fast-gates` repeats ci.yml's fast-gates
/// steps; `build` runs the steps below.
pub const SMOKE_JOBS: &[&str] = &["build", "fast-gates"];
pub const SMOKE_BUILD: &[(&str, &str)] = &[
  ("actions/checkout", "53bd7d801347a571c367a57d256ae6544e523ecd9b3bf9f54ebbc0fd2aac6173"),
  ("Swatinem/rust-cache", "f92602bbbffd512604a5df678fa3723b05684e8db82f16eed7756d392016f9d5"),
  ("cargo build", "c882fac8a816fcdc0aab169868971ec5ca488756307641e41f827bc830165a6b"),
];
