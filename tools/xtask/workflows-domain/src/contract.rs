// SPDX-License-Identifier: Apache-2.0
use crate::routing::Job;

/// The GitHub App that publishes CI Success, the one required check of main (#1269). Branch
/// protection pins the check to it.
pub const CI_SUCCESS_APP_ID: i64 = 6226862;
/// The per-PR Ready-time tag job that Lean Verify and PR readiness tests emit so `pr-readiness
/// ci-success` can attribute runs to a PR without counting Draft-time runs (#1269).
pub const CI_SUCCESS_TAG_JOB: &str = "ci-success-tag";
pub const CI_SUCCESS_TAG_NAME: &str = "CI Success tag #${{ github.event.pull_request.number }}";
pub const CI_SUCCESS_TAG_IF: &str = "github.event_name == 'pull_request' && github.event.pull_request.draft == false";
pub const GATE: &str = "7ea86fb6eca9ea4a5fa875cbd54bf834be36618416a27524ab39702d3f6e62b6";

/// Every job of the contracted workflows whose runner the routing table decides, with its routing
/// kind. `check-workflows` renders each `runs-on` from `routing::rules` and rejects a self-hosted
/// job missing here.
pub const ROUTED: &[(&str, &str, Job)] = &[
  ("ci.yml", "pr-ci-jobs", Job::Entry),
  ("ci.yml", "fast-gates", Job::FastGates),
  ("ci.yml", "check-tests-workspace", Job::Heavy),
  ("ci.yml", "check-tests", Job::Heavy),
  ("ci.yml", "merge-group-preflight", Job::Heavy),
  ("ci.yml", "merge-group-tests", Job::Heavy),
  ("ci.yml", "check-lints", Job::Heavy),
  ("ci.yml", "check-tools", Job::Heavy),
  ("ci.yml", "check", Job::Gate),
  ("ci.yml", "quint", Job::Quint),
  ("ci.yml", "no-std-reentry", Job::Heavy),
  ("ci.yml", "kernel-no-std", Job::Heavy),
  ("ci.yml", "execution-host-link-check", Job::HostLink),
  ("ci.yml", "embedded-link-check", Job::Heavy),
  ("ci.yml", "fsm-timer-scan-coverage", Job::Heavy),
  ("ci.yml", "condition-one-coverage", Job::Heavy),
  ("lean-verify.yml", "changes", Job::Entry),
  ("lean-verify.yml", "verify", Job::LeanProofs),
  ("lean-verify.yml", "gate", Job::Gate),
  ("quint-verify.yml", "changes", Job::Entry),
  ("quint-verify.yml", "quint-verify-pr", Job::Heavy),
  ("quint-verify.yml", "quint-verify-full-changed", Job::Heavy),
  ("quint-verify.yml", "gate", Job::Gate),
  ("quint-verify.yml", "quint-time-margin", Job::Gate),
  ("quint-verify.yml", "quint-verify-full", Job::QuintFull),
  ("quint-verify.yml", "quint-verify-hourly", Job::QuintFull),
];
pub const SELECT: &str = r#"${{ !cancelled() && github.event_name != 'merge_group' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'check') && needs.pr-ci-jobs.outputs.docs-only != 'true' && !(github.event_name == 'pull_request' && github.event.pull_request.draft) }}"#;
pub const SELECT_TOOLS: &str = r#"${{ !cancelled() && github.event_name != 'merge_group' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'check') && needs.pr-ci-jobs.outputs.docs-only != 'true' && needs.pr-ci-jobs.outputs.run-check-tools != 'false' && !(github.event_name == 'pull_request' && github.event.pull_request.draft) }}"#;
// Each digest covers the complete step mapping with sorted keys, excluding the independently checked action revision.
pub const CHECK_TESTS: &[(&str, &str)] = &[
  ("Record the job's start", "ee580e2f295b93b31989c1758d6729355e9598d9bcd0bc67bd3a968bfdb50eec"),
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Verify PR test merge parents", "b48c57d21ec2726f230d81566431d034cc92469b0a439df66c0bc80c6e83ed24"),
  ("Verify merge group parents", "774e8f7741f727232ba5978a0487ef1a4207bf924c066f12a6c8ce113b4a2d55"),
  (
    "Ignored tests name no issue this PR closes (#1557)",
    "eb4c1b1bbb3d3ed2bb3fb41b0e1f25375f4104aba26c63ae570a98f8b5f57e29",
  ),
  ("Report Quint and MBT gaps", "14ff6ff4d49fdff7d2c7334b7714427c695495a830a7c25b6885d063c0dc49f7"),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Swatinem/rust-cache", "94566edcbfddb87b7c32b06b0fb6d5d86be615cfed66c327c5e5e98f89768423"),
  ("./.github/actions/cargo-make", "4103de1d2e29199ee298beada4c42174786d66e16faa4c3e23cddce4b717edd9"),
  ("Download nextest archive", "50e897066918e3419b5cd05a0cb7aa005948a951e1009334723e230bc4b1df63"),
  ("install-nextest", "7850101a3bb817db087405b33fd8b60f0b5ea888737944f3050b0e66532d0aaf"),
  ("check-inventory", "b72574950bb387d4fd82f63905340c2950fe335bcea132a9b82585a0660af1d3"),
  ("check-run", "27e54e5946e2f88346c5a07da6135143a1aab0dc07ccfcf6d911487d00a83823"),
  ("cargo test (port contracts with tokio)", "4094b01a09e6942550aa4b3a2a8a271a9894b42c6a44c058e4c5274de917e60a"),
  ("cargo test (tracing logger)", "e7cef846be1f886095de5ea461cc24d69ed61957c86edc5ebfb04f1ec4a0efdd"),
  ("kernel loom tests (#1915)", "52630391e8bc64440af31e3c05fda9f6fb2d46066efc4b114f69c86cdcfbf521"),
  ("MBT replays are selected", "a940d8f24e4ac038480cf6afc3a3049df2b390d5230c5bbf28f07b1963ce8278"),
  ("Report candidate MBT replay selection", "7845abb5affc67d6d9153c6af90ff945ad606d6a07691e97b1746b7928f260f6"),
  ("Run time against the limit", "6080c46970c1ca22745de2619cdff5d766f02c0878134a0506ae4b7d911c3a22"),
  ("Record tests evidence", "572506b19386be15875a7def5e3172e72bd5cbf4795a63bff4123684d2eb16e2"),
];
pub const CHECK_LINTS: &[(&str, &str)] = &[
  ("Record the job's start", "ee580e2f295b93b31989c1758d6729355e9598d9bcd0bc67bd3a968bfdb50eec"),
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "b5e090737062c644dee0756e9b57d14c291bb3f5e639e8331dd20ef5274a3dda"),
  ("Verify PR test merge parents", "b48c57d21ec2726f230d81566431d034cc92469b0a439df66c0bc80c6e83ed24"),
  ("Verify merge group parents", "774e8f7741f727232ba5978a0487ef1a4207bf924c066f12a6c8ce113b4a2d55"),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Swatinem/rust-cache", "28a079d0778efaf17fc068c369c63bfbf4147d9cec6851d3bf7c01e01b81e723"),
  ("actor Cargo dependency directions (#930)", "367ad79f47ed3f7c3cd9bfdf789f9e749a6f152052b9cbf0a9481aa027dd903d"),
  ("actor source dependency directions (#930)", "4558a985177296d2a97ea3512713a9a2043a64d8ded13b1c894ee57b95da6f34"),
  ("execution host definers carry links (#999)", "bf9faa34b79c1e27af03f34856c0f2360ed47dcacd9b368bf1b3da67b773974d"),
  ("kernel source tests manifest (#1021)", "5f0fcfecf7c1ffa9a965915a5a6b6e15df5c1e73aedb1f5aeedb8992d91200e8"),
  ("cargo clippy", "830379c0bd1ec903c7e114da2dd35c62d25ee50369311b9a452f82daa9453aa1"),
  ("cargo clippy (kernel crate alone,", "d92b433f588d6e05a31bd00eff26054ca09a84b4ff8e3b8bc783cfac96cedbb4"),
  ("cargo fmt", "6931f6b80a794f5cdc6edd6577d8ef2362933a418abac13f4ded1d6de5f01336"),
  ("cargo check (no_std, thumbv7em)", "9fe738629caf4ab49590631770941a58cf5feb7fe76fd2d5e7bbbd48557c5e55"),
  (
    "cargo check (no_std, thumbv7em, blocking waits)",
    "64f6325806a79cf805621ab8a85b7b42164ba5abfcdde5c7fbd3859927b52d14",
  ),
  ("no-test-support dependency tree (#440)", "9d83a06c044f824676a110aa299764a64cc083019b9efd7baa454af839661977"),
  ("no-test-support verify (#440)", "3b4bbdbc60dff7151bb53d75e0fa95e1b504af979ed79d2360467bf281c9a707"),
  ("lock discipline trial (#1286,", "8ab0f5724f58896d4718b9901188f2268c207e03315b77d3af5e31d0b98bf413"),
  ("Workspace doctests", "449131704699117eac995dce55c41d9871fbee2388d77c3780e085d80f3ea9b5"),
  ("No syn-check suppression comments", "1e87700701c8362c355d686b7e03a47d96304f2c3077e966804df51e61700cda"),
  ("syn checker at the base", "9249542e99d07d2df74ee0f1d61064989e35ab6ba72ced9eced2482aa500fb48"),
  ("syn checker", "fd909db721a008756946fefb8a9d64debab3602744ce74a7ee354164ff97beae"),
  ("PR public API additions", "dbfe2ee7695bcd9bfe622c1cd89ef5b5370749a1985cc25c3a5c099d5c1f7664"),
  ("Run time against the limit", "6080c46970c1ca22745de2619cdff5d766f02c0878134a0506ae4b7d911c3a22"),
  ("Record lints evidence", "0c8ddfdb12e3c5649b804c58c83def0eba8b67c8200402537a14eadd33e044a1"),
];
pub const CHECK: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("./.github/actions/cargo-make", "4103de1d2e29199ee298beada4c42174786d66e16faa4c3e23cddce4b717edd9"),
  ("Validate workflow and dependencies", "65e32104b9ea149f88e55025221fe0969ac4fdc3b582712521d552dd4dad0506"),
  ("Verify check evidence", "681ed9996e910c59a0a4b127b1f9e95562caf791a0fd996f7cc1cdc02f2b8e7d"),
  ("Publish verified completion", "e86b6776dbfee0182983164a90944c15efea4d47dc67ac6563d9395472d8d4ee"),
];
pub const TESTS: &[&str] = &["Inventory", "Nextest", "Port", "Tracing", "Replays"];
pub const TOOLS: &[&str] = &["Draft", "Workflow", "Shards", "SynTests", "Replays"];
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
/// so it needs `issues: read` and `GH_TOKEN` (#1172, #2070).
pub const ISSUE_READERS: &[&str] = &["check-lints", "merge-group-preflight"];
pub const SELECTED: &[&str] = &[
  "kernel-no-std",
  "id-allocator",
  "execution-host-link-check",
  "embedded-link-check",
  "fsm-timer-scan-coverage",
  "condition-one-coverage",
];
pub const LOCAL: &[&str] = &["check", "fast-gates", "docs-check", "no-std-reentry"];
pub const CI_ONLY: &[&str] = &[
  "pr-ci-jobs",
  "quint-parts",
  "quint",
  "windows",
  "bug-pr-mbt",
  "ignored-tests",
  "check-tests-workspace",
  "merge-group-preflight",
  "merge-group-tests",
];
/// The manual cargo-mutants workflow, pinned as one reviewed document.
pub const CARGO_MUTANTS_FILE: &str = "cargo-mutants.yml";
pub const CARGO_MUTANTS_WORKFLOW: &str = "01b8e3ee955e8597ef04486dbee63fb0fd12de9db7d7896db9cb97f8995bacb6";
pub const SINGLE: &[(&str, &str)] = &[
  ("Record the job's start", "ee580e2f295b93b31989c1758d6729355e9598d9bcd0bc67bd3a968bfdb50eec"),
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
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
  ("cargo clippy", "6c0ed70c0c8334b733e42252ab6b2ee2d367b2370b4bf944a6f327d030c6ba62"),
  ("cargo clippy (kernel crate alone,", "db0170641da3df693c0f7abc73f298ae4e561e643e9562145f20daf7e95cbef3"),
  ("cargo fmt", "0c8d73889b5f7d0f0310b92e9ca5c6ea2d724ee4db7d589a968ea432d1d728cf"),
  ("cargo check (no_std, thumbv7em)", "0680cf8f3e31a3672fc308fe1cb71b7c71c48e037d55a1470afbf767ec2f8b71"),
  (
    "cargo check (no_std, thumbv7em, blocking waits)",
    "d6615711ba6d9e76d28339381988aaecc1dee2188ceadee4ba9ec2528f2b54c0",
  ),
  ("no-test-support dependency tree (#440)", "9d83a06c044f824676a110aa299764a64cc083019b9efd7baa454af839661977"),
  ("no-test-support verify (#440)", "630bacc8ff6be4de84248544d0688292c04e1cde7c27f55f12febfd6bd9e0984"),
  ("lock discipline trial (#1286,", "fa73708189ff9b4889c708730cb78575b20b83e4dc8e18074008ee85fe56417a"),
  ("actions/setup-node", "b1114cddb40652f2e575ea03f067c255e591fcb57dc96f5a9a1c6d9ef3c8fece"),
  ("npm ci", "2158a9cc1051d8f01cd16b4db29cee6f50833c819f0ac8dbb9e9670da228e21b"),
  ("./.github/actions/quint-evaluator", "f579df101e8f0e1024f370625178e777feba41b6b2ffe88db11d32a8f71209a4"),
  ("Workflow replays", "5cc4d9796e7613d94c51bca2fab7e094344458e68d0809ad6512d3d36578823a"),
  ("tool domain and correspondence tests (#1920)", "f4a14bc06f7547ba86edaa2f2d338632a69a5e0732fbb52dd720dd8983ed2802"),
  ("quint shards domain (#2620)", "f42a0f8d44163ecd5fe8adb1404d0af341d7c2e81d65894df0b6c2d5ef296863"),
  ("quint shards differential (#2620)", "8c8c04989fc85474c924ee1174559ad5ace23d03d04d13cfda5d3686bccc9a10"),
  ("syn-check tests", "b462c5bddd56547b119f4b54f08ceed56842bf5a19a05cfb307ee86a84ebc6b1"),
  ("kernel loom tests (#1915)", "52630391e8bc64440af31e3c05fda9f6fb2d46066efc4b114f69c86cdcfbf521"),
  ("No syn-check suppression comments", "d6ede9b3f5a148dd07c822f9d3072a2c5d6940b505731b3114cf44390ea4d93c"),
  ("syn checker at the base", "cce836b17f5cc8fbabf83b29afaa73f3f13ab9ecba631c4d3bad5de025318542"),
  ("PR public API additions", "dbfe2ee7695bcd9bfe622c1cd89ef5b5370749a1985cc25c3a5c099d5c1f7664"),
  ("MBT replays are selected", "d09071b3befe18867ac6cd93828c31b3ad8154d91620f67e6ff85170302bb299"),
  ("Report candidate MBT replay selection", "7845abb5affc67d6d9153c6af90ff945ad606d6a07691e97b1746b7928f260f6"),
  ("Run time against the limit", "6080c46970c1ca22745de2619cdff5d766f02c0878134a0506ae4b7d911c3a22"),
];
pub const FAST_GATES: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Fetch the commits the gates compare with", "d57bfaca9928617c901b7807cee5a2cac7b3ad099eff47b144256d1c9cc74e35"),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("Swatinem/rust-cache", "b8ed98f067d8ff6b70b4e48d120ff3ac094a05ee744c30119e9730ec3373a75c"),
  ("cargo fmt", "f76e3d7f0ee9b30d1610b76ac4bed2939f38b8a1418e4d04433c790589b0ca79"),
  ("actions/setup-node", "b1114cddb40652f2e575ea03f067c255e591fcb57dc96f5a9a1c6d9ef3c8fece"),
  ("j5ik2o/ci/actions/aislop-bootstrap-verify", "d229917c58c700b4d67bbe88c751eb0e7a4b2b518d1c2b75f361fdf2d7d023dd"),
  ("npm ci", "2158a9cc1051d8f01cd16b4db29cee6f50833c819f0ac8dbb9e9670da228e21b"),
  ("Pekko source", "e9216b8db9416fe14b37ea6d86c8f7821da73ece060b47c82dcd26d6b0d76a83"),
  ("./.github/actions/cargo-make", "4103de1d2e29199ee298beada4c42174786d66e16faa4c3e23cddce4b717edd9"),
  ("Fast gates (python, ledger, license, hygiene)", "8ed4165f68a14f5bcf8994965e264671cd86d1f427751f42f7f4cfe79e7f14c3"),
  ("Install pinned cargo-deny (#2675)", "a5d365e290c0563106d2a1f554cd0eb6194e38c8eabe0abd8259c10a99612f81"),
  ("Dependency licenses (#2675)", "d82172236027a7c046ddb3a8d81d64fd900111574b7a83ce2d27460c6b2163ed"),
  ("check:aislop", "a21114c678ebfec350b09f3e2aa6c708ee982e7b070b3074f0279a76b44c763b"),
];
pub const DOCS_CHECK: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Verify PR test merge parents", "b48c57d21ec2726f230d81566431d034cc92469b0a439df66c0bc80c6e83ed24"),
  ("Verify merge group parents", "774e8f7741f727232ba5978a0487ef1a4207bf924c066f12a6c8ce113b4a2d55"),
  (
    "Ignored tests name no issue this PR closes (#1557)",
    "eb4c1b1bbb3d3ed2bb3fb41b0e1f25375f4104aba26c63ae570a98f8b5f57e29",
  ),
  ("astral-sh/setup-uv", "073151ce18f7fbe777ea95e00fd3da79984f9182d76b867e3f054d5a8189e591"),
  ("syn checker (docs-only)", "84dd39a31414d6d7ba53d93731bf30221635e90252c6366218b2a84f12193d35"),
  ("./.github/actions/cargo-make", "4103de1d2e29199ee298beada4c42174786d66e16faa4c3e23cddce4b717edd9"),
  ("Fast gates (docs-only)", "2865f0f9ff1d264079007b40136724c97de3c45329e0ee5aadf6a7e7fe59662f"),
];
pub const EVENTS: &[(&str, &str)] = &[
  ("sonarqube-cloud.yml", "2db9d4418ad34bf773176bc213bca7077bd495a2454c23096478ba6ce9a68b28"),
  ("ci.yml", "8914459681577387580fca7622df87d3a6804ae2ee22317c2bf5a3e6f1c15962"),
  ("lean-verify.yml", "aa7d62208438792cfdadaa572ef75b44b7e609c8c98614d8e81e6da819a1bb42"),
  ("main-pr-ci.yml", "ba861a59828d2d9c924c1667f22705c5931ee7d0a8a326a437cfe90f452b87a9"),
  ("quint-verify.yml", "06d4e668b41846b99b191a1f98cef540036000d6d48cc91545cb97fdf9619418"),
];
/// `lean-verify.yml` job `verify`: the timeout its runs were measured against (#1335), its job-level
/// keys, and its reviewed steps, among them the thread cap and the host Layer 1 probe with its
/// fallback (#1336).
pub const LEAN_PROOFS_TIMEOUT_MINUTES: u64 = 45;
pub const LEAN_PROOFS: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Cap Lean threads to the CPU quota", "1c0a61b11b79a64b8db8bfe0f2bb79e5606074a2009c252e9b660eedc298456c"),
  ("Use the runner host's Lean Layer 1", "bc82f2ad7805837a02981abcabe151310ae4525ce37a26ac34d53bc7a2d8cac5"),
  ("Cache the Aeneas release", "3c3f93c9b13d9b14e99fc1fdf3b1a4dd56b058562d23dc0d3e66e0e83031fc6b"),
  ("Download and check the Aeneas release", "721bb4e02d234e4401cb2fee66a8c894979e1a792af4a57ada81e5210313f7bd"),
  ("Install the Charon toolchain", "20461f78dfc18b8a6df6a27030bbf28659d8f7e52b67f989204169bd9dc02a55"),
  ("Charon and Aeneas (from tools/lean/targets)", "90653c048ff7b491d272da948ebd9c4a33d9ba9b3b6d69af9c7ff677b1ace17b"),
  (
    "Compare the committed Lean with the regenerated Lean",
    "3bde205806869a9025a07c6a64632ead10434cb973d474ec86e08d9137f30755",
  ),
  ("Report a stale committed Lean", "1fbbaa3e93627271c2860213db5ee78c43101196ac3ffb76c5c3546cd496982b"),
  ("Install Lean", "57782d39a51b5cb9e2f1b570366ed035f55cf1f48e2158702cc16ffe4fd64c4a"),
  ("Cache Lean Layer 1 (dependencies)", "066dbc82e2e8f28e706f911575dfa0070cc3db1d9173ab07a95d7dda977e9b50"),
  ("Fetch the Mathlib cache", "752381cd6ee5b70abd269b25390a6276f004af2eb523c97b0e20c9fb51590243"),
  ("Cache Lean Layer 2 (project modules)", "dc8177273d7ad2aa8061253245f9ea688daf7991832c5de40fe95bb25bbff1a0"),
  (
    "lake build and axioms (proofs against the regenerated Lean)",
    "801f930ff9a57c295b1671d09eabaed340c1551745f12cfcb4bb06c50d3a37de",
  ),
  (
    "Hand-written model of round_up against the Rust code",
    "7408e97afe920b9303f8381cf92eb289e3abb74c71987cf6101a8a59dafadf02",
  ),
  ("actions/upload-artifact", "3b878cc3731c835275474d84b6a96cc95e492232cb6db5437193b0b8b192df02"),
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
/// push to main a group of its own by naming `github.sha`. CodeQL, CodSpeed, Security and Lean Verify run on
/// main on schedules only and have no row, so a push trigger added back to one of them is rejected.
pub const MAIN_PUSH_GROUPS: &[(&str, &str)] = &[
  ("main-smoke.yml", "${{ format('main-smoke-{0}', github.sha) }}"),
  (
    "docs-ci.yml",
    "${{ github.event_name == 'merge_group' && format('docs-ci-merge-group-{0}', github.event.merge_group.head_sha) \
     || github.event_name == 'pull_request' && github.run_attempt == '1' && format('docs-ci-pr-{0}', \
     github.event.pull_request.number) || github.event_name == 'push' && github.ref == 'refs/heads/main' && \
     github.run_attempt == '1' && format('docs-ci-push-main-{0}', github.sha) || format('docs-ci-run-{0}-{1}', \
     github.run_id, github.run_attempt) }}",
  ),
  (
    "lib-bump-version.yml",
    "${{ github.event_name == 'push' && format('lib-bump-version-push-{0}', github.sha) || \
     format('lib-bump-version-dispatch-{0}', github.run_id) }}",
  ),
  (
    "line-count.yml",
    "${{ github.event_name == 'push' && format('line-count-push-{0}', github.sha) || format('line-count-{0}', \
     github.ref) }}",
  ),
  (
    "pr-readiness.yml",
    "${{ github.event_name == 'push' && format('pr-readiness-push-{0}', github.sha) || \
     format('pr-readiness-run-{0}', github.run_id) }}",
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
];
/// The `cancel-in-progress` values that are false on a push, so no run started by a push to main is cancelled.
pub const MAIN_PUSH_CANCEL: &[&str] = &["false", "${{ github.event.action == 'synchronize' }}"];
/// The cron of Lean Verify's full proof of main: once an hour, never on a push (#1217).
pub const LEAN_SCHEDULE: &str = "17 * * * *";
/// Only the first attempt of a PR shares a workflow group across runs (#1558).
pub const LEAN_RUN_GROUP: &str = "${{ github.event_name == 'pull_request' && github.run_attempt == '1'
  && format('lean-verify-pr-{0}', github.event.pull_request.number)
  || github.event_name == 'push' && format('lean-verify-push-{0}', github.sha)
  || format('lean-verify-run-{0}', github.run_id) }}";
/// Full proofs share a queue distinct from the old single-slot workflow group.
pub const LEAN_PROOF_GROUP: &str =
  "${{ (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') && 'lean-proofs-full'
  || format('lean-proofs-run-{0}', github.run_id) }}";
/// The cron of ci.yml's heavy checks on main: once an hour, never on a push (#1217). The 03:17 UTC hour belongs to
/// PLATFORM_SCHEDULE, so each hour starts one run.
pub const HEAVY_SCHEDULE: &str = "17 0-2,4-23 * * *";
/// The daily cron of ci.yml whose run also runs the jobs on GitHub's Windows and macOS runners and the armv5te test
/// under qemu-user; the hourly runs skip them (#1217).
pub const PLATFORM_SCHEDULE: &str = "17 3 * * *";
/// The runner of both main-smoke.yml jobs: the self-hosted fraktor-pr pool, never GitHub's runners (#1217).
pub const SMOKE_RUNNER: &[&str] = &["self-hosted", "linux", "fraktor", "fraktor-pr"];
/// The only jobs of main-smoke.yml, the light test of each push to main. `fast-gates` repeats ci.yml's fast-gates
/// steps; `build` runs the steps below.
pub const SMOKE_JOBS: &[&str] = &["build", "fast-gates"];
pub const SMOKE_BUILD: &[(&str, &str)] = &[
  ("actions/checkout", "53bd7d801347a571c367a57d256ae6544e523ecd9b3bf9f54ebbc0fd2aac6173"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Swatinem/rust-cache", "f92602bbbffd512604a5df678fa3723b05684e8db82f16eed7756d392016f9d5"),
  ("cargo test --no-run", "94cfcbbd63fcceb19cd980a567a9c33acce385fd8d377e6191e1d93c5aec8ec5"),
];

/// Draft Ready uses the same job identities as the workflow checker.
pub struct ReadyJob {
  pub file: &'static str,
  pub workflow: &'static str,
  pub job: &'static str,
  pub check: &'static str,
  /// Digest of the complete trigger mapping, including non-PR events and path filters.
  pub triggers: &'static str,
}

pub const READY_JOBS: &[ReadyJob] = &[
  ReadyJob {
    file: "pr-readiness-tests.yml",
    triggers: "806dbbe4d553185699100fc5751c58352dcabdff6388aca39b4b6ac1f0a35b37",
    workflow: "PR readiness tests",
    job: "readiness-tests",
    check: "readiness-tests",
  },
  ReadyJob {
    file: "requirements-trace.yml",
    triggers: "9a8b673554b200406b92d0aa60778d349503a5dfda20061195c90694106c96bd",
    workflow: "Requirements trace",
    job: "trace",
    check: "Requirements trace (changed)",
  },
  ReadyJob {
    file: "ledger-domain-differential.yml",
    triggers: "6669686c8e42be1b6c1b3eae05c3785a7896cac2c3907854145d3eecf71a55c9",
    workflow: "Ledger Domain Differential",
    job: "compare",
    check: "Ledger domain against the ledger tools",
  },
];

pub const READY_IF: &str = "github.event_name != 'pull_request' || github.event.pull_request.draft == false";

// The final four pr-ci-jobs steps run the domain tests, install Quint and run the CLI suite.
pub const DRAFT_READINESS: &str = "8d59fff0e2a1a3aae9d402d3fa77c03a58d8d6507e874447f591126932d718bd";
pub const SELECTOR_TIMEOUT_MINUTES: u64 = 10;

// Pin scanner guards, both ends of workflow_run routing and the Docs selector.
// Each digest covers triggers, run-name and each job's condition, needs and outputs.
// Docs CI also pins the gate's hygiene requirement for partial reruns.
pub const DRAFT_ROUTES: &[(&str, &str)] = &[
  ("codeql.yml", "1fd50aa62e290c510e8a9ae94df590e7645f6a0799cb4ed24c492f32ff4d3041"),
  ("codspeed.yml", "dd6a06af62271c3cda9ff8eb0fe84c20190b02fabafe6c4b5bbea778124aec99"),
  ("security.yml", "af4e1a23604531c100033bfd5e48387facafbfb0d94e1ca7f0d7f50684a77352"),
  ("labeler.yml", "976a6d7207abbe45644f35b04602c1893083cca405499243ad6820667fd267a6"),
  ("quint-verify.yml", "dd32ddc52d96d7d81f84c2c258ab88f9b597efbf177f01342f964f6267784382"),
  ("quint-result-record.yml", "d536073a91cb4d2e700649ddd04c461305883b8ae593f8b2c2e49ad14dadad81"),
  ("docs-ci.yml", "9427c7d49081e9b758e98ab8969ec66c0f040e61f364f4861641a2035e6909fa"),
];

pub fn pinned_files() -> impl Iterator<Item = &'static str> {
  EVENTS
    .iter()
    .map(|(file, _)| *file)
    .chain([
      "ignored-tests.yml",
      "heavy-dispatch.yml",
      "quint-net.yml",
      "ci-success.yml",
      "pr-readiness.yml",
      "pr-review-signal.yml",
      CARGO_MUTANTS_FILE,
    ])
    .chain(READY_JOBS.iter().map(|job| job.file))
    .chain(DRAFT_ROUTES.iter().map(|(file, _)| *file))
}
/// ci.yml's quint-parts and quint run on every Ready pull request, where scripts/ci_quint_parts.py
/// picks only the mbt part and Fraktor CI Gate requires quint-specs=false, and in the hourly run on
/// main, which runs every part (owner decision of 2026-12-19).
pub const QUINT_PARTS_IF: &str = "${{ !cancelled() && github.event_name != 'merge_group' && (github.event_name != \
                                  'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'quint') && \
                                  needs.pr-ci-jobs.outputs.docs-only != 'true' && !(github.event_name == \
                                  'pull_request' && github.event.pull_request.draft) }}";
pub const QUINT_IF: &str = "${{ !cancelled() && github.event_name != 'merge_group' && needs.quint-parts.result == \
                            'success' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || \
                            inputs.jobs == 'quint') }}";
/// Quint Verify's only crons: the weekly Full run and the hourly shards. It runs on main only, never on a
/// pull_request, merge group or push (owner decision of 2026-12-19).
pub const QUINT_VERIFY_SCHEDULE: [&str; 2] = ["0 18 * * 6", "23 * * * *"];
/// Every step of ci.yml's quint job, so that no step, the MBT one included, can continue on error or
/// gain an `if` that skips it on a pull request while the part still reports quint-ran. The second
/// MBT shard of a pull request runs `quint-pr-specs`, which checks the `crates/*/specs/*.qnt` files
/// the pull request adds or modifies and nothing else (Refs #1352). Declared fixtures use the MBT shards
/// on pull requests and the fixture shards on scheduled and manual runs.
pub const QUINT_STEPS: &[(&str, &str)] = &[
  ("actions/checkout", "f91402906065745c8e0b38812b3b265ee88d9f7c8925be74d0c26b84202f1389"),
  ("./.github/actions/workspace-rust", "832c58aed4d8b8f10af48a8e8a29cd7a893d02ce7222a46a34ea073579751e79"),
  ("Swatinem/rust-cache", "a62e1f1e5eabea477b3a83e4e2cc98e984d75f185d1702125d43d47e16eb03d5"),
  ("Swatinem/rust-cache", "cd1e83def4554f0cc270838d57602f58c36e3f9a23128908bc46f22bc07d4d4f"),
  ("actions/setup-node", "b1114cddb40652f2e575ea03f067c255e591fcb57dc96f5a9a1c6d9ef3c8fece"),
  ("npm ci", "2158a9cc1051d8f01cd16b4db29cee6f50833c819f0ac8dbb9e9670da228e21b"),
  ("./.github/actions/quint-evaluator", "f579df101e8f0e1024f370625178e777feba41b6b2ffe88db11d32a8f71209a4"),
  ("quint typecheck, test, and a short run", "f53b09783e919be8b4815766f27c447f13b9a7986c4bf4e2cc7a528b97aaf3dc"),
  ("quint mutants of condition_one_clones.qnt", "c85d1f78f0c299678474850e135cd301d89934ed4e283d155e31c5f48c21165c"),
  ("quint mutants of actor_termination.qnt", "8d32345a0ad87dc6e4d9999912028fbfb7603fcf559b161cfcbd8b23ccec6b67"),
  ("Install the quint shim for the MBT part", "70c331d21da6e6d818ae2aec7deff089b2cc995837531d50de4627ff32dffc66"),
  ("Typed delivery MBT", "a0b164ccfe8c6d993d478308de5c1e8dddab339b19210459b18833984a144c38"),
  ("quint-connect MBT", "41a426c9cf0b75bb2ecd417af216fbb38db8fb330a8dc0caf4f523ea500cda3a"),
  ("MBT replays are selected", "e629b183626b924ad373b4056019bb3ea89d94007d7a1c880cf4c38779f96662"),
  ("Report candidate MBT replay selection", "02923e30b5a7ee1fc658143540940c23e2adb91aea48f50764dc3752c6f919f7"),
  ("quint run fixtures match the specs", "4d812952f9314decf0ac7ef0de7663f580dbf6b13cfb7d088eb33e6a3bd4aac0"),
  (
    "quint typecheck, test, and a short run of the changed specs",
    "2e51fc2f5cb1ccc6c067bcbb846d3a78c908f04a381ef79b3842378d7fd06ff4",
  ),
  ("quint declared fixtures match the specs", "d53969d53d8441c0e2f978d1a1f42400cc989ba63493735a8c0cdffcf42a2e03"),
  ("Report that the part ran", "5228c22577e89947cb003c5665a3f131b00b8869bffcaa11056f40a22208c2e8"),
];
/// Every step of quint-verify.yml's hourly shards, the only Apalache run on most days.
pub const QUINT_VERIFY_HOURLY_STEPS: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Assemble the Quint verify manifest", "f06ed005e90f3800733f73dfa19b0a74f81fb9202cd719acc5d3a811046a0e42"),
  ("j5ik2o/ci/actions/quint-verify", "4c105a53098f929d9df8508a560dbf0212698f1bf19fa80e1add9cfab018c3a2"),
];
/// The steps of heavy-dispatch.yml's `decide` job, which builds xtask with a read-only token (#1349).
pub const HEAVY_DECIDE: &[(&str, &str)] = &[
  ("actions/checkout", "53bd7d801347a571c367a57d256ae6544e523ecd9b3bf9f54ebbc0fd2aac6173"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Decide whether the hourly heavy run is due", "f834cf050e8ce2d05f6812d5432c438ce20616febd78c4537854062168474423"),
];
/// Launch the three checks before retryable notifications. CI acceptance drives settle.
pub const HEAVY_DISPATCH: &[(&str, &str)] = &[
  ("Start Lean Verify", "36744cb1e2168395d58e34b41789a96535358d9629c5b3908402f4aa5de9396f"),
  ("Start Quint Verify", "a9c52e8114e5b9d01d41734b6a8afda1c1a1d12a5c00dea44635b78ad2e6d7f5"),
  ("Start hourly CI", "9ef8a6f60fedaa38d66f2c8fc6bc375c2dd7fd8fb1082809afdb9ba2e6057d5f"),
];
/// Each handoff has its own retry boundary and the original dispatch output.
pub const HEAVY_NOTIFY: [&str; 2] = [
  "f74b8b71443b53365b88e7f24b8f99c3c732ebe8583eab412de8f75d1b8f4907",
  "cdb51c1386d9e6d02e4be40dc224660e90a9fe772f6ad12e414eb70cb6450cc3",
];
/// All three publishers share a single queue.
pub const QUINT_NET: &str = "7bcc0619de198eaf152b7a197d9c528d6c0df93f0bb28f3ed956cd431300dfa6";
/// The steps of heavy-dispatch.yml's `settle` job, which holds the group until the dispatched run is listed (#1349).
pub const HEAVY_SETTLE: &[(&str, &str)] = &[
  ("actions/checkout", "53bd7d801347a571c367a57d256ae6544e523ecd9b3bf9f54ebbc0fd2aac6173"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Wait until the hourly heavy run is listed", "ddfcf18cbdf02e3d7df102a2e69fbb339afdbb65f542d88f2892ddbe47706708"),
];
/// The `if` of quint-verify.yml's hourly shards. heavy-dispatch.yml dispatches Quint Verify without a
/// `spec`, and this clause sends that run to the seven shards over every registered spec (#1349).
pub const QUINT_VERIFY_HOURLY_IF: &str = "github.event_name == 'schedule' && github.event.schedule == '23 * * * *' \
                                          || github.event_name == 'workflow_dispatch' && inputs.spec == ''";
/// The run name of ci.yml. `xtask heavy-due` recognises the hourly run by the `CI hourly ` prefix, and
/// an unrecognised run counts as no run, which makes the next run due (#1349).
pub const CI_RUN_NAME: &str = "${{ github.event_name == 'workflow_dispatch' && inputs.hourly && format('CI hourly \
                               {0}', github.sha) || github.event_name == 'workflow_dispatch' && format('CI branch \
                               run {0} {1} jobs={2}', github.ref_name, github.sha, inputs.jobs) || '' }}";
/// The sha256 of scripts/syn_check.sh. Every change to the script that CI and scripts/check_pr.sh
/// run for the structural scan is reviewed and updates this digest (#1873).
pub const SYN_CHECK_SCRIPT: &str = "236331c09e4b8807bd8db703c352af47bdaf755657237118693d57cc823d8c48";
/// The integration test targets of the `xtask` package that a required step other than `Workflow replays` runs:
/// the target, the file holding the command, and the command (#1805). `ledger_scala_cases_corpus` reads the Pekko
/// checkout that only the ledger fast gate prepares, so it runs there with `--ignored`.
pub const XTASK_TESTS_ELSEWHERE: &[(&str, &str, &str)] = &[(
  "ledger_scala_cases_corpus",
  "scripts/check_fast_gates.sh",
  "cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test ledger_scala_cases_corpus -- --ignored",
)];
