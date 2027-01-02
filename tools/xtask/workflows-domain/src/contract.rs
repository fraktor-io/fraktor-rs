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
  ("ci.yml", "pr-ci-jobs", Job::Light),
  ("ci.yml", "schedule-gate", Job::Entry),
  ("ci.yml", "fast-gates", Job::FastGates),
  ("ci.yml", "fast-gates-aislop", Job::FastGates),
  ("ci.yml", "matrix-plan", Job::Gate),
  ("ci.yml", "check-tests-workspace", Job::Heavy),
  ("ci.yml", "check-tests", Job::Gate),
  ("ci.yml", "check-loom", Job::Heavy),
  ("ci.yml", "merge-group-preflight", Job::Heavy),
  ("ci.yml", "merge-group-tests", Job::Heavy),
  ("ci.yml", "merge-group-tests-gate", Job::Gate),
  ("ci.yml", "check-lints", Job::Heavy),
  ("ci.yml", "check-lints-build", Job::Heavy),
  ("ci.yml", "check-tools", Job::Heavy),
  ("ci.yml", "check-tools-gate", Job::Gate),
  ("ci.yml", "check", Job::Gate),
  ("ci.yml", "itf-mbt", Job::Heavy),
  ("ci.yml", "itf-mbt-gate", Job::Gate),
  ("ci.yml", "quint", Job::Quint),
  ("ci.yml", "no-std-reentry", Job::Heavy),
  ("ci.yml", "kernel-no-std", Job::Heavy),
  ("lean-verify.yml", "changes", Job::LightQueue),
  ("lean-verify.yml", "verify", Job::LeanProofs),
  ("lean-verify.yml", "gate", Job::LightQueue),
  ("quint-verify.yml", "changes", Job::Entry),
  ("quint-verify.yml", "schedule-gate", Job::Entry),
  ("quint-verify.yml", "quint-verify-pr", Job::Heavy),
  ("quint-verify.yml", "quint-verify-full-changed", Job::Heavy),
  ("quint-verify.yml", "gate", Job::Gate),
  ("quint-verify.yml", "quint-time-margin", Job::Gate),
  ("quint-verify.yml", "quint-verify-full", Job::QuintFull),
  ("quint-verify.yml", "quint-verify-hourly", Job::QuintFull),
  ("main-pr-ci.yml", "gate", Job::Light),
  ("docs-ci.yml", "detect-doc-changes", Job::LightQueue),
  ("docs-ci.yml", "docs-hygiene", Job::LightQueue),
  ("docs-ci.yml", "gate", Job::LightQueue),
  ("pr-readiness-tests.yml", "readiness-tests", Job::LightQueue),
];
/// The runner of the control-plane jobs: the pool for light work alone, 1.5 CPU and 4 GiB of memory
/// (#3094).
pub const LIGHT_RUNNER: &[&str] = &["self-hosted", "linux", "X64", "fraktor-light"];
/// The jobs that always take `LIGHT_RUNNER`. No pull request starts their workflows and none checks
/// out a pull request's head, so they have no fork or Draft to route and no row in `ROUTED`.
pub const CONTROL_PLANE: &[(&str, &str)] = &[
  ("ci-success.yml", "trusted-build"),
  ("ci-success.yml", "publish"),
  ("pr-readiness.yml", "trusted-build"),
  ("pr-readiness.yml", "reconcile"),
  ("pr-readiness.yml", "merge-group"),
  ("merge-group-sweep.yml", "sweep"),
  ("draft-ready.yml", "promote"),
  ("merge-line.yml", "line"),
  ("mq-concurrency.yml", "tune"),
  ("itf-cache-publish.yml", "publish-s3"),
  ("itf-cache-publish.yml", "round-trip-s3"),
];
/// The only triggers of a workflow with a `CONTROL_PLANE` job. All but `merge_group` run the
/// workflow file of the default branch; `pull_request` and `pull_request_target` stay out.
pub const CONTROL_PLANE_TRIGGERS: &[&str] =
  &["check_suite", "merge_group", "push", "schedule", "workflow_dispatch", "workflow_run"];
pub const SELECT: &str = r#"${{ !cancelled() && github.event_name != 'merge_group' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'check') && needs.pr-ci-jobs.outputs.docs-only != 'true' && (github.event_name != 'schedule' || (needs.schedule-gate.result == 'success' && needs.schedule-gate.outputs.defer != 'true')) && !(github.event_name == 'pull_request' && github.event.pull_request.draft) }}"#;
pub const SELECT_TOOLS: &str = r#"${{ !cancelled() && github.event_name != 'merge_group' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'check') && needs.pr-ci-jobs.outputs.docs-only != 'true' && needs.pr-ci-jobs.outputs.run-check-tools != 'false' && (github.event_name != 'schedule' || (needs.schedule-gate.result == 'success' && needs.schedule-gate.outputs.defer != 'true')) && !(github.event_name == 'pull_request' && github.event.pull_request.draft) }}"#;
// Each digest covers the complete step mapping with sorted keys, excluding the independently
// checked action revision.
pub const CHECK: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("./.github/actions/cargo-make", "4103de1d2e29199ee298beada4c42174786d66e16faa4c3e23cddce4b717edd9"),
  ("Validate workflow and dependencies", "65e32104b9ea149f88e55025221fe0969ac4fdc3b582712521d552dd4dad0506"),
  ("Verify check evidence", "681ed9996e910c59a0a4b127b1f9e95562caf791a0fd996f7cc1cdc02f2b8e7d"),
  ("Publish verified completion", "e86b6776dbfee0182983164a90944c15efea4d47dc67ac6563d9395472d8d4ee"),
];
pub const TESTS: &[&str] = &["Inventory", "Nextest", "Replays"];
/// The steps of `check-tools` that one shard runs, whichever `matrix-plan` gives it to.
pub const TOOLS_STEPS: [&str; 6] = ["Draft", "Readiness", "Crates", "Domains", "Shards", "SynTests"];
/// The step in which each shard of `check-tools` runs its own part of the root package of
/// `tools/xtask`.
pub const TOOLS_SPLIT: &str = "Workflow";
/// The step in which each shard of `check-tools` checks the replays that the plan gives it.
pub const TOOLS_REPLAYS: &str = "Replays";
/// The condition of each of `TOOLS_STEPS`: it runs on the shard that the plan names.
pub const TOOLS_STEP_IF: [&str; 6] = [
  "${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).Draft }}",
  "${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).Readiness }}",
  "${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).Crates }}",
  "${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).Domains }}",
  "${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).Shards }}",
  "${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).SynTests }}",
];
/// The condition of the feature tests of `check-tests-workspace`.
pub const FIRST_SHARD_IF: &str = "${{ matrix.shard == 1 }}";
/// The lint steps that compile most, in `check-lints-build`.
pub const LINTS_BUILD: &[&str] = &["Docs", "Clippy", "KernelClippy", "Support"];
/// The rest of them, in `check-lints`. Both lists together are the lints lane of `check-verify`.
pub const LINTS: &[&str] = &[
  "Fmt",
  "Thumb",
  "Blocking",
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
pub const SELECTED: &[&str] = &["kernel-no-std", "id-allocator", "execution-host-link-check"];
pub const LOCAL_SELECTED: &[&str] =
  &["kernel-no-std", "id-allocator", "execution-host-link-check", "embedded-link-check", "condition-one-coverage"];
pub const LOCAL: &[&str] = &["check", "fast-gates", "fast-gates-aislop", "docs-check", "no-std-reentry"];
pub const CI_ONLY: &[&str] = &[
  "pr-ci-jobs",
  "schedule-gate",
  "itf-cache-verify",
  "itf-mbt",
  "itf-mbt-gate",
  "matrix-plan",
  "quint-pr-checks",
  "quint-parts",
  "quint",
  "windows",
  "bug-pr-mbt",
  "ignored-tests",
  "check-tests-workspace",
  "merge-group-preflight",
  "merge-group-tests",
  "merge-group-tests-gate",
  "wasm-browser-runtime",
];
/// The manual cargo-mutants workflow, pinned as one reviewed document.
pub const CARGO_MUTANTS_FILE: &str = "cargo-mutants.yml";
pub const CARGO_MUTANTS_WORKFLOW: &str = "890a764f49cb4669047ac600273032d3bcdc40b036e44c14b6b93c9de2b249ae";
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
  ("cargo test (tracing logger)", "8c029b1126ac5ea0964b881b2efea89b0ff949b10cbccb3d0f3db97801e8fa88"),
  ("cargo clippy", "6c19e98785855a38ca4c81f5874ea61c1beaa489e0a2f65e433052315ef30267"),
  ("cargo clippy (kernel crate alone,", "db0170641da3df693c0f7abc73f298ae4e561e643e9562145f20daf7e95cbef3"),
  ("cargo fmt", "0c8d73889b5f7d0f0310b92e9ca5c6ea2d724ee4db7d589a968ea432d1d728cf"),
  ("cargo check (no_std, thumbv7em)", "e6631f0732dfd14d1776cb70c03bb484209e999513a1b09c9dd4d1820ab4bf89"),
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
  ("lean-verify.yml", "6ef61a76c2e7231eb7a198461034185c2c2560a27328b41cf5837b4a189ea50b"),
  ("main-pr-ci.yml", "b40b5bf9e0890bb545abfa1b47b45c5c8e5b4e44eaa79bbcfc09cc02a38e5c1d"),
  ("quint-verify.yml", "bf6dc2fb0512897e772c8504b5d29a9c60033bac2cafcf9fd98731b837506145"),
];
/// `lean-verify.yml` job `verify`: the timeout its runs were measured against (#1335), its
/// job-level keys, and its reviewed steps, among them the thread cap and the host Layer 1 probe
/// with its fallback (#1336).
pub const LEAN_PROOFS_TIMEOUT_MINUTES: u64 = 45;
pub const LEAN_PROOFS: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("./.github/actions/workspace-rust", "00f2a1ea3787c3f05d527e49a3ebd5f325b8d68cdaa67960927873fff7619885"),
  ("Cap Lean threads to the CPU quota", "1c0a61b11b79a64b8db8bfe0f2bb79e5606074a2009c252e9b660eedc298456c"),
  ("Use the runner host's Lean Layer 1", "bc82f2ad7805837a02981abcabe151310ae4525ce37a26ac34d53bc7a2d8cac5"),
  ("Cache the Aeneas release", "3c3f93c9b13d9b14e99fc1fdf3b1a4dd56b058562d23dc0d3e66e0e83031fc6b"),
  ("Download and check the Aeneas release", "dffecb54cc1b98bf6f4390e36fe48f89b210eb5455d849e38f9d250b598e9cb8"),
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

/// The only `cargo test` step of ignored-tests.yml, run once for each of `IGNORED_TEST_SHARDS`.
pub const IGNORED_TESTS: (&str, &str) = (
  "ignored tests",
  r#"PATH="$PWD/node_modules/.bin:$PATH" cargo test --locked ${{ matrix.selection }} --no-fail-fast -- --ignored"#,
);
/// The shards of ignored-tests.yml and what each selects (#3177). `rest` excludes exactly the
/// packages the other shards name, so every workspace crate runs in one shard and a new crate needs
/// no row. Cargo only warns about an `--exclude` that matches nothing, while the same selector after
/// `-p` fails.
pub const IGNORED_TEST_SHARDS: &[(&str, &str)] = &[
  (
    "kernel-source-tests",
    "--manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features \
     test-support,blocking-api",
  ),
  ("persistence", "-p fraktor-persistence-adaptor-std -p fraktor-persistence-kernel"),
  ("persistence-typed", "-p 'fraktor-persistence-typed*'"),
  ("stream", "-p fraktor-stream -p fraktor-stream-kernel"),
  (
    "actor",
    "-p fraktor-actor -p fraktor-actor-adaptor-embassy -p fraktor-actor-adaptor-std -p fraktor-actor-adaptor-tokio -p \
     fraktor-actor-kernel --features fraktor-actor/tokio",
  ),
  ("actor-testkit", "-p fraktor-testkit -p fraktor-testkit-typed"),
  ("remote", "-p fraktor-remote -p fraktor-remote-kernel"),
  (
    "rest",
    "--workspace --exclude fraktor-persistence-adaptor-std --exclude fraktor-persistence-kernel --exclude \
     'fraktor-persistence-typed*' --exclude fraktor-stream --exclude fraktor-stream-kernel --exclude fraktor-actor \
     --exclude fraktor-actor-adaptor-embassy --exclude fraktor-actor-adaptor-std --exclude \
     fraktor-actor-adaptor-tokio --exclude fraktor-actor-kernel --exclude fraktor-testkit --exclude \
     fraktor-testkit-typed --exclude fraktor-remote --exclude fraktor-remote-kernel",
  ),
];
/// The reviewed concurrency group of every workflow a push to main starts, with whitespace
/// collapsed (#1217). GitHub keeps at most one pending run per group and ends the replaced one as
/// `cancelled`, so each group gives a push to main a group of its own by naming `github.sha`.
/// CodeQL, CodSpeed, Security, Lean Verify and SonarQube Cloud run on main on schedules only and
/// have no row, so a push trigger added back to one of them is rejected.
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
    "docs-deploy.yml",
    "${{ github.event_name == 'push' && format('docs-deploy-push-{0}', github.sha) || \
     format('docs-deploy-run-{0}', github.run_id) }}",
  ),
  (
    "itf-cache-publish.yml",
    "${{ github.event_name == 'push' && format('itf-cache-publish-push-{0}', github.sha) || \
     format('itf-cache-publish-run-{0}', github.run_id) }}",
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
    "${{ github.event_name == 'push' && format('pr-readiness-push-{0}', github.sha) || github.event_name == \
     'merge_group' && format('pr-readiness-run-{0}', github.run_id) || 'pr-readiness' }}",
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
];
/// The `cancel-in-progress` values that are false on a push, so no run started by a push to main is
/// cancelled.
pub const MAIN_PUSH_CANCEL: &[&str] = &["false", "${{ github.event.action == 'synchronize' }}"];
/// The cron of Lean Verify's full proof of main: every 3 hours (staggered), never on a push (#1217,
/// #2173).
pub const LEAN_SCHEDULE: &str = "57 */3 * * *";
/// Only the first attempt of a PR shares a workflow group across runs (#1558).
pub const LEAN_RUN_GROUP: &str = "${{ github.event_name == 'pull_request' && github.run_attempt == '1'
  && format('lean-verify-pr-{0}', github.event.pull_request.number)
  || github.event_name == 'push' && format('lean-verify-push-{0}', github.sha)
  || format('lean-verify-run-{0}', github.run_id) }}";
/// Full proofs share a queue distinct from the old single-slot workflow group.
pub const LEAN_PROOF_GROUP: &str =
  "${{ (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') && 'lean-proofs-full'
  || format('lean-proofs-run-{0}', github.run_id) }}";
/// The cron of ci.yml's heavy checks on main: every 3 hours, never on a push (#1217, #2173). The
/// 03:17 UTC hour belongs to PLATFORM_SCHEDULE, so together they run every 3 hours at :17.
pub const HEAVY_SCHEDULE: &str = "17 0,6,9,12,15,18,21 * * *";
/// The daily cron of ci.yml whose run also runs the jobs on GitHub's Windows and macOS runners and
/// the armv5te test under qemu-user; the hourly runs skip them (#1217). `schedule-gate` may defer
/// its other jobs, as in every run of `HEAVY_SCHEDULE`.
pub const PLATFORM_SCHEDULE: &str = "17 3 * * *";
/// The runner of every main-smoke.yml job: the self-hosted fraktor-pr pool, never GitHub's runners
/// (#1217).
pub const SMOKE_RUNNER: &[&str] = &["self-hosted", "linux", "fraktor", "fraktor-pr"];
/// The only jobs of main-smoke.yml, the light test of each push to main. `fast-gates` and
/// `fast-gates-aislop` repeat the steps of ci.yml's jobs; `build` is validated structurally.
pub const SMOKE_JOBS: &[&str] = &["build", "fast-gates", "fast-gates-aislop"];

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
    triggers: "9b398f4e920f138d1f4ef398511689211d91591b079f27423f852728e0e99d0d",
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

/// Every job of the workflows that take no runner for a Draft pull request, with its whole `if`.
/// `check-workflows` compares both, so a new job or a lost guard cannot bring a runner back to a
/// Draft. A job without a guard of its own needs the first job of its workflow to succeed. No guard
/// has an exception for a re-run, whose event still says `draft: true`.
pub const DRAFT_IDLE: &[(&str, &[(&str, &str)])] = &[
  (
    "main-pr-ci.yml",
    &[
      ("ci", "${{ github.event_name != 'pull_request' || github.event.pull_request.draft == false }}"),
      (
        "gate",
        "${{ !cancelled() && (github.event_name != 'pull_request' || github.event.pull_request.draft == false) }}",
      ),
    ],
  ),
  (
    "lean-verify.yml",
    &[
      ("changes", READY_IF),
      (
        "verify",
        "needs.changes.outputs.should_run == 'true' && needs.changes.outputs.defer_schedule != 'true' && \
         !(github.event_name == 'pull_request' && github.event.pull_request.draft)",
      ),
      ("veil-verify", "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'"),
      (
        "gate",
        "${{ always() && (github.event_name == 'merge_group' || github.event_name == 'pull_request' && \
         github.event.pull_request.draft == false) }}",
      ),
      (CI_SUCCESS_TAG_JOB, CI_SUCCESS_TAG_IF),
    ],
  ),
  (
    "docs-ci.yml",
    &[
      ("detect-doc-changes", READY_IF),
      (
        "docs-hygiene",
        "${{ !cancelled() && needs.detect-doc-changes.result == 'success' && \
         needs.detect-doc-changes.outputs.run_docs_hygiene == 'true' }}",
      ),
      (
        "website-check",
        "${{ !cancelled() && needs.detect-doc-changes.result == 'success' && \
         needs.detect-doc-changes.outputs.run-website == 'true' }}",
      ),
      (
        "doc-semantic-verify",
        "${{ !cancelled() && needs.detect-doc-changes.result == 'success' && \
         needs.detect-doc-changes.outputs.run-semantic-verify == 'true' }}",
      ),
      (
        "gate",
        "${{ always() && !cancelled() && (github.event_name != 'pull_request' || github.event.pull_request.draft == \
         false) }}",
      ),
    ],
  ),
];

// The final four pr-ci-jobs steps run the domain tests, install Quint and run the CLI suite.
pub const DRAFT_READINESS: &str = "8d59fff0e2a1a3aae9d402d3fa77c03a58d8d6507e874447f591126932d718bd";
pub const SELECTOR_TIMEOUT_MINUTES: u64 = 10;

// Pin scanner guards, both ends of workflow_run routing and the Docs selector.
// Each digest covers triggers, run-name and each job's condition, needs and outputs.
// Docs CI also pins the gate's hygiene requirement.
pub const DRAFT_ROUTES: &[(&str, &str)] = &[
  ("codeql.yml", "1fd50aa62e290c510e8a9ae94df590e7645f6a0799cb4ed24c492f32ff4d3041"),
  ("codspeed.yml", "02a822f41bf5aa7a83aba850802d376d15f4ad4f93105249b089f837cbada648"),
  ("security.yml", "af4e1a23604531c100033bfd5e48387facafbfb0d94e1ca7f0d7f50684a77352"),
  ("labeler.yml", "976a6d7207abbe45644f35b04602c1893083cca405499243ad6820667fd267a6"),
  ("quint-verify.yml", "447e21141fc80a63e9ffeafddbe3b7b8a957f9a96628897eddb92a4069962833"),
  ("quint-result-record.yml", "d536073a91cb4d2e700649ddd04c461305883b8ae593f8b2c2e49ad14dadad81"),
  ("docs-ci.yml", "76c0ed0a496f3fcd27f4703eb843fdbd2765b36018ef96bb71decf1d96f09fb9"),
];

pub fn pinned_files() -> impl Iterator<Item = &'static str> {
  EVENTS
    .iter()
    .map(|(file, _)| *file)
    .chain([
      "ignored-tests.yml",
      "linux-coverage.yml",
      "heavy-dispatch.yml",
      "quint-net.yml",
      "ci-success.yml",
      "pr-readiness.yml",
      "pr-review-signal.yml",
      CARGO_MUTANTS_FILE,
    ])
    .chain(READY_JOBS.iter().map(|job| job.file))
    .chain(DRAFT_ROUTES.iter().map(|(file, _)| *file))
    .chain(ROUTED.iter().map(|(file, ..)| *file))
    .chain(CONTROL_PLANE.iter().map(|(file, _)| *file))
}
/// ci.yml's itf-mbt runs cached ITF MBT replay, and itf-cache-verify checks the replayed cache, on
/// every Ready non-docs pull request (#2879).
pub const ITF_MBT_IF: &str = "${{ !cancelled() && github.event_name == 'pull_request' && \
                              needs.pr-ci-jobs.outputs.docs-only != 'true' && \
                              !github.event.pull_request.draft }}";
/// ci.yml's quint-pr-checks runs changed-spec `quint-pr-specs` and declared `quint-fixtures --check`
/// on Ready non-docs pull requests that touch `.qnt` or fixture inputs (#2879).
pub const QUINT_PR_CHECKS_IF: &str = "${{ !cancelled() && github.event_name == 'pull_request' && \
                                      needs.pr-ci-jobs.outputs.docs-only != 'true' && \
                                      !github.event.pull_request.draft && \
                                      needs.pr-ci-jobs.outputs.quint-pr-checks != 'false' }}";
/// ci.yml's quint-parts and quint run live quint-connect MBT and spec/fixture/mutant checks on
/// schedule and workflow_dispatch (never on pull_request or merge_group, #2879).
pub const QUINT_PARTS_IF: &str = "${{ !cancelled() && github.event_name != 'pull_request' && \
                                  github.event_name != 'merge_group' && (github.event_name != \
                                  'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'quint') && \
                                  needs.pr-ci-jobs.outputs.docs-only != 'true' && (github.event_name != 'schedule' || \
                                  (needs.schedule-gate.result == 'success' && \
                                  needs.schedule-gate.outputs.defer != 'true')) }}";
pub const QUINT_IF: &str = "${{ !cancelled() && github.event_name != 'pull_request' && \
                            github.event_name != 'merge_group' && needs.quint-parts.result == \
                            'success' && (github.event_name != \
                            'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'quint') }}";
/// Quint Verify's weekly Full cron, aligned to :37 so every gap in its cron union is 180 minutes
/// (#2189).
pub const QUINT_VERIFY_FULL_SCHEDULE: &str = "37 18 * * 6";
/// Quint Verify's 3-hour shard crons (Saturday 18:37 belongs to `QUINT_VERIFY_FULL_SCHEDULE`,
/// #2189).
pub const QUINT_VERIFY_HOURLY_SCHEDULES: [&str; 2] = ["37 */3 * * 0-5", "37 0,3,6,9,12,15,21 * * 6"];
/// Quint Verify's only crons: the weekly Full run and the 3-hour shards. It runs on main only,
/// never on a pull_request, merge group or push (owner decision of 2026-12-19, #2189).
pub const QUINT_VERIFY_SCHEDULE: [&str; 3] =
  [QUINT_VERIFY_FULL_SCHEDULE, QUINT_VERIFY_HOURLY_SCHEDULES[0], QUINT_VERIFY_HOURLY_SCHEDULES[1]];
/// Every step of quint-verify.yml's hourly shards, the only Apalache run on most days.
pub const QUINT_VERIFY_HOURLY_STEPS: &[(&str, &str)] = &[
  ("actions/checkout", "fcdcad393c9f58ee51ff2aac2ad502ef986480a4cd953cf84089064fc87d2dc8"),
  ("Assemble the Quint verify manifest", "163e3291e95c71a7cc064b9d40d6e07634fbeb51b15ccaa7a0300fbbbea6fa5b"),
  ("j5ik2o/ci/actions/quint-verify", "4c105a53098f929d9df8508a560dbf0212698f1bf19fa80e1add9cfab018c3a2"),
];
/// The `if` of quint-verify.yml's hourly shards. heavy-dispatch.yml dispatches Quint Verify without
/// a `spec`, and this clause sends that run to the seven shards over every registered spec (#1349).
pub const QUINT_VERIFY_HOURLY_IF: &str = "!cancelled() && (github.event_name == 'schedule' && (github.event.schedule \
                                          == '37 */3 * * 0-5' || github.event.schedule == '37 0,3,6,9,12,15,21 * * \
                                          6') && needs.schedule-gate.result == 'success' && \
                                          needs.schedule-gate.outputs.defer != 'true' || github.event_name == \
                                          'workflow_dispatch' && inputs.spec == '')";
/// The run name of ci.yml. `xtask heavy-due` recognises the hourly run by the `CI hourly ` prefix,
/// and an unrecognised run counts as no run, which makes the next run due (#1349).
pub const CI_RUN_NAME: &str = "${{ github.event_name == 'workflow_dispatch' && inputs.hourly && format('CI hourly \
                               {0}', github.sha) || github.event_name == 'workflow_dispatch' && format('CI branch \
                               run {0} {1} jobs={2}', github.ref_name, github.sha, inputs.jobs) || '' }}";
/// The sha256 of scripts/syn_check.sh. Every change to the script that CI and scripts/check_pr.sh
/// run for the structural scan is reviewed and updates this digest (#1873).
pub const SYN_CHECK_SCRIPT: &str = "2d905412d0ce3ed7fcc6cbe036ea3e8efb120176fda00b1cec002bdacaa2e4bc";
/// The integration test targets of the `xtask` package that a required step other than `Workflow
/// replays` runs: the target, the file holding the command, and the command (#1805).
/// `ledger_scala_cases_corpus` reads the Pekko checkout that only the ledger fast gate prepares, so
/// it runs there with `--ignored`.
pub const XTASK_TESTS_ELSEWHERE: &[(&str, &str, &str)] = &[(
  "ledger_scala_cases_corpus",
  "scripts/check_fast_gates.sh",
  "cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test ledger_scala_cases_corpus -- --ignored",
)];
