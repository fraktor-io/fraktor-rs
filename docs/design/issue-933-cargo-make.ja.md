# workflow の step の入口を cargo-make にそろえる（#933）

[English](issue-933-cargo-make.md) | 日本語

状態：#933 でオーナーが決定した（2026-12-18）。段 1 は、xtask を 1 行で呼ぶ step を移す。

## 最初のタスク（#1571）

`check-tests-workspace` の `Download nextest archive` は `makers ci-check-workflows-download` を実行し、line count ワークフローの手順は `makers ci-line-count` と `makers ci-line-count-badges` を実行する。`xtask check-workflows` は、`cargo_make::TASKS` の審査済みルートタスク、`cargo_make::STEPS` の変換済み手順、導入用のアクション、ワークフローの既定値、ジョブ内の手順と順序を照合する。Lean 4 の定理は `tools/lean/tooling/WorkflowsPolicy.lean` の `fixed_cargo_make_task` にあり、状態と再生は `tools/xtask/specs/workflows_policy.qnt` と `tools/xtask/tests/workflows_policy_mbt.rs` の `make-*` にある。

`check` ジョブは依存先の JSON を `CHECK_NEEDS` で `makers ci-check-workflows-needs` に渡す。手元で `scripts/check_fast_gates.sh` を実行する前に `makers` 0.37.24 を検索パスに入れる。スクリプトの両経路は選択結果を `CHECK_GATES` で `makers ci-check-workflows-if-needed` に渡す。選択が空でも空文字を1引数として渡す。変数が未設定の場合やタスクに余計な引数がある場合は失敗する。`tools/xtask/tests/makers_mbt.rs` が実際の呼び出しを再生する。

取得タスクはリポジトリのルートから実行する。取得先には毎回新しいディレクトリを使う。GitHub Actions ではランナーがディレクトリとパスの記録先を用意する。

```sh
nextest_dir=$(mktemp -d)
touch "$nextest_dir/github-path"
CARGO_MAKE_DISABLE_UPDATE_CHECK=true RUNNER_TEMP="$nextest_dir" GITHUB_PATH="$nextest_dir/github-path" \
  makers ci-check-workflows-download
```

タスクは `nextest.tar.gz` を取得し、`nextest-bin` を作ってそのパスを `GITHUB_PATH` に追記する。`makers` は自身のログを加える。失敗時は Cargo の診断と子プロセスの終了値をログに出し、自身も非ゼロで終了する。

## 1. 決定

ワークフローからは `makers ci-<task>` の 1 行で呼び出す。タスクには固定コマンドと順序付きの固定引数を記述する。判定は xtask が行う。純粋な判定を `*-domain` クレートに置いて Lean 4 で証明し、状態遷移は Quint で記述する。コマンドラインは負の対照を含むモデルベーステストで再生する。

## 2. `xtask check-workflows` が守らせること

以下の表は後続タスクにも適用する方針を記す。`check-workflows` は `check` ジョブで実行する。手元の検査では `tools/xtask` か `Makefile.toml` の変更がある場合と、Python の検査が選ばれた場合に実行する。

| 判定 | 退けるもの |
|---|---|
| `field_fault(table, key, value)` | 最上位の `config` と `tasks` 以外のキー、task の中の入れ子の表、`[config]` の `skip_core_tasks`・`default_to_workspace`・3 つの `skip_*_env_info` 以外のキー、真偽値でないフラグ、`true` でない `skip_core_tasks`、`false` でない `default_to_workspace`、task の `description`・`command`・`args` 以外のキー（`script`・`condition`・`run_task`・`dependencies`・`env`・`cwd`・プラットフォーム別の上書きを含む）、`cargo` 以外の `command`。 |
| `makefile_fault` | 項目の判定のあとで、`skip_core_tasks` か `default_to_workspace` が無いこと、`command` の欄が無い task。cargo-make はそうした task で何も流さずに成功する。`command` と `args` を 1 行につないで読む検査は、`cargo` を `args` へ移しても `cargo run ...` と読んでしまう。そこで欄を必須にし、2 つを別々に比べる。 |
| `argument_allowed(actual, reviewed)` | 同じ位置の審査済みの引数と種類が違う引数。受け入れるのは決まった文字列と `${RUNNER_TEMP}/<path>` だけで、ランナーのパスは審査済みの task がその位置に持つときだけ受け入れる。`${OTHER_SUBCOMMAND}`・`${@}`・`@@` の関数は退ける。 |
| `invocation_fault` | 審査済みの手順の `run` が固定の `makers ci-<task>` と異なること。手順名で引き当て、コマンドの欠落、余分な行や空白、別のタスク、追加引数を検出する。 |

これらの判定のほかに、CLI は審査済みの契約とデータを照合する。

- `cargo_make::TASKS` は、審査済みの task ごとに xtask のサブコマンドと引数を持つ（パスのテンプレートを含む）。task の `command` は `cargo` で、`args` はちょうど `cargo_make::XTASK` にこれらを続けたものでなければならない。命令と引数は別々に、順序つきで比べる。審査済みの名前のまま別の検査を走らせることはできない。`crate-status-matrix` のように workflow の step から呼ばない task もここに載せ、`ci-` を付けない。
- `cargo_make::STEPS` は、移した step（workflow、ジョブ、step 名）ごとに、その task と、step の写像全体のダイジェストを結び付ける。ダイジェストは条件・失敗時の方針・id・環境を固定する。step はジョブの中に 1 回だけ現れ、その前に飾りのない `uses: ./.github/actions/cargo-make` の step が 1 回だけなければならない。`STEPS` にない step が `cargo make`・`cargo +<toolchain> make`・`cargo-make`・`makers` を呼ぶと退ける。
- `.github/actions/cargo-make/action.yml` のダイジェストで、アクションのコミット、ツールの版、アーカイブのダイジェストを固定する。
- これらの検査は、`ci.yml` と `scripts/check_pr.sh` の照合より前に走る。照合は、移した step を審査済みの引数の配列として扱う。

裏付け：

- Lean 4：`tools/lean/tooling/WorkflowsPolicy.lean` は、各判定の表を Rust のコードとは別に書き（`fieldSpec`・`argumentSpec`・`invocationSpec`）、抽出がすべての入力でそれを計算することを証明する。ほかに `other_key_rejected`・`other_table_rejected`・`missing_command_rejected`・`missing_run_rejected`・`substitution_rejected`・`second_command_rejected`・`doubled_space_rejected`・`reviewed_task_accepted` を、一般の定理から導いて証明する。抽出された関数は、モナドの bind を持たない純粋な match である。
- Quint：`tools/xtask/specs/workflows_policy.qnt` の `make-*` の状態（スクリプト、組み込み task、workspace、シェル、名前を保ったままの差し替え、置換、2 つ目の命令、空白、固定していないアクション、command の欄が無い task、run の無い step）。
- MBT：`tools/xtask/tests/workflows_policy_mbt.rs` が、状態ごとに実物の `check-workflows` を流し、診断の行まで確かめる。負の対照 `rejects_scripted_makefile`・`rejects_rebound_task`・`rejects_missing_command`・`rejects_missing_run` は、スクリプトを通す検査、task の名前を信じる検査、`command` と `args` をまとめて組み立て直す検査、名前を読む前に `run` の無い step を飛ばす検査を表し、それぞれ状態 27・31・36・37 で食い違わなければならない。
- `tools/xtask/xtask/tests/workflows.rs` は、項目・引数・呼び出し・step の設定・アクションの変更を、それぞれの診断つきで退ける。また、代わりの `curl` を相手に ARM64 の導入を流し、取得の失敗や変わったアーカイブを、何かを展開する前に退けることを示す。

## 3. cargo-make の導入

複合アクション `.github/actions/cargo-make` は、コミット識別子で固定した `step-security/action-install-gh-release` を呼び出す。Linux の X64 では上流のアーカイブ、ARM64 では cargo-quickinstall のアーカイブを選ぶ。展開前に SHA-256 ダイジェストを照合し、`makers` 0.37.24 が検索パスにあることを確認する。ランナーのイメージへの組み込みは #1470 で扱う。

`Makefile.toml` は `skip_git_env_info`・`skip_rust_env_info`・`skip_crate_env_info` を立てる。これらの調査が埋める変数を読む task は無い。手元では、`cargo make md-links` が調査ありで 0.90 秒、調査なしで 0.57 秒だった。`cargo run` だけなら 0.53 秒である。

## 4. 出力

cargo-make は自分のログを stdout に書く。`--quiet` と `--silent` は task の出力まで捨てるので使えない。stdout をファイルへ流す step は、xtask がそのファイルを自分で書くようになるまで `cargo run` のまま残す。段 1 では、`check` ジョブの `check-verify ... >> "$GITHUB_OUTPUT"` がこれに当たる。

## 5. 段 1

段 1 は、`run` 全体が `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- <subcommand>` の 1 行で、継続的インテグレーションで実行される手順を移す。最初は `ci-check-workflows-download` を移す。後続の変更にも、それぞれ対応する検査、証明、モデルの再生を含める。

- **1a.** GitHub 提供の X64 ランナーで流れる Docs のリンク検査。X64 の導入、`workflows_domain::cargo_make` の共通のモデル、検査器の全体を入れる。
- **1b.** 自前ランナーの `check-tests-workspace`、`check-tests`、`check-lints`、`check` にある手順の移行。各タスクとの結び付け、実行記録、照合を含める。

| PR | ジョブ | step | task |
|---|---|---|---|
| 1a | `docs-ci.yml` の `docs-hygiene` | `Markdown links (#1124)` | `md-links` |
| 最初の変更 | `ci.yml` の `check-tests-workspace` | `Download nextest archive` | `ci-check-workflows-download` |
| 1b | | `install-nextest` | `install-nextest` |
| 1b | `ci.yml` の `check` | `check-inventory` | `check-inventory` |
| 1b | | `check-run` | `check-run` |
| 1b | | `Record tests evidence` | `check-workflows-receipt-tests` |
| 1b | `ci.yml` の `check-lints` | `Record lints evidence` | `check-workflows-receipt-lints` |
| 1b | `ci.yml` の `check-lints-build` | `Workspace doctests` | `check-workflows-doctests` |
| 1b | | `Record lints-build evidence` | `check-workflows-receipt-lints-build` |
| 1b | `ci.yml` の `check` | `Validate workflow and dependencies` | `check-workflows-needs` |
| 1b | | `Publish verified completion` | `check-workflows-publish` |

どのジョブも、最初の `makers` の前に `./.github/actions/cargo-make` を 1 回実行する。ワークフロー検査は、移行した手順の設定全体を照合する。

## 6. 後の段

各段は #933 の sub-issue の Issue 1 件で、単独で CI を緑に保つ 8 ポイント以下の PR 1 本に収まる。Python のスクリプトを流す段は段 2 に依存する。一緒に変えなければならない step は同じ段に置く（2 つの fast-gates のジョブ）。台本が cargo make を呼ぶようにする段は、その台本を呼ぶすべての場所に cargo-make の導入も入れる（段 12 が段 13 より先）。信頼の境界が別の workflow（信頼したビルド、Draft の昇格、マージの操作、必須のゲート）は段を分ける。

| 段 | Issue | 範囲 | ポイント | 依存 |
|---|---|---|---|---|
| 2 | #1431 | decide and enforce how cargo-make tasks run the existing Python scripts | 5 | - |
| 3 | #1434 | let check-verify write its own step output and run it through cargo make | 3 | - |
| 4 | #1436 | run the dependency direction and crate boundary checks of check-lints through cargo make | 3 | #1431 |
| 5 | #1438 | move the binary discovery of fsm-timer-scan-coverage into xtask and run the job through cargo make | 5 | - |
| 6 | #1439 | run the xtask replay steps of check-tests through cargo make with their test selection | 5 | #1431 |
| 7 | #1440 | run the PR readiness tests through cargo make in pr-ci-jobs and pr-readiness-tests.yml | 5 | #1431 |
| 8 | #1441 | build the trusted PR readiness binary through cargo make | 5 | - |
| 9 | #1442 | run Draft Ready promotion through cargo make | 3 | - |
| 10 | #1443 | run the Linux coverage workflow through cargo make | 3 | - |
| 11 | #1444 | run the line count workflow through cargo make | 3 | #1431 |
| 12 | #1445 | call the cargo-make tasks from the local check scripts | 5 | - |
| 13 | #1446 | run the fast-gates job of ci.yml and main-smoke.yml through cargo make together | 8 | #1431, #1445 |
| 14 | #1447 | run the remaining check-tests steps through cargo make | 8 | #1431, #1439 |
| 15 | #1448 | run the remaining check-lints steps through cargo make | 8 | #1431, #1436 |
| 16 | #1449 | run the docs-check job and the remaining Docs CI steps through cargo make | 5 | #1431 |
| 17 | #1450 | run the quint and quint-parts jobs of ci.yml through cargo make | 5 | #1431 |
| 18 | #1451 | run the no_std and id-allocator jobs of ci.yml through cargo make | 5 | #1431 |
| 19 | #1452 | run the link check jobs of ci.yml through cargo make | 5 | #1431 |
| 20 | #1454 | run the condition-one-coverage job through cargo make | 3 | #1431 |
| 21 | #1455 | install cargo-make on Windows and run the windows job through cargo make | 3 | - |
| 22 | #1456 | run the cargo-mutants and bug-pr-mbt jobs of ci.yml through cargo make | 5 | #1431 |
| 23 | #1457 | run quint-verify.yml through cargo make | 8 | #1431 |
| 24 | #1458 | run quint-result-record.yml and quint-net.yml through cargo make | 3 | #1431 |
| 25 | #1459 | run the target selection and extraction of lean-verify.yml through cargo make | 5 | #1431 |
| 26 | #1460 | run the proof execution of lean-verify.yml through cargo make | 5 | #1459 |
| 27 | #1461 | run security.yml, codspeed.yml and bench-actor-compare.yml through cargo make | 5 | #1431 |
| 28 | #1462 | run fuzz.yml and spec-port-gaps.yml through cargo make | 3 | #1431 |
| 29 | #1463 | run the requirements trace workflows through cargo make | 3 | #1431 |
| 30 | #1464 | run ignored-tests.yml through cargo make | 3 | #1431 |
| 31 | #1465 | run sonarqube-cloud.yml through cargo make | 3 | - |
| 32 | #1466 | run ledger-domain-differential.yml through cargo make | 3 | #1431 |
| 33 | #1467 | run merge-line.yml and merge-group-sweep.yml through cargo make | 8 | #1431 |
| 34 | #1468 | run the main PR CI gate through cargo make | 5 | - |
| 35 | #1469 | remove the shell step of pr-review-signal.yml | 2 | - |
| 36 | #1477 | run bug-pr-mbt.yml through cargo make | 3 | #1431 |

cargo-make を自前ランナーのイメージに焼く作業は #1470 で扱う。

## 7. 所要時間

段 1a で変わるのは GitHub 提供ランナーの Docs のジョブだけで、下の 6 のとおりに比べる。この節の残りは段 1b に当てはまる。

Draft の PR では `check-tests`・`check-lints`・`check` が流れないので、段 1 の step は PR が Ready になって初めて流れる。Ready の run 1 本が前の幅に収まっても、延びていないとは言えない。そこで次の決まりで比べる。

1. 比べる run ごとに、ジョブの ID、各ジョブのランナー名とアーキテクチャ、枠、コミットと試行、キャッシュの当たり、試験の数、結論を残す。
2. 導入の step の時間と経路（X64 のアクションか ARM64 のアーカイブか）を、ジョブごとに別に記録する。
3. 変えた 9 つの step を前の run の同じ step と比べ、次に setup と後片付けを含めたジョブごと、最後にその合計を比べる。クリティカルパスの時間と待ち時間は分けて報告する。
4. 受領、`full-check=true`、省かれた作業が無いことを確かめる。
5. ジョブごとのアーキテクチャ、キャッシュの状態、作業量がそろった run だけを比べる。アーキテクチャごとに前と後をそれぞれ 3 本以上になるまで重ね、中央値・幅・差を報告する。そろった run が無い比較は判定不能とする。
6. GitHub 提供ランナーの Docs のジョブは別に比べる。

いまある前の run（自前の `fraktor-pr` の枠で流れた Ready の PR の run 50335981459、50358614149、50358633340。ARM64 と X64 の枠が混じり、先端のコミットも違う）：

| ジョブ | 秒 | 段 1 で変わる step（秒） |
|---|---|---|
| `check-tests` | 604、622、645 | 取得 14〜15、`install-nextest` 0〜1、`check-inventory` 274〜311、`check-run` 172〜178、受領 0 |
| `check-lints` | 439、243、372 | doctests 23〜43、受領 0〜1 |
| `check` | 20、25、18 | 検査 8〜13、公開 0 |
| 合計 | 1,063、890、1,035 | |

main の GitHub 提供ランナーの `Docs public hygiene`：30〜37 秒。うち `md-links` が 17〜24 秒。
