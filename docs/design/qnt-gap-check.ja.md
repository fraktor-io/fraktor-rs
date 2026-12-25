# Quint 仕様と Rust MBT の欠けを見つける

[English](./qnt-gap-check.md) | 日本語

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

## 仕様が必要な振る舞いを先に決める

停止・stash・FSM・監督・終了フック・dead letters のうち、順序、割り込み、再試行、通知の回数によって観測結果が変わる経路を、小さな対象一覧に先に登録する。たとえば終了フックの開始と、フックの応答を待つ間の停止処理は別の行にする。各行の根拠は Pekko のケースか修正対象の bug issue に置く。

| 対象一覧の起点 | 指定する内容 | 初回に使う範囲 |
|---|---|---|
| 台帳ノードの原典ケース | 台帳の `id`、Pekko の基準タグとケース名、検証する前提・操作・結果 | 原典のケースと対応が取れる経路。`ActorSystemSpec` の終了 callback の順序など |
| bug issue の ID | issue 番号、修正した経路、検証する前提・操作・結果 | legacy-877 の B と仕様が一部しかない A から少数を選ぶ。受信中の終了やフック待ち中の停止など、クラスだけでは特定しにくい経路にも使う |

各行は、期待する `.qnt` のパス、モジュール名、対応表の再生 ID を持つ。名前付き `run` で確かめる行は、その名前も持つ。再生 ID は Rust のソース、テスト名、CI の実行箇所を指す。まだ仕様がない場合も、期待するパスと経路を登録できる。複数の対象が同じモデルや再生試験を使う場合、対象 ID ごとに経路を指定する。

| 対象の例 | 期待する仕様と経路 | Rust の再生と CI |
|---|---|---|
| legacy-708。受信中に `terminate` を呼び、受信が戻った後に `post_stop` が走る | [`terminate_from_receive.qnt`](../../crates/actor/bundle/specs/interface/terminate_from_receive_contract.qnt) の `terminateFromReceiveTest` | `crates/actor/bundle/tests/terminate_from_receive_replay_test.rs` の `terminate_from_receive_replay`。`check` の `cargo test --workspace` |
| legacy-634。`/system` が終了フックを待つ間の `StopChild` | [`system_termination_contract.qnt`](../../crates/actor/bundle/specs/interface/system_termination_contract.qnt) に専用の `run` を追加する案。試作では `stopChildWhileWaitingForHooksTest` と仮置き | `crates/actor/bundle/tests/system_termination_mbt_test.rs` の `system_termination_runs_replay_on_the_system` に経路を追加する案。`check` の `cargo test --workspace` |
| `ActorSystemSpec.scala` の原典 215–235 行。終了 callback を登録の逆順に一度ずつ呼ぶ | `system_termination.qnt` に `callbacksRunInReverseOrderTest` を追加する案 | `system_termination_runs_replay_on_the_system` で追加の `run` を再生する案。`check` の `cargo test --workspace`。 [台帳ノード](../../ledger/nodes.yaml#L1144)、legacy-883 |

初回のレビューでは、原典ケースか issue から期待する結果を読み、対象にする経路を選ぶ。モデル化が必要か迷った場合は legacy-877 の A、B、C の裁定を参照する。対象 ID を消す変更は基線との差分に出し、移管先か終了理由をレビューする。 legacy-708、legacy-877、legacy-882

## main にある検査と対応表

調査基準は GitHub の `main` の `3a410031dc3fe2e13c2e8a668a8536a66fc04c9e`。`git ls-tree -r --name-only <commit>` で見ると `crates/*/specs/*.qnt` は 45 本。actor が 41 本、testkit が 4 本で、ほかに `docs/design/` 配下に 6 本ある。

| 検査・記録 | 検出できることと対象 |
|---|---|
| [`scripts/quint-check-specs.sh`](../../scripts/quint-check-specs.sh) と [`ci.yml` の `quint`](../../.github/workflows/ci.yml#L128) | glob で見つけた仕様の型、`run` の名前と実行件数、`invariant` の短いシミュレーションを検査する。glob が空なら落ちる。仕様が 1 本消えて残りが通る場合、欠けた振る舞いは分からない。 |
| [`quint-verify/`](../../quint-verify) と [`quint-verify.yml`](../../.github/workflows/quint-verify.yml) | `.qnt` を 13 本登録している。Apalache は PR で変更と逆 import を基に選び、週次と手動で全登録分を検査する。選ばれたパスにファイルがなければ共有 action がエラーにする。未登録の `.qnt` や、マニフェストからも消えたパスは別の根拠が要る。 [共有 action の実装](https://github.com/j5ik2o/ci/blob/e6ce08875c4739bdb65e8cb88fa7e376c135471a/actions/quint-verify/run_verify.py) |
| [`quint_run_fixtures.py --check`](../../scripts/quint_run_fixtures.py) と [`ci.yml` の fixture 検査](../../.github/workflows/ci.yml#L202) | [`scripts/quint_fixtures/`](../../scripts/quint_fixtures/) の仕様ごとのモジュールについて、固定の `run` と登録済みの変異から再生成した JSON を照合する。仕様のパス、必要な `run`、出力の欠落、出力の不一致で落ちる。ほかに `terminate_from_receive_traces.py --check` や `execution_permit_traces.py --check` が個別の仕様を参照する。`scripts/quint_fixtures/` からモジュールも消えると一括実行はその仕様を巡回しない。Rust の試験名と起動条件は参照しない。 |
| [台帳と検査](../../ledger/README.md) | `nodes.yaml` は Pekko のテストクラスと移植ケース、`capabilities.yaml` は TestKit の利用語彙を持つ。`report_ledger_1to1.py` の照合は原典ケースと Rust 試験について行う。ここから `.qnt` や MBT を要求する欄と検査は main にない。 |
| legacy-739 の対応表 と legacy-877 の棚卸し | legacy-739 は仕様ごとの再生と CI、legacy-877 は bug issue ごとに修正経路と負の対照を記録する。先行調査の `rust-build-pause.json` の `notify_on_resume` には `fsm_timing`、`test_fsm_ref`、`console_reporter` の再生を仕上げる作業が残っている。main には全仕様の対応と bug PR の変更を継続して照合する検査がない。2026-12-06 の追記：この 3 つの再生は legacy-1097・legacy-1107・legacy-1138 で main に入り、legacy-877 は締めの照合を終え、この追記を入れる PR で閉じる。残りは次の 3 件で追う。legacy-1419（FSM の 8 件）と legacy-1420は、修正前の版を退ける Rust の負の対照が無い。legacy-1421は、駆動が系の scheduler の期限の仕事を撃つ順の `.qnt` も、Rust の再生も、負の対照も無い。bug PR の記載は、下の (2) の `scripts/bug_pr_mbt.py`が照合する。 |

## (1) 対応表で再生を照合する

`mbt-replays.json` を追加し、`crates/*/specs/*.qnt` の Git 管理パスをキーに各仕様を 1 行登録する。Rust MBT は、Quint のトレースを実装で再生し、状態や出力を照合する試験を指す。1 行に複数の再生を登録できる。再生は安定した ID、Rust ソースのパス、package または独立 crate の manifest、テストターゲット、完全修飾されたテスト名、CI の job と実行ステップを持つ。fixture で再生する場合は生成元と fixture のパス、名前付きの `run` を使う場合は再生する `run` の名前も持つ。対象一覧は `ledger/mbt-targets.json` を候補とし、対象 ID とその根拠、期待する仕様と経路、再生 ID を持つ。

登録の置き場所は、legacy-1341 で1件1ファイル（`ledger/mbt-targets/`・`mbt-replays/`・`quint-verify/`）に変わり、legacy-1417 でまとめたファイルを消した。この文書の `mbt-replays.json`・`ledger/mbt-targets.json`・`quint-verify.json` は、それらをまとめた形として読む。 [issue-1341-registry-split.ja.md](issue-1341-registry-split.ja.md)

照合結果には、欠けの起点を出す。

- **仕様走査と対応表の照合。** 未登録の仕様、実ファイルのない行、正の再生がない行、Rust の宣言がないテスト名、指定の CI で選ばれないテストを検出する。`.qnt` と行を同時に消した場合は、対象一覧からの参照か、基線との比較で消えた行を検出する。
- **対象一覧が仕様を要求した。** 期待する `.qnt`、指定した `run`、その `run` を再生する対応表の項目を確認する。既存ファイルの中で経路が欠ける場合は、ファイル欠落と区別して出す。固定の fixture なら生成対象の `run` か fixture のキーまで照合する。

legacy-739 の表とコメント、legacy-877 の修正経路の作業記録から初期値を取り、main の実パスと CI のログで確かめる。 [`Main PR CI` run 47224404671](https://github.com/fraktor-io/fraktor-rs/actions/runs/47224404671)

| CI の入口 | 照合できた実例 |
|---|---|
| `check` の通常の workspace テスト | `tests/terminate_from_receive_replay_test.rs` の `terminate_from_receive_replay`。`tests/termination_callback_end_replay_test.rs` の `termination_callback_end_replay_terminate_from_a_callback` もここで成功 |
| `quint` の `--lib _mbt_test:: -- --ignored`。actor と testkit で別の実行 | `crates/actor/bundle/src/kernel/executor/bounded_stash_mbt_test.rs` の `kernel::executor::executor_value::tests::bounded_stash_mbt_test::bounded_stash_matches_quint_spec`。`check` の結果は `ignored`、`quint` は `ok` |
| `quint` の `--test actor_selection_ask_mbt -- --ignored` | `crates/actor/bundle/tests/actor_selection_ask_mbt.rs` の `replies_across_clock_replacement`。`#[quint_test]` がテストを生成する |
| `no-std-reentry` の独立 manifest。既定と `--features std` | `tools/no-std-reentry-verify/tests/execution_permit_mbt.rs` の `same_thread_reentry_is_reused`。既定と std の両方で成功 |

手元の Python 検査はソースのパスと宣言を調べる。通常の `#[test]` には [`ledger_rust_source.py`](../../ledger/tools/ledger_rust_source.py) を再利用できる。`#[quint_test]` による試験の生成や、feature による除外は、CI が選んだテストの一覧で確認する。

一覧は既存のテスト実行と同じ Cargo 引数、feature、ターゲットで得たテストバイナリから作る。Cargo の `compiler-artifact` で package とターゲットを識別し、同じ libtest フィルタで `--list` を取る。通常実行では `--list --ignored` に出る名前を除き、`--ignored` の実行ではその名前を選ぶ。実行ステップごとの一覧を job の出力として集め、指定したテスト名か一覧自体が欠けていれば `Fraktor CI Gate` を失敗させる。実行と一覧取得で CI 内の同じ引数を使う。 [Cargo のターゲット選択](https://doc.rust-lang.org/cargo/commands/cargo-test.html#target-selection)、[libtest のフィルタ](https://doc.rust-lang.org/rustc/tests/)、[ignore の実装](https://github.com/rust-lang/rust/blob/1.91.0/library/test/src/lib.rs#L499-L510)

[`mbt_test_selection.py`](../../scripts/mbt_test_selection.py) がこれを行う。`check`、`quint`、`no-std-reentry`、`kernel-no-std` の該当ステップは `cargo test` をこのスクリプトの `run` で包み、コマンドの引数を一度だけ書く。各 job の最後の `MBT replays are selected` が、その job を指す対応表の行を一覧と照合する。行は `package`（ワークスペースの外の crate は `manifest`）、`target`、libtest の完全名の `test`、`job`、`step` を持つ。ステップの中で同じ target を組むコマンドが複数あれば、そのすべてが試験を選ぶ必要がある。選ばれない行、一覧のないステップ、一覧の取得の失敗は job を落とし、`Fraktor CI Gate` も落ちる。`selection_tracking_issue` を持つ行は既知の未充足として追跡先とともに報告し、job を落とさない。一覧を集めない job（`windows` など）を指す行は照合の前に退ける。kernel を crate `fraktor-actor-kernel` に分けた後（legacy-950 S10-3）、kernel の単体試験は `cargo test --workspace` では組まれず、`kernel-no-std` の `tools/kernel-source-tests` の試験だけで流れるので、kernel の再生（`system-replay-tail`）は `kernel-no-std` を指す。

名前の一致で分かるのは、対象、宣言、CI の選択のつながりまで。既存の試験が同じファイルの別の振る舞いを比較していると、意味上の欠けは見逃す。対応表はファイル・完全修飾名・実行ステップの改名と同じ PR で更新する。既知の未充足は追跡先とともに報告し、新規の欠けや充足済み経路の後退から必須にする。既存の欠けを解消した段階で、全仕様に正の再生を要求する。

### 乱択再生は対象の操作と観測結果を結ぶ

対象 ID ごとに、操作の前提と順序、操作の結果として Rust の再生が照合する状態や出力を `ledger/mbt-targets.json` の `evidence.operation` と `evidence.observation` に書く。たとえば legacy-430 では、停止済みのアクターが残したハンドルを使い、他のスレッドが系を駆動している間に dead letters を読む。読み取りが成功し、駆動の許可が他のスレッドに残ることがモデルの期待値で、Rust の再生は読み取りの応答を照合する。

乱択再生でも、その前提を満たした操作を Rust が実行し、指定の状態や出力を比べたことを CI で確かめられれば、正の再生は充足と判定できる。`evidence.reach.detail` に、到達回数を検査する試験の箇所か、到達した手と照合結果を書き、`url` に結果を確認できる CI を示す。seed で再現する場合は `seed`、`samples`（試行数）、`steps`（最大ステップ数）を残す。CI のコミットで仕様と Quint の版を特定できるようにする。固定トレースを再生する場合は、対応表にファイル、`evidence.reach.fixture_key` にトレースのキーを書く。乱択だけで確かめる行は `run` を省略できる。

現在の再生で対象の前提を作れない、期待する差を観測できない、または CI でその経路を通る保証と再現手段を残せない場合は、再生の入力や観測を補い、名前付き `run` か固定 fixture で経路を確かめる。サンプル数を増やすだけでは、対象の経路が通ったかは分からない。 legacy-739、legacy-1088

### 負の対照は異常を観測した対象 ID に結ぶ

対象行の `evidence` に、次の証跡を個別に置く。各証跡は `target` に対象 ID を持ち、`detail` に異常を観測した手と差、`url` にその結果を確認できる CI の job（`https://github.com/fraktor-io/fraktor-rs/actions/runs/<run>/job/<job>`）か、コミットに固定した記録のファイル（`https://github.com/fraktor-io/fraktor-rs/blob/<40 桁の SHA>/<path>`）を持つ。issue や PR のページは結果を示さないので使えず、`scripts/mbt_registry.py check`（fast gates）がほかの形を落とす。

| キー | 記録するもの |
|---|---|
| `quint` | 破れた不変条件 `invariant` と、検出した `run` か乱択の再現条件。`expect(not(...))` でその破れを検査した成功も証跡になる。 |
| `rust` | 変異のトレースを退けた試験の再生 ID `replay`。固定の変異トレースを使う場合は、そのキー `fixture_key` も書く。対象の手で起きた観測の差を試験で検査する。 |
| `before_fix` | 修正前の実装または当該変更だけを戻したコミット `commit`。正の再生を実行し、予期した差で落ちた試験名とログを示す。修正前の実装を CI で流さないときは、修正前の振る舞いを表す変異を Rust の再生が退ける負の対照の再生 ID `replay`（固定の変異トレースなら `fixture_key` も）で示す。`replay` と `fixture_key` は同じ対象の `rust` に記録したものと同じでなければならない。対応表は再生の正負を持たないので、正の再生を負の対照と取り違えないようにこう限る。 |

モデルの変異を退けた試験が成功しても、修正前の実装で試験が落ちたことはまだ分からない。RED のための probe ブランチは作らず、試験がバグを捕まえることは同じ PR の負の対照で示す（オーナー 2026-12-05）。そこで `before_fix` は、修正前の振る舞いを表す変異を退ける負の対照でも示せる。`detail` には、その変異が修正前のどの振る舞いを表すかと、退けた段と差を書く。報告は `replay` で示した証跡に「負の対照で示す」と添え、修正前の実装を流した証跡と区別する。修正前の振る舞いが状態の差で表せない（待ったまま進めない）バグは、今の負の対照では示せない。 legacy-1353、legacy-1371

ビルド失敗や対象の操作に入る前の失敗は、修正前の証跡に数えない。報告は対象 ID が異なる証跡を除外する。変異が対象の前提と操作を変え、その結果を Rust の再生が照合しているかは、差の記録とテストをレビューして判断する。 legacy-877、[ブランチ CI](ci-branch-run.md)

### 手元の結果だけの証跡は、マージ後の CI の URL で埋める

bug PR は自分の CI の run の URL を本文や台帳に書けない。push の後で run が決まり、URL を書き足すと HEAD が変わるからだ。そこで PR の時点では、手元で確かめた結果を `evidence.pending.<種類>` に書き、マージの後で次の手順で証跡に置き換える。 legacy-1352

1. `python3 scripts/mbt_registry.py dump | python3 -c "import json, sys; [print(k, list(v['evidence']['pending'])) for k, v in json.load(sys.stdin)['targets']['targets'].items() if v.get('evidence', {}).get('pending')]"` で、pending の残る対象と種類を一覧にする。
2. 修正が入った main のコミットを含む、成功した run を選ぶ。merge group なら `Main PR CI`、main への push なら `CI`（`ci.yml`）の run を使う。`gh api repos/fraktor-io/fraktor-rs/actions/runs/<run>/jobs` で job の ID を得る。
3. 対応表の `job` が指す job のログで、再生の試験が `test <名前> ... ok` と出ていることを確かめる。Quint の変異検出は、名前付き `run` なら `quint (specs)` のログで `ok <run> passed` を、乱択の再現条件なら、CI のコミットの検査スクリプトが変異の破れを要求していることと、その job が成功したことを確かめる。ログで `ignored` と出た試験は通過に数えない（`--ignored` で流して `ok` になった試験は数える）。修正前の失敗は、修正前の実装で正の再生が期待した差で落ちた既存の run（試験を先に足した PR の CI など）を選び、`gh run view <run> --log-failed` で狙った試験が狙った理由で落ちたことを確かめる。そうした run が無ければ、修正前の振る舞いを表す変異を退けた負の対照の試験が `ok` と出ていることを確かめる。
4. 種類ごとに上の表のキーで記録を書き、`url` に `https://github.com/fraktor-io/fraktor-rs/actions/runs/<run>/job/<job>` を入れて、`pending` の同じ種類を消す。`detail` には、手元の結果ではなく、その job で通った試験と観測した差を書く。`before_fix` には、落ちた試験の名前と観測した差を書く。負の対照で示すときは、同じ対象の `rust` と同じ `replay`（固定トレースなら `fixture_key` も）を書き、`detail` にその変異が表す修正前の振る舞いと、退けた段と差を書く。
5. Quint の証跡は、名前付き `run` か乱択の再現条件（`seed`・`samples`・`steps`）で、CI が不変条件の破れを示したときに入れる。変異を fixture やトレースとしてだけ持ち、CI のどの job も Quint で流していないなら、証跡にならない。その .qnt に修正前を表す action（`step` には入れない）と、`expect(not(<不変条件>))` で終わる `run` を足して仕様の run にする。fixture の変異が置き換える文字列は仕様に1度だけ現れる必要があるので、足す action では同じ文字列を書かない。修正前の実装を流した run が無いときも、RED の probe ブランチは作らず（2026-12-05 のオーナーの決まり）、修正前を表す負の対照で示す。どちらの形でも示せないもの（待ったまま進めないバグなど）だけを、`pending` に理由を残して対象行の `tracking_issue` で追う。 legacy-1353

   新しい `run` の URL は、標準ではマージ後の `main` の run で埋める。1 時間ごとの schedule の `ci.yml` の run か、schedule がまばらな間は `main` への `workflow_dispatch` の run を使う（#1349）。merge queue は無効で（#1244）、`ci.yml` に `push` の trigger は無い。例外として、新しい `run` と同じ PR で pending を外す必要があるときだけ、PR を作る前にブランチを push して `gh workflow run ci.yml --ref <ブランチ> -f jobs=quint` を1回流し、その `quint (specs)` の job の URL を使う（legacy-1353 で使った）。Actions の待ちが詰まりやすいので、これを毎回の手順にはしない。
6. `python3 scripts/report_qnt_gaps.py --base origin/main` で、埋めた種類が「記録あり」になったことを確かめる。

### 必須化の候補は新規・変更の対象から判定する

候補では、新規の対象と、前提・操作・観測結果または再生を変更した対象に、正の再生の到達、Quint による仕様の変異の検出、Rust による変異トレースの拒否を求める。正の再生と Rust の負の対照が CI で実際に選ばれることは legacy-922 の一覧で確認する。新規・変更した対象の試験が選ばれない場合は、`selection_tracking_issue` があっても候補の未充足に出す。候補の結果は CI に報告する。

修正前の実装も、修正前を表す負の対照もないときは `evidence.pending.before_fix` に理由を書き、対象行の `tracking_issue` で追う。バグ修正の失敗の確認には、修正前の実装か、同じ不具合を再現する実装側の負の対照を使う。Quint の変異検出はモデル側の証跡になる。

候補の判定には、通常の PR の `base.sha` または `merge_group` の `base_sha` を使う。基点の対応表、仕様、Rust の宣言、fixture を読み、不足の内容が基点と同じ場合は対象の `tracking_issue` とともに報告する。基点にあった証跡や仕様が欠けた場合は候補の未充足になる。新しい不足に追跡先を加えても判定は変わらない。対象外の判断は legacy-877 の C 区分に基づき、bug PR の本文に理由を残す。対象一覧から行を除く場合は `retired` にも理由を残す。 legacy-877、legacy-923

`python3 scripts/report_qnt_gaps.py --base origin/main --enforce` で候補の未充足がある場合の終了コードを確認できる。試験の選択は、同じ基点で `--selection-job <job> --lists <一覧のディレクトリ>` を使う。CI では `--enforce` を付けず、各 job のサマリーに結果を出す。ブランチ CI で基点を指定する場合は `syn-check-base` に SHA を渡す。

### 初回の報告を実行する

`python3 scripts/report_qnt_gaps.py --base origin/main` で作業ツリーを照合する。CI では `check` ジョブが基線のコミットを渡し、同じ報告をジョブのサマリーに載せる。欠けがあっても報告は正常終了する。入力 JSON を読めない場合や基線を取得できない場合は、実行エラーを出す。

初版の対応表と対象一覧は legacy-708 と legacy-634 を扱った。legacy-708 は仕様、Rust の `#[test]`、fixture のキーが揃う。legacy-634 は登録された `run` が見つからず、追跡先を表示する。Python は指定されたモジュールの本文から `run` の宣言を探し、コメントと文字列を読み飛ばす。型や構文の検査は CI の既存の Quint 実行で確認できる。 [対応表](../../mbt-replays/)、[対象一覧](../../ledger/mbt-targets/)

報告の「照合済みの対象」は仕様と再生の参照が揃った行を示す。「対象ごとの到達と負の対照」では各証跡の有無を確認できる。

| 対象 | 報告で確認できる差 |
|---|---|
| `bug-430` | `readDeadLetters` の応答を固定トレースで照合する。Quint は `deadLettersAnswer` の違反を検出する。Rust は変異の `Refused` を `Read` との差で退ける。修正前の実装でも、同じ操作で正の再生が `Read` を期待して落ちた。 legacy-1091、[RED の CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47410591628/job/145312742876) |
| `bug-688-c8`（試験の入力） | 同じモデルの通常の `call` は乱択で再生され、再入を拒む変異もある。publication の二段目の `try_lend` は別の操作で、legacy-1091 の試験はそこに到達しなかった。試験はこの行を基点に置き、報告に証跡の不足と追跡先 legacy-1088 が出ることを確かめる。 legacy-739、legacy-1088 |

`python3 scripts/report_qnt_gaps_test.py` では、legacy-430 の対象に legacy-688 C8 を指す負の対照を置くと候補の判定が失敗する。乱択の例では、通常の `call` が `REUSED` を返す試験を対象にし、再現条件を省くと未充足になることを確かめる。CI では対象ごとの証跡と実テスト一覧を使う `EvidencePolicyTests` を実行する。

対象を削除する変更では、同じ ID と削除理由を対象一覧の `retired` に記録する。`--base` を渡すと、基線にだけある対象 ID、以前の `.qnt` と `run`、削除理由が報告に出る。理由欄が空の場合は「理由未記載」と表示する。

`python3 scripts/report_qnt_gaps_test.py` で legacy-820 の前後の照合と、仕様・対応行の同時削除を再現できる。試験は Git 履歴から元のファイルを読み、一時ディレクトリに置く。 legacy-907

## (2) bug PR は修正した経路の証拠を示す

対象はデフォルトブランチに向けた PR のうち、`Closes` 相当で同一リポジトリの `bug` issue を閉じるもの。issue ごとに、PR 本文の `MBT #番号` に書かれた対象 ID、`run` またはテスト名と、対象一覧の該当行を照合する。その行が指す `.qnt`、Rust の再生、または登録済みの再生 fixture に内容の追加・変更を求める。新しい bug は、対象行を差分に含める。無関係な仕様や、ファイルの削除と移動だけの変更は照合に通らない。

例外は、`MBT Exempt #<num>` に legacy-877 の C 区分に当たる理由を英語で本文に示した場合に認める。製品コードの変更がない試験設定だけの修正や、状態を持たない関数の修正など、当該 PR に当てはまる理由を書く。CI は記載と参照を検査し、レビューで理由と経路の対応を読む。同じモデルの別の `run` やコメントだけを編集した差分を、ファイル単位の照合で取り違えることがあるため、本文には比較する状態や出力まで書く。 legacy-877 の C 区分

専用の軽い workflow を `pull_request` の `opened`、`reopened`、`synchronize`、`edited` で動かす。現在の `Main PR CI` に本文編集のトリガーを足すと、既存の必須チェックの結果を隠す問題が再発する。issue のラベルだけが変わる場合はこのトリガーでは起動しないので、報告期間は手動でも再評価できるようにする。 [現行の `Main PR CI`](../../.github/workflows/main-pr-ci.yml)、[Actions のイベント](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#pull_request)

GitHub の読み取り権限で PR の本文と head を取得する。GraphQL の `closingIssuesReferences(excludeUserLinked: true)` と各 issue の `labels` をページ末尾まで読む。差分は API のファイル一覧ではなく、checkout した Git の 2 つのコミットの内容を比べて得る。REST の `pulls/{number}/files` の 3,000 ファイルの上限やページの読み残しは、判定に入らない。途中の head の変更と API エラーは判定不能とする。`GITHUB_TOKEN` は `contents: read`、`pull-requests: read`、`issues: read` で動かす。PR の本文は環境変数とデータとして渡し、式でシェルに埋め込まない。サイドバーだけの手動リンク、コミットメッセージだけの `Fixes`、`bug` ラベルの付け忘れは、この対象指定から外れる。 [GitHub の close リンク](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue)、[GraphQL の PR 項目](https://docs.github.com/en/graphql/reference/pulls)

### bug PR の判定を実行する

[`bug_pr_mbt.py`](../../scripts/bug_pr_mbt.py) が判定し、[`bug-pr-mbt.yml`](../../.github/workflows/bug-pr-mbt.yml) の `Bug PR MBT evidence` が `pull_request` の `opened`、`reopened`、`synchronize` と `merge_group` で動かす。`edited` は購読しない。レビューのボットが本文を何度も編集し、そのたびに run が起きるからである。本文は PR を作る時点で書き切る。本文には、閉じる bug issue ごとに次のどちらかを 1 行で書く。

```text
MBT #708：bug-708
MBT Exempt #1068: stateless deadline overflow fix (category C of #877)
```

`MBT #番号` の後には、対象一覧の対象 ID、`run` 名、再生のテスト名（完全名か `::` 区切りの末尾）を空白か読点で区切って並べる。行の残りはすべて名前として読むので、説明は別の行に書く。指した対象はすべて、その issue 番号の行でなければならない。番号のない `MBT Exempt:` は「issue の参照がない」と報告する。

宣言は行頭か空白 3 個以内の位置に書く。箇条書きにもできる。HTML コメントと本文直下のコードフェンスの中は読み飛ばす。フェンスの開始行と終了行は、行頭に空白を 3 個まで置ける。終了行は、開始と同じ記号を開始以上の個数だけ並べる。終了行の記号の後には、空白かタブを置ける。

照合は経路の内容で行う。比較の範囲は、PR では base との merge base から head まで、マージキューではグループの各コミットからその親まで。対象一覧と対応表は比較の先の版から読むので、新しい bug は対象行を同じ差分に入れる。次のどれかが追加か変更されていれば、その経路を充足とする。

- `.qnt` の指定モジュールにある `run` の宣言。次の宣言かモジュールの終わりまでを、コメントを除いた字句で比べる。
- fixture の `run` のキーの値。
- 再生に使う Rust テスト関数の本体。他の対象と共有していないテストについて、ファイル内の `mod` の入れ子と関数名が、テストの完全名の全体か `::` 区切りの末尾に一致する関数を探す。候補が 1 つなら、コメントを除いた本体の字句を比べる。候補が複数でも、`run` または fixture に証拠があれば充足とする。どちらにも証拠がなければ、複数一致を未充足の理由として報告する。

同じファイルのほかの `run`・キー・関数、コメントだけの編集、無関係な仕様、移動と削除は充足にならない。比べるのは、head の対象行が指す `run`・キー・関数を基線と head の両方で読んだ内容で、基線の対象行が指す別の `run` とは比べない。対象行の参照先を変えていない既存の `run` に向け替えるだけでは充足にならない。移動は Git の改名の検出で基線の古い場所をたどる。改名として検出されず、基線に head の場所のファイルがなければ、基線の対象行が指す場所を使う。`run` の宣言は変えずに補助の定義だけを直した場合は、`.qnt` の証拠にならない。再生成した fixture のキーが証拠になる。`run` を省いた対象行（legacy-923 の乱択再生）では、共有のない Rust の再生だけが証拠になる。

本文、close 先（`excludeUserLinked: true`）、ラベルは、判定の前後に 2 回 GraphQL で読む。close 先とラベルを全件読めない場合、GraphQL のエラー、2 回の読み取りの不一致、起動時と違う head は、判定不能として報告する。マージキューでは、`base_sha..head_sha` の first-parent のコミットごとに、`headCommit` が一致するキューの項目から PR を決め、Git でそのコミットの親が前のコミットか `base_sha` であることを確かめる。最後の PR は ref の `pr-<番号>` と一致しなければならない。対応しないコミットがあれば判定不能とする。合っている PR ごとに、そのコミットの差分だけで判定するので、前の PR の `.qnt` の変更が後ろの bug PR を通すことはない。

PR の run は、全履歴を読む前に `bug_pr_mbt.py triage` で振り分ける。PR の `bug` ラベル（run の起動時ではなく今の値）、PR が閉じる issue の `bug` ラベル、本文の `MBT #` と `MBT Exempt` の行のどれも無ければ、「対象外」と書いて全履歴の checkout の前に終わる。読めないときと振り分けが落ちたときは判定する。ジョブの `if` では閉じる issue のラベルを読めないので、ジョブそのものは走る。`merge_group` の run は振り分けずに判定する。job は報告をサマリーに書き、充足しなくても成功で終わる。判定の途中で例外が出たときも、判定不能として報告する。必須にするときは `--enforce` を付ける。未充足なら終了コード 1、判定不能なら 2 で落ちる。本文を編集したときと、issue のラベルだけを変えたときは、PR の `Bug PR MBT` の最新の実行を再実行すれば、本文とラベルを読み直す。base を変えたときは run ができない。キューに入ると、`merge_group` の run が今の main の上で判定する。main に入る前のブランチや過去の PR は、`gh workflow run ci.yml --ref <ブランチ> -f jobs=bug-pr-mbt -f pr_numbers="820 1075"` で判定できる。`python3 scripts/bug_pr_mbt_test.py` は、一時リポジトリのコミットと GitHub の偽の応答で、別経路の変更、別の PR の変更、取得の欠けなどの対照を再現する。

初期は PR の報告だけに出す。必須にする前に `merge_group` でも issue ラベルと本文を取り直し、各 PR の差分に対して同じ判定をする。現行のキューは複数 PR をまとめられるため、グループ全体の一つの差分を入力にすると、前の PR の `.qnt` 変更が別の bug PR を通してしまう。`MergeQueueEntry` の base・head とイベントの SHA を突き合わせ、グループに含まれる PR を解決できるか CI で試してから必須にする。外部 fork での読み取り権限と、本文・ラベル更新後の再評価も確認する。 [既存のキュー検査](../../.github/workflows/merge-line.yml)、[GitHub の merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue)

## (3) 台帳のケースから対象一覧へ結ぶ

ノード名や `needs.testkit` はレビュー候補を探す手がかりになる。`ActorWithBoundedStashSpec`、`FSMTimingSpec`、`SupervisorSpec`、`DeadLetterListenerShutdownSpec` は名前で拾える。`ActorSystemSpec` には停止・終了 callback・dead letters の経路と名前の受理・拒否が同居する。`expect-terminated` の利用や Rust 試験ファイルの一致から、必要なモデルの単位は決まらない。原典のケースを読んで、前提と観測結果を人が指定する。 [台帳のノード](../../ledger/nodes.yaml)、[ケースのスキーマ](../decisions/ledger-schema-draft.ja.md)

| 置き場所 | 検査と保守 |
|---|---|
| `nodes.yaml` に `quint` 欄を追加 | `quint` の各項目に原典ケースと期待する仕様・経路を置ける。登録されたケースならファイルと対応の欠けを落とせる。クラスに `.qnt` のパスを 1 つ置く方式は、別のケースの仕様で満たされる。ケース識別子の追加、スキーマ検査、原典更新時の追随が必要になる。 |
| 別表の `ledger/mbt-targets.json` に遷移を登録 | 根拠として `node id + ケース` または bug ID を持つ。名前変更や原典の移動で参照が切れれば落とす。複数ノードにまたがる遷移や fraktor 固有の回帰も一行にできる。対象を追加するレビューが要り、一覧に入れ忘れた遷移は残る。 |

当面は別表を使う。台帳由来の行は `node id` とケースを照合し、原典の差し替えで参照が切れたら報告する。状態遷移用の情報を台帳に持たせるかは、ケース名と対象 ID の運用が固まった段階で見直す。Pekko ケースの移植件数や `green` の判定は引き続き既存の台帳検査で扱う。

## Python で欠けを作って照合した結果

Git のスナップショットを読み、2 仕様と Rust の統合テストを対象に、表とテスト宣言の照合を試作した。台帳ノードの案は `ActorSystemSpec` に `system_termination.qnt` を指定した場合を模した。対象一覧の案には、さらに legacy-708 の `terminateFromReceiveTest` を登録した。Rust の選択は `check` の `cargo test --workspace` と、対象の `#[test]`・`#[ignore]` を読み取って判定した。

| 対照 | 仕様走査と対応表 | 台帳ノードのパス指定も使用 | ケース・bug の対象一覧も使用 | 現行 `quint_run_fixtures.py --check` |
|---|---|---|---|---|
| (a) legacy-820 の親 `a24d173845`。legacy-708 の仕様も対応行もない | 通る | 通る | 期待する仕様がない | legacy-708 は固定対象の外 |
| legacy-820 の `bcf05a41e`。仕様、再生試験、試作の対応行を足した版 | 通る | 通る | 通る | legacy-708 は固定対象の外 |
| (b) `system_termination.qnt` と対応行を同時に消した写し | 通る | 期待する仕様がない | 期待する仕様がない | 固定行が残るため `FileNotFoundError` |
| (c) `system_termination_runs_replay_on_the_system` に `#[ignore]` を足した写し | `check` で選ばれない | 同左 | 同左 | Rust の属性は判定に入らない |

対照 (a) の前後は PR legacy-820 の親とマージ後を使った。マージ後の `check` のログには `terminate_from_receive_replay ... ok` がある。対応行だけを省いた版では未登録の仕様を検出し、Rust のテスト名だけを存在しない名前に変えた版では宣言なしを検出した。legacy-634 を別の対象行にすると、main の `system_termination.qnt` で期待した `run` の欠落を検出した。 PR legacy-820、[legacy-820 後の CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47192636445/job/144562011121)

対照 (b) では実際の `quint_run_fixtures.py` の `--check system_termination` を一時ディレクトリから呼び、Quint の起動前に仕様の読み込みで落ちることを確認した。対照 (c) の fixture 欄はソースを読んだ結果。Rust 側の試作はソースと CI 定義の読み取りまでで、実際の起動は既存の CI ログで確認した。

bug PR の入力も legacy-820 で照合した。GraphQL は close 先に `bug` ラベル付きの legacy-708 を返し、REST は `.qnt` と Rust の再生を含む 7 ファイルを返した。Python で legacy-708 の対応パスとの積を取り、実差分は 2 ファイルが一致、`switch.qnt` だけの差分に置き換えると 0 件、対象仕様の削除だけでも 0 件になった。Actions のトークンとイベントの動作は実装時の確認事項。 PR legacy-820

## 導入順の案は (1)、(2)、(3)

1. **(1) 対応表と対象一覧。最初の PR は大きさ 2。** 全仕様を列挙する Python の報告と、実パス・CI の証跡が取れた代表の再生、legacy-708 と legacy-634 のような少数の対象行を入れる。PR の完了条件は、未登録の仕様と未充足の対象を区別し、(a)・(b) の対照と追加後の結果を再現できること。既存分は legacy-739 と legacy-877 から追記し、CI の実テスト一覧を使う (c) の必須化は次の PR に置く。
2. **(2) bug PR の報告。** 対応表と対象 ID が使える段階で GitHub 入力をつなぐ。無関係な `.qnt`、複数 bug、本文だけの変更、ラベルの変更を報告で試してから必須化する。merge queue は無効なので（#1244）、必須化は merge queue での再評価を待たない。bug PR の判定は #1250 で xtask に移し、範囲を広げた第 2b 段の被覆の検査は #1354 で入れる。
3. **(3) 台帳起点の対象を増やす。** 停止・終了フックの原典ケースから試し、stash、FSM、監督、dead letters へ広げる。台帳のケースで扱いづらい遷移は、別表で bug ID から引く。

最初に要求するケースは、対象一覧の根拠と照合して決める。乱択再生の到達条件と負の対照の必須範囲は (1) に示す。CI のテスト一覧との照合は legacy-922 で導入した。merge queue で PR ごとの情報が取れるかは (2) で確かめる。
