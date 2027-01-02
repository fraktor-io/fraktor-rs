<!-- SPDX-License-Identifier: Apache-2.0 -->
# tools/xtask

[English](README.md) | 日本語

`#767`（Stage 1a、読み取り専用・CI 非切替）向けの独立した CI ツールワークスペースです。
`.github/workflows/` への変更および本番 CI ルーティングの切替は含みません。

## クレート境界

- `xtask-domain`: 外部依存ゼロの `#![no_std]` ライブラリ。Shared セレクタコア（`selection` / `graph` / `derive` / `evidence` の識別子束縛）と、文書の規則（`docs_change`。`tools/lean/tooling/DocsChange` で証明し、`tests/docs_change_mbt.rs` が、この規則と変更全体の経路について `specs/boundary/docs_change_boundary.qnt` を再生）を保持します。
- `xtask`: 読み取り専用 CLI（`inventory` / `shadow` / `trees` / `compare`）とソース・マニフェスト走査（`syntax` / `augment`）。`xtask-domain` にのみ依存し、逆方向の依存は持ちません。

### 必須アーキテクチャ不変条件

Shared セレクタコア（`xtask-domain` の `selection` / `graph` / `derive` / `evidence`）は、Tool 専用ターゲット（`release` / `merge_line`）および `xtask` に依存してはなりません。
Shared セレクタの変更は `"both"`（Product + Tools CI）へルーティングされ、独立した Tool 専用ターゲットのみ `"tools"` へルーティングされます。
この境界は `tools/xtask/xtask-domain/Cargo.toml`（依存ゼロ）と `tools/xtask/xtask-domain/tests/selection_graph_test.rs` のテストで機械的に検証されます。

## Stage 1a 読み取り専用コマンド

- `xtask inventory <rev>`: 指定リビジョンの通常ファイルと read / generate / register 辺を走査し JSON インベントリを出力します。
- `xtask shadow <pull_request|merge_group>`: 標準入力から `git diff --raw --no-abbrev -z --no-renames` を読み取り、選択ルートと必須ジョブを出力します。
- `xtask trees <pull_request|merge_group> <base> <head>`: base / head インベントリと Git 履歴を照合し、欠落辺を補完した上で選択結果を計算します。
- `xtask compare <pull_request|merge_group> <base> <head>`: `trees` の計算結果と候補プロポーザルの一致を検証します。

## Stage 1b 証跡監査コマンド（#821）

- `xtask capture <pull_request|merge_group> <base> <head>`: Git の親コミットと識別子束縛（`event` / `base` / `head` / `source` / `run` / `attempt` / `stage`）を検証し、`skipped` なワークフロージョブ・チェックを除外した上で、実行済みワークフロージョブ、`Run CI / check-lints`（`pull_request`）/ `Run CI / merge-group-preflight`（`merge_group`）の `syn checker` ステップ、`Run CI / merge-group-tests (N)` の全シャードと `Run CI / merge-group-tests-gate`、`Run CI / check-tools (1|2)` / `Run CI / check-tests` の `quint shards domain (#2620)` ステップ、`Run CI / kernel-no-std` 内の 4 本の短い Linux 検査ステップ（`kernel unit tests with the blocking waits (#950)`・`execution host link check (#946)`・`embedded link check (#1013)`・`Count the clones per message with coverage`、`ubuntu-latest` 側の execution-host 義務を含む）、`Run CI / execution-host-link-check`（`macos-15-intel` 側）、`Run CI / itf-cache-verify`、`Run CI / itf-mbt (1|2|3|4)` シャード、`Run CI / quint-pr-checks`、live の Quint マトリックスシャード、独立チェックを正規化証跡行へ変換します（`xtask_domain::audit::normalize`）。
- `xtask audit <pull_request|merge_group> <base> <head>`: base / head インベントリを Git と照合し（ready な `pull_request` では PR 必須ジョブ群、非 docs な `merge_group` では `fast-gates`（`fast-gates-aislop` の成功も要る）・`merge-group-preflight`＋`syn_checker`・`merge-group-tests` の全シャード・`merge-group-tests-gate` を適用）、生のワークフロー・ジョブ・チェック入力を正規化して、必須義務・ステップ結果・execution-host プラットフォームを検証します（`xtask_domain::audit::audit`）。ready な製品 PR では `Run CI / itf-cache-verify` と、`Run CI / itf-mbt` の 4 つのシャードすべてが必須で、live の Quint マトリックスでは代替できません。変更パスが選ぶ場合（`tools_check_domain::should_run_quint_pr_checks`）は `Run CI / quint-pr-checks` も必須です（#3018）。context の `parts` と `shards` は live の Quint マトリックスの数です。#2925 以降の PR のように live のジョブがない実行では、どちらも `0` を渡します。パート数とシャード数は、context が宣言した場合、または live の Quint ジョブが実行された場合に検証します。
- `xtask verify <pull_request|merge_group> <base> <head>`: base / head インベントリを Git と照合し、正規化済み証跡行を検証します（`xtask_domain::evidence::verified`）。`xtask/tests/selection_mbt.rs` が `specs/selection.qnt` と `specs/boundary/fast_gates_halves_boundary.qnt` を `audit` / `capture` / `verify` で再生します。

## Markdown のリンク

- `xtask md-links`: リポジトリのルートで `git ls-files --cached --others --exclude-standard` が列挙する Markdown について、Markdown 記法の相対リンクと画像を検査します（#1124）。生の HTML（`<a href>`・`<img src>`）、コードスパン、コードブロック、スキームのある URI（`https:`・`mailto:`・`ftp:` など）、スキーム相対の `//host`、メールの自動リンク、脚注、同じページ内の `#アンカー` は検査しません。`/` で始まるリンクはリポジトリのルートから解決します。Markdown のシンボリックリンクは、検査対象の追跡中の Markdown を指すときだけ走査を省き、それ以外は `unchecked-symlink` として報告します。列挙したファイルを、削除以外の理由で調べられないときは失敗します。リンクは列挙されたファイルかディレクトリを指す必要があります。`*.ja.md` のページは `foo.ja.md` があればそちらへ張り、英語のページは `*.ja.md` へ張りません。例外は自分の対訳への言語切替リンクだけです。違反は `<file>:<line>: <missing|ja-to-en|en-to-ja>: (<link>) <直し方>` の形で出力し、終了コード 1 で終わります。
- `md-links-domain`: 判定（`verdict`）を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/tooling/MdLinks.lean` で証明し、`xtask/tests/md_links_mbt.rs` が `specs/md_links.qnt` を CLI 経由で再生します。
- `xtask ledger-scala-cases read <file> [--require-heading] [--steps-per-character N]`: Pekko の Scala の原典にある ScalaTest のケースを、台帳の数え方で読みます（#1183）。`lines` の各行の結果をケースにまとめます。`{"headings": [heading, ...], "cases": [[見出しの番号 | null, name], ...], "unreadable": null}` を出力し、見出しは 1 度ずつ出し、見出しの外のケースの番号は `null` です。全部を読めないファイルには `{"headings": null, "cases": null, "unreadable": "<理由>"}` を出力します。理由は、読まない宣言、入れ子の見出し、二度宣言したケース、ケースがないこと、台帳の上限を超える処理、`.scala` でないファイル、`--require-heading` のときの見出しの外のケースです。ケースの本体として読むのは `in {`、`in within(...) {`、`in assertAllStagesStopped {` だけで、`in pending` や `in new Setup {` などほかの形があるファイルは読めないとします。台帳の検査はまだ使いません。
- `xtask ledger-scala-cases lines <file> [--steps-per-character N]`: Pekko の Scala の原典の各行が何を宣言するかを、台帳の読み方で示します（#1183）。読んだ行ごとに、行頭の `}`、見出し（項とキーワード）かケース（名前）か、宣言する束縛、開き閉じる波括弧を出力します。読めない最初の行で止まり、その理由（このパーサが読まない宣言か、上限を超える処理）を出力します。`read` がこの出力をケースにまとめます。
- `xtask ledger-scala-cases declarations <file> [--steps-per-character N]`: Pekko の Scala の原典の各行にある ScalaTest の宣言を、台帳の読み方で数えます（#1183）。先にコメントを除き、文字列リテラルの中身を消し、三重引用符の文字列を置き換えます。`{"lines": [<数> | "exceeded", ...], "unreadable": null}` を出力し、字句解析が位置を決められない三重引用符の文字列があるときは `{"lines": null, "unreadable": "<理由>"}` を出力します。行の走査が行の 1 文字あたり `N` 文字を超えて調べることになるとき、その行は `exceeded` になります。三重引用符の処理がファイルの 1 文字あたり `N` 文字を超えて調べることになるとき、そのファイルは読めないものになります（どちらも `within_bound`）。`N` は指定しなければ台帳の上限の 8 です。再生は上限 1 でも読み、このとき三重引用符の処理は引用符を含むファイルで止まります。ほかの処理は各文字を 1 度だけ読むので、入力によらずファイルの処理量はファイルの長さに比例します。
- `ledger-scala-cases-domain`: 依存ゼロ・I/O なしの `#![no_std]` ライブラリ。読み取り（`read_scala_cases`）とそれがまとめる行ごとの読み取り（`line_verdicts`）、その行とファイルの規則（`line_unread`・`file_outcome`）、字句解析、宣言の走査（`declaration_lines`）とその上限（`StepsPerCharacter`・`within_bound`）、Rust の英数字の分類が Python の `\w` より広い符号位置の表を持ちます。上限は `tools/lean/tooling/LedgerScalaCases.lean` が Aeneas 抽出結果の上で証明し、走査は `tests/ledger_scala_cases_declarations.rs` が試験し、`xtask/tests/ledger_scala_cases_mbt.rs`・`xtask/tests/ledger_scala_cases_lines_mbt.rs`・`xtask/tests/ledger_scala_cases_read_mbt.rs` が `specs/ledger_scala_cases_declarations.qnt`・`specs/ledger_scala_cases_lines.qnt`・`specs/ledger_scala_cases_read.qnt` を CLI 経由で再生します。

## Veil の仕様登録

- `xtask veil check`: `git ls-files --cached --others --exclude-standard` が列挙する `quint-verify/<spec>.json` の `veil` 項目と、`tools/lean-veil/` 直下の証明ファイルを読みます（#1353）。`"veil": {}` は登録の `main` と `invariant` の Veil モデル検査を登録し、`"veil": {"proof": "tools/lean-veil/<Name>.lean", "invariants": [...]}` は証明ファイルのカーネル証明も登録します。`invalid-name` は、登録が Quint に渡す値が名前でない（`main`・`invariant`・`invariants` の各要素は `[A-Za-z_][A-Za-z0-9_]*`、`spec` は `-` で始まらない `.qnt` のパス）ことを表し、`--trust-smt` のようなオプションとして読まれうる値を拒否します。このコマンドは登録を確かめるだけで、Veil の検査は走らせません。検査する登録ごとに `<file>: <model-check|prove>` を出力し、そうでなければ `<file>: <invalid-name|invariants-without-proof|proof-without-invariants|proof-outside-dir|missing-proof|reserved-invariant>` または `<証明ファイル>: unregistered` を標準エラーに出して終了コード 1 で終わります。`scripts/check_fast_gates.sh` が毎回の差分で実行します。
- `xtask veil hourly`: この workflow の run が `main` の毎時の Veil の run（`refs/heads/main` そのものの `schedule` か `workflow_dispatch`）かを、`$GITHUB_OUTPUT` に `veil=true` か `veil=false` で書きます。GitHub の式の `==` は大文字と小文字を区別せず `refs/heads/Main` も通すので、`GITHUB_REF` と `GITHUB_EVENT_NAME` をバイト単位で比べます。判定は `veil-domain::hourly` です。
- `xtask veil run`: `xtask veil check` と同じ登録・未登録証明ファイルの検査を行ったうえで、`tools/lean-veil/lean-toolchain` と `tools/lean-veil/` で実行した `lake --version` が Quint の要求ツールチェーン（`$QUINT_LEAN_DIR/lean-toolchain` または `node_modules/@informalsystems/quint/dist/src/lean/lean-toolchain`）に一致することを確認し、各登録について `./node_modules/.bin/quint verify --backend veil`（`prove` 登録ではさらに `--trust-smt` なしの `--invariants ... --proofs <proof>`）を実行します。Quint に渡す引数は `spec`・`main`・`invariant`・`invariants`・`proof` のみを個別の argv 要素として渡します（#1353）。
- `veil-domain`: 判定（`verdict`）を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/tooling/VeilRegistration.lean` で証明し、`xtask/tests/veil_registration_mbt.rs` が `specs/veil_registration.qnt` を CLI 経由で再生します。
## Wasm の実行

- `xtask wasm deps <artifacts.jsonl> <target>`: `cargo build --message-format=json` が `<target>` 向けに書いた rlib の置き場を、重複なしで出力します。cargo 1.100 は依存の rlib を `deps/` ではなく `build/<package>/<hash>/out/` に置くので、`tools/wasm-registration/replay.sh` はこれを `rustc` の `-L dependency=` に渡します。
- `wasm-deps-domain`: `deps` が並べるファイル（`listed`: `compiler-artifact` の行で、名前が `.rlib` で終わり、パスに target が丸ごとの区切りとして入っているもの）、出力するディレクトリ（`first`: 1つずつ）、並べた結果を通すか（`outcome`）の判定を持つ、`alloc` 以外の外部依存がない `#![no_std]` ライブラリです。`tools/lean/tooling/WasmDeps.lean` で、出力するディレクトリに重複がなく、取りこぼしもないことを含めて証明し、`xtask/tests/wasm_deps_mbt.rs` が `specs/wasm_deps.qnt` を CLI 経由で再生します。
- `xtask wasm check-reports <node.json> <browser.json>`: `tools/wasm-browser-prototype` の Node と headless Chrome の報告が両方とも `ok: true` であり、同じ非空のアーティファクト SHA-256 を持ち、`openTimers: 0` と `pendingPumps: 0` で、各世代の pong / tick 回数が一致することを検査します（#1718）。
- `wasm-report-domain`: 報告比較の純粋な判定（`check_reports`）を持つ、`alloc` 以外の外部依存がない `#![no_std]` ライブラリです。`tools/lean/tooling/WasmReport.lean` で判定の完全性を証明し、`xtask/tests/wasm_report_mbt.rs` が `specs/wasm_report.qnt` を CLI 経由で再生します。

## ベンチマーク結果

- `xtask bench-report [--suite <name>] [--resource-json <path>] <outcome> <criterion-dir> <out-dir>`: 比較ベンチマークの Criterion 出力を、シナリオごとに 1 つの[統計表](../../benchmarks/actor-compare/README.ja.md#統計表)にします。行は実装ごとに 1 行です（#2253）。対象は `--suite` で選びます。既定の `actor-compare` は `benchmarks/actor-compare`、`stream-compare` は [`benchmarks/stream-compare`](../../benchmarks/stream-compare/README.ja.md) です（#3210）。`--resource-json` を渡すと、`resource_compare` が `<path>` に書いたメモリと CPU の結果の表が続きます（#3174）。`<out-dir>/summary.md` と `<out-dir>/results.json` を書き、表を出力し、`$GITHUB_STEP_SUMMARY` に追記します。`<outcome>` はベンチマークのステップの結果です。それが `success` でないとき、ケースに欠落・読めない出力・表にないものがあるとき、またはメモリと CPU の結果が表を埋められないときは、表の代わりに理由を書いて終了コード 1 で終わります。表に出すマシンの名前は `$BENCH_RUNNER` で渡します。
- 判定（`bench_report::judge`・`all_usable`・`report`と、メモリと CPU の結果用の `judge_resource`）は `check-domain` が持ちます。`tools/lean/tooling/BenchReport.lean` が、実行が成功し、かつ全ケースが表の欄を埋められるときだけ表を出すこと、またメモリと CPU の結果は試行数・レート・単位・統計値がそろうときだけ受け付けることを証明します。`tests/bench_report_mbt.rs` が、両方のベンチマークを実際に計測した Criterion 出力の上で `specs/bench_report.qnt` を CLI 経由で再生します。

## ヒープのプロファイル

- `xtask dhat-report [--top <n>] [--frames <n>] <out-dir> <profile.json|dir>...`: [`dhat_compare`](../../benchmarks/actor-compare/README.ja.md#手元でのボトルネック調査dhatsamplyperf-stat) などが書いた dhat のヒープのプロファイル（形式の版は 2）から、割り当ての呼び出しスタックを順位づけします（#3213）。ディレクトリを渡すと、その中の `dhat-heap*.json` を読みます。`<out-dir>/summary.md` と `<out-dir>/results.json` を書き、要約を出力します。要約には、各プロファイルの合計と、割り当てたバイト数の多い呼び出しスタック、終了時に残ったバイト数の多い呼び出しスタックが並びます。`--top`（既定 5）は順位ごとの呼び出しスタックの数、`--frames`（既定 6）はそれぞれに示すフレームの数です。プロファイルでないファイルがあるときは、何も書かずに失敗します。`tests/dhat_report.rs` が、小さなプロファイルで CLI を試験します。

## wasm32 の判定

- `xtask wasm32-check [--plan] [-p <package>...]`: `cargo metadata` の workspace の各メンバー（`-p` / `--package` を渡したときはそのメンバーだけ。未知の名前は失敗）に、feature のモード（`--no-default-features` と default）ごとに、名前の語が示す役割から wasm32 の判定を一つ出します（#1711）。層（`-kernel`、`-port`、`-domain`、`-typed`、`-query`、`-kernel-domain`、`-typed-domain`）は両モードで常に検査対象です。ホストの adaptor（`-adaptor-std`、`-adaptor-tokio`）は両モードで除外します。testkit（語 `testkit` を含む名前）はそのモードの、`fraktor-actor` のような層のない package は default のモードの、`wasm32-unknown-unknown` での通常の依存グラフ（`cargo tree` から読む）が、役割がホストの adaptor であるほかの package に届くとき、それぞれ `host-testkit`・`host-bundle` として除外します。層とホスト除外以外で、adaptor・testkit・bundle の通常の wasm32 依存グラフが推移的に `zstd-sys`（`clang` を要する C `libzstd` のビルド。Wasm 互換の Zstd は #2013 で追跡）に届くときは `native-c` として除外します。名前も feature の名前も、testkit や bundle を除外する理由にしません。出力は `<package> <mode>: check`、`<package> <mode>: excluded <host-adaptor|host-testkit|host-bundle|native-c> [(<詳細>)]`（詳細はグラフが届くホストの adaptor と、そこにある `getrandom`・`mio`・`zstd-sys`）、または知られた形にない名前について標準エラーへの `<package> <mode>: unclassified` で、その場合は失敗します。metadata の欠落、どの package にも合わない member、member のない workspace も失敗します。`--plan` を付けないときは、判定が `check` の各組に対して `cargo check -j2 --locked --target wasm32-unknown-unknown` を実行し、失敗した組の名前とモードを標準エラーに出して失敗します。`--plan` は判定だけを表示し、コンパイルはしません。
- `wasm32-check-domain`: 判定（`verdict`）、名前の役割（`role`）、原因（`cause`）を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/tooling/Wasm32Check.lean` で判定と原因、名前のすべての形の役割（`classify_role`）を証明し、`xtask/tests/wasm32_check_mbt.rs` が `specs/wasm32_check.qnt` を CLI 経由で再生します。単体試験は CI の workflow replay のパッケージが流す `tests/wasm32_check_domain.rs` にあります。名前を `classify_role` に渡す語に分ける `name_shape` は Lean の抽出の外にあり、単体試験と再生で覆います（#1824）。
## 仕様の種別

- `xtask spec-kind <root> [--list] [--check-layout] | --proof-part <spec>`: `crates/` の下のすべての `.qnt` と `tools/*/specs/**/*.qnt` について、`// spec-kind: interface | boundary | impl` 行を検査し（#1191）、`crates/` の仕様が利用者に見えることと内部のことを分けているか（#2745）と、所有クレートの `specs/{interface,boundary,impl}/` 配置・命名規約（#2782）を調べます。`interface` の仕様には公開の API を通した正の再生が要り、`boundary` の仕様は契約を述べ、`impl` の仕様は契約に結びます。`quint-verify/` の `proof_part_of` で宣言する証明の部分は、親を通して契約に結びます（#3212）。既存負債は `docs/verification/spec-separation.lock` と `docs/verification/spec-layout.lock` で管理し、各行は stderr に警告を出し GitHub Actions ではサマリー `::warning` を出します。どちらの lockfile も増やせません。`--list` は仕様ごとの種別と指摘、再生ごとのホストを表示します。`--proof-part <spec>` は、その仕様 1 つについて `proof-part` か `ordinary` だけを表示し、規則を破る証明の部分ではエラーで終わります。`scripts/quint-check-specs.sh` が、`run` のない仕様を認めるかどうかをこれで決めます。詳細は [docs/design/spec-kind.ja.md](../../docs/design/spec-kind.ja.md) を参照してください。
- `spec-kind-domain`: 判定を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/tooling/SpecKind.lean` で証明し、`// spec-version:` の規則（`version`）は `tools/lean/tooling/SpecKind/Version.lean` で、`CAUTION` の注記の規則（`caution`）は `tools/lean/tooling/SpecKind/Caution.lean` で、証明の部分の規則（`proof_part`）は `tools/lean/tooling/SpecKind/ProofPart.lean` で証明します。`tests/spec_kind_mbt.rs` が `specs/spec_kind.qnt` を、`tests/spec_separation_mbt.rs` が `specs/spec_separation.qnt` を、どちらも CLI 経由で再生します。
- `xtask qnt-spec-lint [--path <file> | <root>]`: git が追跡しているか、これから加えうるすべての `.qnt` の書き方を検査します（#3000）。仕様は `// spec-version: 0.2.x` を宣言し、その版の規則に従います。宣言なしか `0.1.x` の仕様は、`docs/verification/spec-version-legacy.lock` に行があるときだけ通ります。この一覧は増やせません。変更せずに移す仕様は、行も `<新しいパス>  # moved from <古いパス>` として移します。実行のたびに、行ごとの警告を stderr に出し、`::warning` の注釈も出します。`interface` の仕様の `CAUTION` と、`docs/pekko-differences/` の残す違いも、両方向に突き合わせます（#3014）。まだない注記は `docs/verification/spec-caution.lock` に並べます。正しい証明の部分（`proof_part_of`、#3212）には、自分の状態レコードもシナリオも要りません。両方のコマンドを `tests/proof_part.rs` で試験し、`tests/proof_part_mbt.rs` が `specs/boundary/proof_part_boundary.qnt` を両方に対して再生します。違反は `file:line: error[qnt-spec-lint/<rule>]` の形で示します。CLI は `tests/qnt_spec_lint.rs` で試験し、版の規則は `tests/qnt_spec_lint_version_mbt.rs` が `specs/boundary/qnt_spec_lint_version_boundary.qnt` に対して再生します。詳細は[規則とひな形](../../docs/design/spec-kind.ja.md#9-仕様の書き方-spec-version-020-と-xtask-qnt-spec-lint3000)を参照してください。

## xtask の試験対象

- `xtask xtask-tests [--root DIR]`: `tools/` を走査して `Cargo.toml` を探し、`tests` という名前のディレクトリ（fixture などの試験の入力）か `target` の下にあるものを外し、残りを `cargo metadata` で読みます。見つかった workspace の全 member の `lib`・`bin`・`test` の対象（`[lib] test = false` を除く）ごとに `<package>	<kind>	<target>	<named|root|elsewhere|unrun>` を出力します（#1805, #1920）。数えるのは、必須 job（`check-tests`/`check`・`check-loom`・`check-lints`・`check-lints-build`・`check-tools`・`no-std-reentry`・`kernel-no-std`）の段のうち、単純な台本として読めるものだけです。読める段とは、key が `name`・`id`・`run` だけで、workflow と job が既知の環境変数の名前しか設定せず、各行が注釈、`set -e`・`set -eo pipefail`・`set -euo pipefail`、または引用の外にシェルの構文を持たない `cargo` の1コマンド（その段自身の `mbt_test_selection.py run` の包みと、確認済みの `PATH="$PWD/node_modules/.bin:$PATH"` または `RUSTFLAGS="--cfg loom"` の前置は可）である段です。`if:` を持つ段や、`set +e`・`exit`・`if` の塊・heredoc・その他の `RUSTFLAGS=` の前置を含む段は、何も走らせないものとして扱い、`not-read	<step>` と出力します。`cargo test` の各行は、実際に走らせる対象の集合に解きます。読むのは、別の語として値を取る `-j`・`--locked`・`--release`・`--no-default-features`・`--features`・`--workspace`・見つかった workspace の `--manifest-path`・`-p`・`--lib`・`--bin`・`--test`、および末尾の `-- --test-threads=1` だけです。`-p` も `--workspace` も無い行は workspace の既定の member を走らせるものとし、`required-features` を持つ対象は `cargo test` では数えず、`test = false` の対象は名指しされたときだけ数えます。`named` は解いた行が走らせること、`root` は同じファイルを持つ根パッケージの `[[test]]` を走らせること、`elsewhere` は `workflows-domain` の `XTASK_TESTS_ELSEWHERE` がその対象に挙げる命令がそのファイルにあるか、確認済みの `kernel-no-std`・`execution-host-link-check` job の段がリンク検証の `lib`・`bin` 対象に対して `check.py` を走らせることを表します。`unrun` の対象ごとに標準エラーへ `<package> <kind> target <target> runs in no required step: ...` を出力し、終了コード 1 で終わります。`Workflow replays` の `xtask tool-replays` の行は、ルートパッケージの `cargo test` 全体として数えます。全シャードを合わせるとその全体が流れるためで、計画の matrix の下にあるときだけ数えます。`Workflow replays` 段と `scripts/check_pr.sh` が実行します。
- 判定（`xtask_test_run`）は `workflows-domain` が持ちます。`tools/lean/tooling/XtaskTestsPolicy.lean` が証明し、`xtask/tests/xtask_tests_mbt.rs` が CLI を通して `specs/xtask_tests.qnt` を再生します。

## ドメインプリミティブ台帳

- `xtask domain-primitives check`: `git ls-files --cached --others --exclude-standard` で `ledger/domain-primitives/` 直下の `.json` を読み込み、台帳が空でないこと、プリミティブ名に重複がないこと、メタデータが妥当であること、各エントリが指す Rust 型（`rust.file`・`rust.type`）・非 `private` の Lean 述語（`lean_predicate.file`・`lean_predicate.symbol`）・非 `private` の Lean 対応定理（`correspondence_theorem.file`・`correspondence_theorem.symbol`）が追跡中のファイルに実在すること、さらに対応定理が `tools/lean/targets/*.json` の `Lean Verify` ビルド対象ターゲットに属し追跡中の `axioms_file` で `#print axioms` 監査されていることを検査します（#1375, #1379）。正常なエントリは標準出力に `<file>: valid` を出し、不正なエントリは標準エラーに `<file>: <invalid-metadata|missing-rust-file|missing-rust-type|missing-predicate-file|missing-predicate|missing-theorem-file|missing-theorem|missing-theorem-target|missing-theorem-axiom-audit>`（または `duplicate-name`・`empty-catalogue`）を出して終了コード 1 で終わります。`scripts/check_fast_gates.sh` が毎回の差分で実行します。
- `domain-primitives-domain`: 判定（`verdict`・`catalogue_verdict`）と識別子ヘルパーを持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/tooling/DomainPrimitives.lean` で証明し、`tests/domain_primitives_domain.rs` で網羅試験を行い、`xtask/tests/domain_primitives_mbt.rs` が `specs/domain_primitives.qnt` を CLI 経由で再生します。

## Lean の証明の置き場所

- `xtask lean-layout`: `tools/lean/targets/*.json`、`tools/lean/lakefile.lean`、`git ls-files --cached --others --exclude-standard` が返すファイル名を読みます。区分のディレクトリの外にある対象、区分が無い・未知・混在・二重宣言の対象、どの対象にも属さない `.lean` ファイル、複数の対象に属する `.lean` ファイルを 1 行ずつ出力し、終了コード 1 で終わります。対象のファイルが 1 つも無い場合も失敗します（#2224）。`scripts/check_fast_gates.sh` が毎回の差分で実行します。
- 判定は `check-domain::lean_layout` が持ちます。`tools/lean/tooling/LeanLayout.lean` が証明し、`tests/lean_layout_mbt.rs` が `specs/lean_layout.qnt` のすべての場合を再生します。

## Lean の `omega` の上限

- `xtask lean-omega [--root DIR] [--baseline FILE] [PATH...]`: `PATH...`（省略時は `tools/lean`）の `.lean` ファイルで、コメントとリテラルの外にある修飾なしの `omega` を数えます。`.lake` と `.aeneas` は読みません。ファイルごとの上限は `scripts/lean-omega-baseline.json` で決まり、記載のないファイルの上限は 0 です。上限を超えた箇所を 1 行ずつ出力し、終了コード 1 で終わります。パスが存在しない場合や上限のファイルが不正な場合は終了コード 2 です（#199, #2164）。`scripts/check_fast_gates.sh` の `hygiene` ゲートで実行され、`xtask lean-lint` も対象のファイルに対して実行します。
- ファイルの `omega` が上限を超えるかどうかと、許される個数は、`check-domain::lean_omega` が判定します。この判定は、すべての個数と上限について `tools/lean/tooling/LeanOmega.lean` で証明しています。本文から名前を探す処理、上限のファイルを読む処理、許された個数を飛ばす処理、メッセージは、証明ではなくテストで確かめます。

## Lean の対象の登録

- `xtask lean-targets [--root DIR]`: `tools/lean/targets/` のファイルが、リポジトリのほかの部分と食い違っていないかを調べます（#2142, #2426, #2164）。各ファイルは既知のキーと読めるリストだけを持ち、`depends_on` はほかの対象を指し、挙げたパス・ルートモジュール・生成ファイル・`extract` のキーが実在しなければなりません。`tools/lean/lakefile.lean` は対象のライブラリを宣言せず、廃止した `tools/lean/targets.json` も置けません。ほかの対象のモジュールを import する Lean ファイルがあれば、その対象を `depends_on` に書く必要があります。`.github/workflows/lean-verify.yml` は、すべてのプルリクエストとマージグループで動き、各ジョブが決められた手順を実行しなければなりません。食い違いを 1 行ずつ出力し、終了コード 1 で終わります。引数が不正な場合は終了コード 2 です。`scripts/check_fast_gates.sh` が毎回の差分で実行し、`xtask lean-lint` も実行します。
- 判定は `check-domain::lean_targets` が持ちます。対象のファイル、パス、`extract`、import、ワークフローの判定は、すべての入力について `tools/lean/tooling/LeanTargets.lean` で証明しています。本文からライブラリと import を探す処理、`src_dir` を解決する処理、ファイルを読む処理、メッセージは、証明ではなくテストで確かめます。
- `xtask lean-kernel-targets [--root DIR] [--base REF | --no-base]`: Rust の抽出元が `crates/*/kernel` にある新しい Lean の対象を防ぎます（#3844, #2164）。対象ごとに、kernel crate の中にある抽出元を集めます。見るのは、`rust_paths`（グロブは kernel のファイルに一致すれば数えます）、`extract.crate_dir`、`extract.cargo_args` のパッケージと `--manifest-path` です。抽出元はどれも、理由を付けた例外か移行の負債として `scripts/lean-kernel-targets-baseline.json` に載っていなければなりません。一覧に無い抽出元、対象がもう名指ししない抽出元、基準コミットの負債に無かった抽出元があれば、終了コード 1 で終わります。負債に新しく載せられるのは、内容が同じままの改名か、crate ごと移動したファイルだけです。負債の行ごとに `warning[lean-kernel-target]`、新しい例外に `warning[new-lean-kernel-exception]`、負債が空になると `warning[empty-lean-kernel-debt]` を出し、GitHub Actions ではアノテーションにもなります。`--base` を省くと、`mbt-replay-policy` と同じ基準コミットを使います。`--no-base` はこの比較を省きます。引数が不正な場合は終了コード 2 です。`scripts/check_fast_gates.sh` の `hygiene` ゲートで実行します。
- 判定は `check-domain::lean_kernel_targets` が持ちます。パスが kernel crate に入る位置、失敗にする抽出元と行、改名とみなす条件は、すべての入力について `tools/lean/tooling/LeanKernelTargets.lean` で証明しています。すべての抽出元が判定を通れば、負債の抽出元の数が基準コミットより増えないことも証明しています。パスを分ける処理、Cargo の引数を読む処理、改名したファイルを対にする処理、ファイルを読む処理、メッセージは、証明ではなくテストで確かめます。
- `xtask typed-actor-context-tests [--root DIR]`: typed の `ActorContext` の公開メソッドごとに、実際の系を動かす `ActorTestKit` の統合試験があることを検査します（#2039, #2164）。メソッドは `crates/actor-typed/kernel/src/context/actor_context.rs` から読みます。対象は、トレイトのメソッドと `dyn ActorContext` の `pub fn` です。その `pub fn` が `self` に対して呼ぶトレイトのメソッドは除きます。続いて、`crates/actor-testkit-typed/bundle/tests/<名前>.rs` のうち、マニフェストの `[[test]]` か、`tests/integration.rs` の字下げしていない `mod <名前>;` の行に名前があるファイルを読みます。`mod` の行は、`tests/integration.rs` 自体が `[[test]]` に登録され、そのコードに `cfg` で始まる語がないときだけ有効です。`ctx.<メソッド>(` のような呼び出しは、同じ `#[test]` の本体に `ActorTestKit::` があり、`BehaviorTestKit` がないときに数えます。補助関数の中、無視される試験、`cfg` で始まる語がコードにあるファイル、それ以外のファイルの呼び出しは数えません。`cfg` を評価せず、関数もモジュールもたどらないので、キットと呼び出しは 1 つの試験の中に書きます。試験の無いメソッドごとに 1 行を出し、終了コード 1 で終わります。引数が不正な場合と、ファイルを読めない場合は終了コード 2 です。`scripts/check_fast_gates.sh` の `hygiene` ゲートで実行します。
- 判定は `check-domain::typed_actor_context_tests` が持ちます。数える試験と、検査が通る条件は、すべての入力について `tools/lean/tooling/TypedActorContextTests.lean` で証明しています。名前のあるファイル・メソッド・試験をテキストから見つける処理、ファイルの読み込み、メッセージは、証明ではなくテストで確かめています。

## マージグループのテストの分割

- `xtask merge-group-split`: `merge-group-tests` の全シャードの合計が、`cargo test --workspace` の組み立てとちょうど同じかを調べます（#2177）。マージグループが使えるシャード数 2、4、8、16 のそれぞれについて調べます。`check-tests-workspace` も同じ分け方を使います。Cargo に聞く unit graph は、いまの組み立て、全ライブラリの単体テスト、ライブラリと例、各シャードの分です。コンパイルはしません。unit ごとに package、target、mode、platform、profile、features、依存先を比べます。欠けた unit や余った unit がある場合、2 つのシャードが同じテスト実行ファイルを作る場合、テストが binary・benchmark・example の中にある場合、テストが 1 つも無い場合は、種類ごとに最大 20 個の名前を出して終了コード 1 で終わります。`scripts/check_fast_gates.sh` が毎回の差分で実行します。
- `xtask check-run --merge-group-shard <K/N> --scope-mode <full|selected> --packages <list>`: N シャードのうち K 番目を実行します。N は 2、4、8、16 のどれかです。この N について同じ検査をしてから自分の分を組み立て（シャード 1 は単体テストの付かないライブラリと例も）、`cargo nextest list` が見つけた実行ファイルを unit graph と比べ、全部を流します。`selected` が絞るのは流す範囲だけで、組み立ては絞りません。検査に落ちたらジョブを失敗させます。全テストの一部だけを流す方式へは戻しません。ほかのシャードは一緒に戻らないので、どこでも流れないテストが出るためです。
- `merge-group-tests` のシャード数は、リポジトリ変数 `MERGE_GROUP_TEST_SHARDS` で決めます。変数が無ければ 4 です。変更は次のマージグループから効き、PR は要りません。ジョブ `pr-ci-jobs` が変数を読み、`2`・`4`・`8`・`16` のほかの値なら失敗し、マトリックスとシャード数をほかのジョブへ渡します。ジョブ `merge-group-tests-gate` が `success` を出すのは、全シャードが成功し、マトリックスが 1 からその数までのシャードをちょうど持つときだけです。どれかのシャードが失敗、キャンセル、スキップのどれかになると、このジョブは動かず、結果は空のままで、`Fraktor CI Gate` が失敗します。シャードを増やすと、使うランナーも増えます。マージグループ 1 つが `fraktor-mq` で動かすジョブは、シャードごとに 1 つと、`fast-gates`・`fast-gates-aislop`・`merge-group-preflight` の 3 つです。
- `xtask check-run --workspace-shard <K>/<N> --shard-report <path> --shard-inventory <path>`: PR CI の `check-tests-workspace` の 1 シャードです。`N` は 1・2・4・8・16 のどれかです。`N` シャードについて同じ検査をして自分の部分を組み立て、Cargo と `cargo nextest list` が挙げた実行ファイルを unit graph と比べ、その部分の全テストを `--no-fail-fast` で流します。1 シャードなら分けるものが無いので、workspace 全体を組み立てます。全テストが通ったシャードだけが 2 つのファイルを書きます。通ったテストの報告と、その部分の実行ファイルとテストの一覧です。
- `xtask check-inventory --merge-shards <dest> <artifacts> <N>`: `check` で `N` シャードの一覧を合わせます。シャードごとに `<artifacts>/check-tests-shard-<K>/cargo-inventory-<K>.json` を読みます。Cargo に unit graph をもう一度聞き、コンパイルはしません。どのシャードも、いまの commit で自分の部分をちょうど挙げたときだけ、workspace 全体の一覧を書きます。違えば `shard inventories: Absent`・`Unplanned`・`Missing` のどれかと、シャードと target の名前を出して終了コード 1 で終わります。続く `xtask check-run --merge-shards --inventory <一覧> <dest> <artifacts> <N>` は、その一覧の全テストが通ったことを確かめ、`scripts/mbt_test_selection.py` が読むテストの一覧を書きます。
- 割り当ては target 名で決まるので、新しいクレートやテストの登録は要りません。シャード 1 はライブラリの単体テストと、名前の SHA-256 の先頭 1 バイトが小さいテストを受け持ちます。残りの名前は、名前を受け持つほかのシャードが、そのバイトで分け合います。シャード 2 は、ライブラリが `test = false` の package が使うテスト名も全部受け持ちます。シャード 1 はその package を `--exclude` で外します。Cargo の `--lib` は、いまどのジョブも作っていない単体テストまで組み立てるためです。
- `integration` は 7 つの package にあるテスト target の名前で、テスト時間の約 3 分の 2 を占めます。2 シャードではシャード 2 で流します。それより多いときは、末尾のシャード（4 シャードでは 2 つ、8 と 16 では 4 つ）が `integration` だけを、package ごとに分けて受け持ちます。package の割り当ては `xtask/src/merge_group_split.rs` の `INTEGRATION_SLOTS` にあり、行の無い package は名前のハッシュで決まります。`fraktor-examples` と `fraktor-stream` は同じスロットのままにします。例が `fraktor-stream` の features を有効にするので、離すと Cargo が別の unit を組み立てるためです。
- 1 つのシャードだけが大幅に長くなったら、`INTEGRATION_SLOTS` を直します。または、`check-domain/src/merge_group_split.rs` の `layout` を、`specs/merge_group_split.qnt` と `tools/lean/tooling/MergeGroupSplit/Spec.lean` と一緒に直します。どちらも変わるのは時間の配分だけで、流すテストは変わりません。`fraktor-examples` の `integration` は 1 つの実行ファイルなので、16 シャードにしても 8 シャードより早くは終わりません。
- `--unit-graph` は未安定の機能で、固定した toolchain では `RUSTC_BOOTSTRAP=1` を付けると使えます。この変数を渡すのは unit graph を出力するプロセスだけで、target directory も使い捨てにします。組み立てとテストには渡りません。安定した命令では代わりになりません。`cargo metadata` は選び方ごとの features を答えず、`cargo test --no-run --message-format=json` は組み立てた後に、自分のシャードの分しか答えません。`rust-toolchain.toml` の toolchain を上げてオプションや形式（`version` が 1 以外）が変わった場合は、上げた PR の fast gates でこの検査が落ちます。
- 落ちたときは、unit の名前が出ている最初の行を見て直します。
  - `unsupported: <package> <name> (bin, test)`: Cargo は、テストの無い binary も既定でテスト実行ファイルとして組み立てます。`[[bin]]` に `test = false` を書き、テストはライブラリか `tests/` へ移します。example と benchmark では `test = true` を外します。
  - 同じ target が違う `features` で `extra` と `missing` に出る: その feature を有効にしているのが、シャード 1 が外す package（ライブラリが `test = false`）だけです。シャード 1 が組み立てる package でも有効にするか、そのライブラリの `test = false` を外します。
  - `extra: <package> <name> (lib, build)`: `doctest = false` を書いたライブラリに、自分の単体テストのほかの使い手がありません。この場合の `cargo test` は、単体テストの付かないライブラリを組み立てません。`doctest = false` を外します。
  - `extra: <package> <name> (cdylib, build)`、または `staticlib` か `dylib`: `crate-type` がこの 3 種類だけで使い手の無いライブラリも、同じ形で落ちます。Cargo が doctest のために組み立てることが無いためです。`crate-type` に `rlib` を足します。
  - `extra: <package> <name> (proc-macro, build)`（`missing` や、使い手の `extra` も一緒に出ます）: この分割は、workspace の中の手続きマクロに対応していません。今は 1 つもありません。Cargo は手続きマクロを、使い手のために作るときはデバッグ情報なしで、シャード 1 が名指しで作るときはデバッグ情報ありで組み立てます。CI と手元で `CARGO_PROFILE_TEST_DEBUG` が違うので、`Cargo.toml` の設定では直せません。最初の 1 つを足す PR で、シャード 1 がライブラリを組み立てる方法（`xtask/src/merge_group_split.rs` の `EXAMPLES`）を直します。
- 判定と突き合わせは `check-domain::merge_group_split` が持ちます。`tools/lean/tooling/MergeGroupSplit.lean` が証明するのは `ShardCount::of`・`Shard::of`・`place`・`split_verdict`・`inventory_verdict` です。4 通りのシャード数のそれぞれで、対応しているテスト実行ファイルは 1 から N までのちょうど 1 つのシャードで流れ、全シャードを合わせると全部になり、1 つでも欠けると足りなくなります。突き合わせ（欠け・余り・重なり、挙がった実行ファイルと予定の比較）と target の選び方は、証明ではなく試験で確かめます。
- マージグループのテストの分割は、次の試験で確かめます。
  - `tests/merge_group_split_mbt.rs` は、本物の `place`・突き合わせ・`split_verdict` を使って `specs/merge_group_split.qnt` を再生します。ジョブの進み方とゲートは、この試験の中のモデルです。
  - `tests/merge_group_shards_mbt.rs` は、`ci.yml` と `main-pr-ci.yml` のステップのスクリプトを使って `specs/boundary/merge_group_shards_boundary.qnt` を再生します。変数の値、マトリックス、失敗・キャンセル・スキップしたシャードや消えたシャード、`merge-group-tests-gate`、`Fraktor CI Gate` を通します。マトリックスとジョブの条件を GitHub がどう扱うかは、この試験の中のモデルです。
  - `tests/merge_group_split_cli.rs` は、検査に落ちた本物の命令が何も組み立てないことを確かめます。`xtask/src/merge_group_split_test.rs` は、小さな workspace の分割を既知の壊し方で 1 つずつ壊し、本物の Cargo で確かめます。
  - `tests/shard_inventory_mbt.rs` は、本物の `check-inventory --merge-shards` で `specs/boundary/shard_inventory_boundary.qnt` を再生します。`tests/workspace_shard_cli.rs` は、小さな workspace と nextest の代役で、各シャード、一覧の結合、`scripts/mbt_test_selection.py` を通しで流します。

## Quint MBT のシャード

- `xtask matrix-plan --github-output <file>`: `ci.yml` の `check-tests-workspace`・`check-tools`・`itf-mbt` のシャード数を決めます。ジョブ `matrix-plan` が実行し、各ジョブの matrix がその出力を読みます。
  - リポジトリ変数 `CHECK_TESTS_WORKSPACE_SHARDS`・`CHECK_TOOLS_SHARDS`・`ITF_MBT_SHARDS` で、シャード数を `1`・`2`・`4`・`8`・`16` のどれかに指定できます。ほかの値ならジョブ `matrix-plan` が失敗し、シャードは 1 つも始まりません。変更は次の実行から効き、PR は要りません。
  - 変数が無いか空なら、測った重みから数を決めます。1 シャードの仕事が 540 秒以下（いちばん重い部分がそれより長ければ、その時間以下）になる、最小の 2 のべき乗です。Ready の PR 4 つが `fraktor-pr` の 38 台のランナーを分け合うので、8 を超えません。いまは `itf-mbt` が 8 シャード、ほかの 2 つが 4 シャードで、Ready の PR 1 つが合わせて 16 台を使います。
  - 重みは `xtask/src/matrix_plan/workspace_tests.rs`・`xtask/src/matrix_plan/tool_tests.rs`・`xtask/src/replay_pool/plan.rs` にあります。workspace のテスト target と登録済みの再生を数えるので、新しいテストの登録は要りません。部分の重みは、ビルドの時間とテストのプールの時間の和です。プールは、いちばん長いテストより先には終わりません。シャードの終わる時刻が重みの示す時刻より数分以上遅れるようになったら、測り直します。いま `itf-mbt` でいちばん長くかかるのはカーネルのソースです。402 秒かかるテストが 1 つあるので、シャードを増やしてもそのシャードは早く終わりません。
  - `check-tools` の仕事は、各ステップと、ステップ `Workflow replays` が流す `tools/xtask` ルートパッケージの各テスト target に分かれます。シャードの分の target は `xtask tool-replays` が流します。一覧は `cargo metadata` から取るので、そこに新しいテストを足しても登録は要りません。2 秒以上かかる target は `xtask/src/matrix_plan/tool_tests.rs` に時間を書き、ほかは 1 秒と数えます。長い target を書き忘れると、そのシャードが計画より遅くなりますが、テストは漏れません。
  - `check-tools` のこれらの部分と `itf-mbt` の crate グループは、重みでシャードに割り当てます。残りのうちいちばん重いものを、仕事がいちばん少ないシャードに渡します。`check-tests-workspace` のテスト実行ファイルは、代わりに `check-domain::merge_group_split::place` で割り当てます。Cargo がテスト target を、全 package に共通の名前で選ぶためです。
  - ジョブ `check-tools-gate`・`itf-mbt-gate` と、`check` の手順 `Require every check-tests-workspace shard` が成功するのは、matrix が成功し、1 から計画の数までのシャードをちょうど持っていたときだけです。後ろのジョブは、matrix だけでなくその判定を読みます。
  - 判定は `check-domain::matrix_plan` にあります。`tools/lean/tooling/MatrixPlan/Proofs.lean` が全入力について証明し、`tests/matrix_plan_mbt.rs` が本物のコマンドと `ci.yml` のゲートのステップで `specs/boundary/matrix_plan_boundary.qnt` を再生します。`tests/part_weight_mbt.rs` は、部分の重みについて `specs/boundary/part_weight_boundary.qnt` を再生します。`tests/check_tools_receipts_mbt.rs` は `specs/boundary/check_tools_receipts_boundary.qnt` を再生します。`check-tools` のステップや `Workflow replays` のテスト target がどのシャードでも動かなかった実行を、`check` が拒むことを確かめます。計画が揃っているか、シャードが受領証を残すか、`check` が受領証を受け入れるかは `tools-check-domain::receipts` が決め、`tools/lean/tooling/ToolsCheck.lean` があらゆる計画について証明します。
- `xtask tool-replays --shard <K>/<N>`: `tools/xtask` ルートパッケージのテスト target のうち、`check-tools` の `N` シャードのシャード `K` に計画が割り当てたものを流し、流した target をステップの出力 `parts` に書きます。シャードの受領証（receipt）は `parts` を実行の計画と比べるので、target を漏らしたシャードは受領証を残しません。
- `xtask tool-replays --shard <K>/<N> --check-selection`: 記録した一覧が、そのシャードの登録済みの再生をすべて選んでいるかを `scripts/mbt_test_selection.py` で調べます。
- `xtask replay-pool`: `quint` ジョブの MBT 部分のうち 1 シャード（`QUINT_SHARDS` 個のうちの `QUINT_SHARD`）を流します（#2164）。シャードの suite を順に組み立て、それぞれのテスト一覧を `$RUNNER_TEMP/mbt-test-lists` に書いてから、全部のテストを 1 つのプールで、テストごとに別のプロセスで流します。同時に動くプロセスは、ジョブが使える CPU の数までです。組み立てに失敗したら、そのシャードはすぐに止まります。テストが失敗しても残りは最後まで流し、最初に失敗したテストの終了コードで終わります。
- `xtask replay-pool --shard <K>/<N>`: `itf-cache/` のトレースを再生する `itf-mbt` ジョブの `N` シャードのうちシャード `K` を、同じやり方で流します（#3430）。crate グループは 16 より少ないので、16 シャードではスイートの無いシャードができます。そのシャードは計画だけを記録します。`xtask mbt-trace-evidence` は、登録済みのすべての再生をその計画がほかのシャードに割り当てているときだけ、証拠なしで合格にします。
- `xtask replay-pool [--shard <K>/<N>] --check-selection`: 記録した一覧が、そのシャードの登録済みの再生をすべて選んでいるかを `scripts/mbt_test_selection.py` で調べます。
- suite とシャードの割り当ては `xtask/src/replay_pool/suites.rs` の表にあります。`quint` ジョブでは、同じ package は 1 つのシャードに置き、actor kernel のテストだけは全シャードに分けます。`itf-mbt` ジョブは、crate のグループで分けます。各グループをどのシャードに渡すかは、`xtask matrix-plan` と同じ計画で決まります。キャッシュと登録済みの再生が 1 対 1 で対応することは、並行して動く `itf-cache-verify` ジョブが確かめます。登録済みの再生を流す suite が無い場合や 2 つある場合、流すシャードと検査するシャードが違う場合は、`xtask/src/replay_pool_test.rs` が落ちます。新しいテスト target に `quint` の再生を足すときは、この表にも足します。その行にはグループを書きます。新しいグループには、測った時間も `xtask/src/replay_pool/plan.rs` に書きます。書かないとコンパイルが通りません。
- シャードが suite を流すかどうかは、計画か表が決めたシャードから `check-domain::replay_shards` が決めます。`tools/lean/tooling/ReplayShards.lean` は、すべてのシャード数について、次の 2 つを証明します。matrix の 1 つのシャードに割り当てた suite は、ちょうどそのシャードで流れること、検査が再生を探すシャードと流すシャードが同じであることです。表そのものは、証明ではなく試験で確かめます。

## リトライ・バックオフ

- `xtask retry-backoff plan --initial-ms N --max-ms N --multiplier N --max-attempts N --attempt N [--max-total-ms N] [--waited-ms N] [--remaining-ms N]`: 共通の有界指数バックオフスケジュールを 1 ステップ評価し、`wait=<ms>` または `stop` を出力します（#2090）。
- `retry-backoff-domain`: `BackoffPolicy`・`BackoffSchedule`・`clamp_delay`・`cap_to_remaining`・`next_step_delay`・`delay_for_attempt`・`plan_step_wait`・`plan_wait` を持つ外部依存ゼロの `#![no_std]` ライブラリです。`tools/xtask` 内の利用箇所（`pr-readiness-domain`・`pr-readiness`・`lean-lock`・`draft-ready`・`heavy-due`・`quint-net`）はバックオフ計算をここへ委譲します。`tools/lean/tooling/RetryBackoff.lean` が Aeneas 抽出結果の上で上限・単調性・下限・上限未満での厳密倍増・予算上限を証明し、`tests/retry_backoff_domain.rs` が境界試験を行い、`xtask/tests/retry_backoff_mbt.rs` が `specs/retry_backoff.qnt`（および負の対照ミュータント）を CLI 経由で再生します。

## 公開 API の検証カバレッジ

- `xtask public-api-coverage [--root DIR] [--inventory]`: `tools/syn-check` の `pub_api_list` から得た Rust 公開 API 一覧と `docs/verification/public-api-coverage.tsv`・`docs/verification/public-api-evidence.json` を照合し、`.qnt`・`.rs`・`.lean`・再生定義の読み込みをパスごとにメモ化したうえで、重複を除いたすべての MBT 登録を 1 回のインプロセス `trace-read` バッチで検証し、プロファイルごとの失敗帰属をそのまま報告します（#1909, #1741）。`scripts/check_fast_gates.sh` の `public-api` ゲートで実行されます。
- `public-api-coverage-domain`: 除外・プロファイル形状検証、一覧と台帳の判定分類、MBT バッチ重複排除計画、バッチ対個別参照の判定集約、ベースラインスナップショット検証、全体ゲート判定を持つ外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/tooling/PublicApiCoverage.lean` が Aeneas 抽出結果の上で不変条件を証明し、`xtask/tests/public_api_coverage.rs` が CLI の互換試験を行い、`xtask/tests/public_api_coverage_mbt.rs` が `specs/public_api_coverage.qnt`（および負の対照ミュータント）を CLI 経由で再生します。
## Quint モデルのカバレッジ

- `xtask qnt-coverage [--json] [--path <spec-or-dir>] [root]`: `.qnt` 仕様が宣言する状態の変種とアクションのうち、`itf-cache/` のキャッシュ済みトレースに一度も現れないものを、仕様・クレート・ワークスペースごとに報告します（#3006）。`quint` も Apalache も実行しません。ゲートではないため、数値にかかわらず 0 で終わり、キャッシュを読めないときだけ 1 で終わります。
- 状態の変種は、状態変数が保持しうる直和型の変種です。アクションは `lastAction`（または `action`・`lastEvent`・`event`）の型の変種です。そのような変数がない仕様では、`any { .. }` が並べるアクションを `mbt::actionTaken` と比べます（JSON の `action_source`）。数え方は Quint 0.35.0 に従います。並びの最初のアクションが名前を決め、その後に `any { .. }` があれば、選ばれた選択肢の名前に置き換わります。インポートした変数は、トレースに現れたときだけ数えます。トレースのない仕様には割合を出さず、合計にも含めません。
- ミュータントのトレースは除きます。マニフェストに区別の欄がないため、ID・`main`・`init`・`step`・`test` のいずれかに `bug`・`mutant`・`broken` が 1 語として含まれるものをミュータントとみなします。別の名前のミュータントは正しいトレースとして数えます。ミュータントでしか到達しない変種は、自身の名前にこれらの語がない限り未到達として表示されます。
- 型は、宣言したモジュールで区別します。同じ名前の型が 2 つあれば別々に数え、報告では型の前にモジュール名を付けます（`rules::Phase::Open`）。アクションは名前だけで示し、2 つのアクション型が同じ名前を持つときは型を前に付けます（`rules::Action::Fire`）。`any { .. }` が選択肢に挙げるアクションは、2 つのモジュールが同じ名前を挙げるときにモジュール名を前に付けます（`left::fire`）。`mbt::actionTaken` にはモジュール名がないため、どのモジュールのアクションかはマニフェストの `main` で決めます。そのモジュールが同じ名前のアクションを複数挙げるとき、または実行したモジュールが分からないときは、候補をすべて発火済みと数えます。
- 判定は `check-domain::qnt_coverage` にあります。対象は、ミュータントの名前、数える変種、アクションの取得元、割合です。`tools/lean/tooling/QntCoverage.lean` で証明し、`check-domain/tests/qnt_coverage.rs` でテストします。

### Pekko の `*Spec` のカバレッジ

- `xtask qnt-coverage --pekko-specs [--pekko-root <dir>] [--json] [--path <spec-or-dir>] [root]`: Pekko v2.0.0 の `*Spec.scala` テストのうち、`// spec-kind: interface` の仕様が引用しているものを、移植先のクレート・Pekko のモジュール・ワークスペースごとに報告し、どの仕様も引用していないものを一覧にします（#3006）。ゲートではないため、数値にかかわらず 0 で終わり、引数・台帳・パスを読めないときだけ 1 で終わります。
- 対象の `*Spec` は、`ledger/nodes.yaml` の `kind: test` のノードです。`do_not_port` のものは専用の列に出し、割合には含めません。`--path` が絞るのは引用する側の仕様で、`*Spec` の一覧は絞りません。
- バージョン 0.2.x の仕様では、`// Pekko <commit> <path>:<line>` と `// spec:` の行だけを引用とみなします。それより古い仕様では、`*Spec.scala` を挙げるコメントをすべて引用とみなします。この場合、行番号の並びは、コンマか `and` の後で次のコメント行に続けられます。`by 0.2.x` の列は、0.2.x の仕様が引用する `*Spec` の数です。引用はモデルの出どころを示すもので、モデルの正しさは示しません。
- `/src/` を含むパスは、台帳のパスと一致する必要があります。短いパスは、同じ名前のファイルのうち、名前の手前のディレクトリが最も多く一致するものを指します。同数なら、同じ仕様が完全なパスで挙げるものを指します。それでも決まらない引用と台帳にない引用は、何もカバーせず、最後に一覧にします。
- Pekko のチェックアウトがあれば、引用した行にかかるテストケースも数え、残りを一覧にします。チェックアウトは `--pekko-root`、`PEKKO_ORIGINAL_ROOT`、`<root>/pekko` の順に探します。`tools/pekko-source/pekko-baseline.env` のコミットである必要がありますが、コマンドは確認しません。行のない引用はどのケースもカバーせず、広い範囲の引用は範囲内のケースをすべてカバーします。`xtask ledger-scala-cases` が読めないファイルのケースは数えず、そのファイル数を報告します。
- パスがどの `*Spec` を指すか、テストケースがどの行で終わるか、引用がケースに届くかは、`check-domain::pekko_spec_decisions` が判定します。この規則は `tools/lean/tooling/QntCoverage/PekkoSpecs.lean` で証明しています。そのためのコメント・パス・行の読み取りは `check-domain::pekko_spec_coverage` にあり、`check-domain/tests/pekko_spec_coverage.rs` でテストしますが、証明はしていません。判定と割合には、証明済みの `check-domain::qnt_coverage` を使います。`xtask/tests/trace_evidence/qnt_coverage_pekko_specs.rs` がコマンドを実行します。

## 高速ゲート並列ランナー

- `xtask light-check [--plan] --skipped FILE [--root DIR]`: `scripts/check_pr.sh` の既定の実行です（#2363）。変更したパスを読み、変更したパッケージごとの整形・clippy・選んだ試験を、軽いゲートと構造検査に並べて流します。省いた検査は、それを流す CI のジョブを付けて 1 行ずつ FILE に書き足します。`--plan` はコマンドを出すだけで流しません。検査が落ちると 1、変更を読めないと 2 で終わります。判定は `xtask-domain::light_check` にあり、`tests/light_check_mbt.rs` が `specs/light_check.qnt` の全ての場合を再生します。
- `xtask fast-gates-run [--light]`: `--light`（GitHub Actions では拒みます）は、変更が名指ししない Python の試験と遅いタスクを省き、`FAST_GATES_SKIPPED_REPORT` に書き出します。標準入力からタブ区切りの `<gate>\t<label>\t<arg1>[\t<arg2>...]` タスクマニフェストを読み取り、`FAST_GATES_JOBS`（1 以上の正整数。不正値は終了コード 2 でフェイルクローズ）または既定の `min(8, available_parallelism)` で並列度を決定し、LPT 重みの降順かつ同じ `target/` でビルドするタスク（macOS では Cargo を使うすべてのタスク）の厳密な排他制御付きで実行します（#2155）。各タスクの `[PASS]` / `[FAIL]` 要約（失敗時は捕捉した標準出力・標準エラー全文を含む）を出力し、失敗があれば非ゼロで終了します。`scripts/check_fast_gates.sh` がキューに積んだ高速ゲートタスクの実行に呼び出します。

## MBT 再生ポリシー

- `xtask mbt-replay-policy [ROOT | --root DIR] [--base GIT_REF] [--no-base] [--write-lock]`: 新規 `mbt-replays/*.json` の `mode: "quint-connect"` 標準化、厳密非増加の既存凍結ロック `mbt-replays/frozen-fixtures.lock`（陳腐化行の排除、`--base` / merge-base に対する変更時移行検査、および残件 0 で削除されるまで毎回の実行で出力する `warning[legacy-fixture-compat]`・`warning[empty-legacy-compat-lock]`・GitHub Actions `::warning::` の継続警告を含む）、および承認済み例外（`fixture_exception_kind` は `simulation`・`cli-replay`・`negative-control` のみ、非空 `fixture_exception_reason`、実在する `generator`）と [docs/verification/mbt-fixture-exceptions.ja.md](../../docs/verification/mbt-fixture-exceptions.ja.md)（機械照合対象の英語版 `docs/verification/mbt-fixture-exceptions.md`）の 1 対 1 同期を検査します（#2158）。`scripts/check_fast_gates.sh` が毎回の差分で実行し、負の対照は `tools/xtask/tests/replay_policy.rs` にあります。

## ITF トレースのキャッシュ

- `xtask itf-cache size-cap [--root <dir>] [--base <git-ref> | --no-base] [--write-lock]`: `itf-cache/traces/` の `.itf.json` のうち、圧縮前の JSON が 1 MiB（1,048,576 バイト）を超え、`docs/verification/itf-cache-size-cap.lock` に `<パス> <最大バイト数>` の行がないものを失敗にする（#4084）。行はトレースの大きさの上限になり、トレースがなくなるか 1 MiB 以内になったら消す。マニフェストにあり、まだ取得していないトレースの行は残す（#4205）。base の commit は `mbt-replay-policy` と同じで、それと比べて行の追加も上限の引き上げも認めない。そのため、一覧を書き換えて通すことはできない。実行のたびに行ごとの `warning[itf-cache-size-cap]` を出し、GitHub Actions では行数を `::warning` の注釈でも示す。トレースを小さくしたら `--write-lock` で一覧を書き直す。規則は `itf-cache-domain::size_cap_verdict` と `ratchet_verdict` で、`tools/lean/tooling/ItfCache/SizeCap.lean` で証明する。`tests/itf_cache_size_cap_mbt.rs` は、マージのたびに一覧がどう変わるかを書いた `specs/boundary/itf_cache_size_cap_boundary.qnt` を実際のコマンドで再生する。`tests/itf_cache_size_cap.rs` は Git のリポジトリで CLI を試験する。
- `xtask itf-cache fetch [--root <dir>] [--offline] [--endpoint <url>] [--bucket <name>] [--mirror-url <url>] [--shard <K>/<N>]`: マニフェストにあって手元にないトレースを取得する（#4084）。すべてのトレースが手元にあり、SHA-256 がマニフェストと一致すれば、何も送信しない。足りなければ、まず S3 のバケットに問い合わせる。条件は、エンドポイントと認証情報があり、`GET <endpoint>/minio/health/live` が 5 秒以内に応答することである。それでも足りない分はミラーから取る。足りないトレースが 256 個以上なら、blob より先にバケットのスナップショットを試す。どのトレースも `itf_json_hash` と照合してから、1 回の操作で書き込む。内容が違えば `[HASH_MISMATCH]` のエラーにし、ほかの取得元には問い合わせない。手元のファイルの内容が違うときも同じエラーにする（#4205）。このとき `fetch` は何も送信せず、何も変えない。`generate` で項目を作り直すか、ファイルを消して記録済みのトレースを取得する。`--shard` はパスの順に `N` 個おきに選ぶ。`replay-pool` のシャードとは対応しない。
  - **base のスナップショット**：バケットとミラーにないトレースがあれば、checkout の元になった commit のスナップショットも探す。ほとんどのトレースはそこでも同じだからである。commit は `--seed-base <git-ref>` で指定できる。その commit を読めないとき、指定した場合はエラーに、指定していない場合は警告にする。
  - **`--offline`** は何も送信せず、手元にないトレースごとに `[MISSING_TRACE]` で失敗する。`--from-snapshot <file-or-directory>` を付けると、`push --snapshot-out` が書いたアーカイブを展開する。アーカイブの名前は、このマニフェストのスナップショットの名前でなければならない。
  - **`--generate-missing [--quint-bin <path>]`** は、どの取得元にもないトレースを Quint で作る。項目に記録した引数と `mutant_edits` を使う。記録したハッシュと一致するトレースだけを保存し、マニフェストは変えない。実行時刻を含む古いトレースは再現できない。
  - **`--defer-missing <output-file>`** は、足りないトレースがあっても失敗にせず、ワークフローの後の段のために `missing=<個数>` を書く。
- `xtask itf-cache generate [--root <dir>] [--quint-bin <path>] [--skip-mutants] [--mutant-spec <path> | --mutant-edits <json-path>] (--all | <entry-or-spec>...)`: Quint を実行し、項目のトレースと 2 つのハッシュを更新する。仕様を書き換えて作る変異には、その書き換えの指定が要る。なければ `[MUTANT_REGENERATE_REFUSED]` で拒否する。
  - 変異の項目の **`mutant_edits`** は、`{"find": ..., "replace": ..., "file": ...}` の一覧である（#4205）。`file` は仕様が import する `.qnt` ファイルで、省くと仕様そのものになる。`find` は、前の書き換えを済ませた本文にちょうど 1 回だけ現れなければならない。そうでなければ、Quint を実行する前に失敗する。書き換えるのは一時的な写しだけで、checkout は変えない。
  - Quint が失敗すれば、このコマンドも失敗する。変異が `run` の `expect` を破るときは、その `expect` を取り除く書き換えも一覧に加える。
  - `--mutant-edits` は同じ形の一覧をファイルから読み、項目に記録する。その後の `generate` と `fetch --generate-missing` に指定は要らない。`--mutant-spec` は書き換え済みの仕様全体を受け取り、記録済みの `mutant_edits` を消す。そのため、この変異は公開済みのトレースからしか戻せない。
  - `qnt_closure_hash` は、いつも checkout にある書き換え前の `.qnt` ファイルから計算する。
- `xtask itf-cache push [--root <dir>] [--endpoint <url>] [--bucket <name>] [--snapshot] [--snapshot-out <path>]`: バケットにない blob を読み書き用の認証情報で送る。`--snapshot` を付けるとスナップショットも送る。`--snapshot-out` はスナップショットをファイルに書く。ディレクトリーを渡すと、ミラーでの名前を付けてその中に書く。`--snapshot` がなければ何も送信せず、エンドポイントも認証情報も要らない。マニフェストと異なるトレースは送らない。
- `xtask itf-cache round-trip --mode <s3-snapshot|s3-blobs|mirror|negative-control> [--root <dir>] [--endpoint <url>] [--bucket <name>] [--mirror-url <url>] [--shard <K>/<N>]`: トレースを空のディレクトリーに取得し、それぞれを checkout とバイト単位で比べる（#4112）。`fetch` は、失敗した取得元を警告だけで別の取得元に替える。そのため、各モードは取得元を 1 つだけ使う。`negative-control` は取得元を使わず、取得が `[MISSING_TRACE]` で失敗したときだけ成功する。`itf-cache-publish.yml` は、送信のたびに 4 つとも実行する。
- `fetch`・`push`・`round-trip` のメッセージには、エンドポイント、そのホスト、`curl` のエラーに含まれる IP アドレス、鍵を出さない。CI のログは公開されるため、`<s3-endpoint>` と `<s3-credential>` に置き換える（#4112）。
- オブジェクト: `v1/blobs/<itf_json_hash>.itf.json.zst` は 1 つのトレースで、`v1/snapshots/quint-<version>/<manifests_sha256>.tar.zst` は全トレースを `<itf_json_hash>.itf.json` の名前で収める。`<version>` は `package.json` で固定した版で、`<manifests_sha256>` は `itf-cache/manifests/*.json` のパスと内容から計算する。マニフェストが同じなら、スナップショットもバイト単位で同じになる。
- 通信には `curl` を使う。取得元の順は `itf-cache-domain::source_verdict` と `advance` で、`tools/lean/tooling/ItfCache/FetchSource.lean` で証明する。`tests/itf_cache_fetch_mbt.rs` は `specs/boundary/itf_cache_fetch_boundary.qnt` を実際の `fetch` で再生する。`tests/itf_cache_push_mbt.rs` は、確認とアップロードの順序を書いた `specs/boundary/itf_cache_push_boundary.qnt` を実際の `push` で再生する。`tests/itf_cache_remote.rs` は、署名を毎回検査するローカルのサーバーに対して両方のコマンドを試験する。

| 変数（空は未設定とみなす） | 既定値 |
|---|---|
| `ITF_CACHE_S3_ENDPOINT` | なし。`fetch` はバケットを使わず、`push` はエラーになる |
| `ITF_CACHE_S3_BUCKET` | `fraktor-itf-cache` |
| `ITF_CACHE_S3_REGION` | `us-east-1` |
| `ITF_CACHE_S3_ACCESS_KEY_ID`、`ITF_CACHE_S3_SECRET_ACCESS_KEY`（`fetch`） | なし。バケットを使わない |
| `ITF_CACHE_S3_RW_ACCESS_KEY_ID`、`ITF_CACHE_S3_RW_SECRET_ACCESS_KEY`（`push`） | なし。エラーになる |
| `ITF_CACHE_MIRROR_URL`（`{quint_version}` と `{manifests_sha256}` は置き換わる） | `https://github.com/fraktor-io/fraktor-rs/releases/download/itf-cache-v1/itf-cache-quint-{quint_version}-{manifests_sha256}.tar.zst` |

## クラスタの crate の境界

- `xtask crate-layout`: `crates/` の下にあるすべての crate のディレクトリとパッケージ名を、`scripts/check_crate_packaging.py` のために判定します。標準入力から、crate、すべてのマニフェストのディレクトリ、名前を固定する表を持つ JSON オブジェクトを 1 つ読み、crate ごとの判定と、表の古い行を出力します。入力の形式が正しくなければ終了コード 1 で終わります。規則は `crate-boundary-domain::crate_layout` にあり、定理は `tools/lean/tooling/CrateLayout` にあります。`tools/xtask/tests/crate_layout_mbt.rs` は、`specs/boundary/crate_layout_boundary.qnt` をこのコマンドで再生します。
- `xtask cluster-boundary`: クラスタの crate から出る依存と、クラスタの crate に入る依存を、`scripts/check_crate_dependencies.py` のために判定します（#884）。標準入力から `cargo metadata` のパッケージの JSON 配列を読み、パッケージごとに 1 つの JSON オブジェクトを出力します。中身は `family`（`registered`、`unregistered`、この系の名前でなければ null）と、`findings`（許されない依存の位置と理由）です。パッケージの形式が正しくなければ終了コード 1 で終わります。規則は `crate-boundary-domain::cluster_family` にあり、`tools/lean/tooling/CrateBoundary/ClusterFamily.lean` で証明しています。`tools/xtask/tests/cluster_family_mbt.rs` は、`tools/xtask/specs/boundary/cluster_family_boundary.qnt` をこのコマンドで再生します。依存の向きは計画の[第 2 節](../../docs/design/cluster-port-plan.ja.md)にあります。

## MBT の証明の部分

- `xtask mbt-proof-part`: `proof_part_of` を持つ仕様を、`scripts/check_mbt_gate.py` のために判定します（#3212）。標準入力から仕様ごとの事実を並べた JSON 配列を読み、仕様ごとに 1 つの JSON オブジェクトを出力します。中身は `exempt`、`findings`、独自の状態を持ち込む import の位置です。事実の形式が正しくなければ終了コード 1 で終わります。規則は `check-domain::proof_part` にあり、`tools/lean/tooling/ProofPart.lean` で証明しています。条件は設計書の[第 4.3 節](../../docs/design/mbt-definition-and-gate.ja.md)にあります。

## ライセンス表示の出どころ

- `xtask license-origin < question.json`: Rust のファイルが原典の表示を新しく付けてよいか、失ってよいか、残すべきか、残すなら Pekko の根拠も足りているかを、`tools/license-headers` のために判定します（#4168）。標準入力から、質問 1 つとその事実を JSON オブジェクトで読み、判定を JSON の文字列で出力します。質問は `row`、`gain`、`keep`、`original`、`swap` の 5 つです。まだ読んでいない事実は `null` にできます。その事実で判定が決まるときは `read-origin`、`read-provenance`、`read-sources` のどれかを返します。事実の形式が正しくなければ終了コード 1 で終わります。規則は `check-domain::license_origin` にあり、`tools/lean/tooling/LicenseOrigin.lean` で証明しています。条件は[ライセンスの方針](../../docs/design/issue-206-license-policy.ja.md)にあります。

## 製品コードの衛生

- `xtask src-hygiene [--root DIR]`: `cargo metadata --no-deps --offline` から `crates/` 配下の全ワークスペース製品クレートを解決し、`crates/` 配下に未登録の `Cargo.toml` がある場合や検査対象ファイルが 0 件のクレートがある場合はフェイルクローズで終了します。非テスト `src/` に対する `review-comment`・`let-underscore`・`allow-dead-or-unused`・`cfg-attr-allow-dead-or-unused` と、kernel テストを含む kernel ファイルに対する `kernel-names-adaptor` を検査します（#279, #931, #2184）。`scripts/check_fast_gates.sh` の `hygiene` ゲートで実行されます。

## リリースノート

- `xtask release-notes milestone <vX.Y.Z> --notes-file <file>`: 直前の `vX.Y.Z` タグ以降のコミットを Conventional Commits の種別で分類し、Markdown のノートを書きます。ナイトリーのタグは無視します。
- `xtask release-notes nightly <rev> --at <YYYYMMDDHH> [--scheduled] --notes-file <file>`: 最新の `vX.Y.Z` またはナイトリーのタグ以降のコミットのノートを書き、作成するナイトリーのタグを出力します。対象のコミットが無いときや、`[workspace.package]` に `version` が無いか `0.0.0` のときは、何も出力しません。`--scheduled` を付けると、時刻を 00 時か 12 時に切り下げます。
- ノートの起点は、親をたどる回数が最も少ないタグです。side branch 上のタグが、より近いタグに優先することはありません。
- 破壊的変更とみなすのは、ヘッダに `!` があるコミットと、フッターで宣言したコミットです。フッターは、空行の後に続く最後の段落のうち、1 行目がフッターの形をしているものです。その中に `BREAKING CHANGE:` か `BREAKING-CHANGE:` で始まる行があれば、破壊的変更とします（Conventional Commits 1.0.0）。ほかの段落にある引用は数えません。
- タグの種類、ナイトリーのタグ、ナイトリーを作らないバージョン、各コミットの距離、ノートの起点となるタグ、コミットのヘッダの各部分、フッター、コミットを載せる見出しは、`workflows-domain::release_tags` が決めます。`xtask` に残るのは Git の呼び出しと Markdown の生成だけです。`tools/lean/tooling/WorkflowsPolicy/ReleaseTags.lean` が、すべての入力についてこの判定を証明します。`tests/release_notes_mbt.rs` は、`specs/boundary/release_notes_boundary.qnt` を実際の Git リポジトリ上のコマンドで再生します。

## クレートの状況のページ

- `xtask crate-status-matrix --write`（`makers crate-status-matrix`）: クレートのマニフェスト、`ledger/nodes.yaml`、`crates/` の `.qnt`、Lean のターゲット、`examples/Cargo.toml` から `website/docs/common/crate-status-matrix.md` と `crate-status-matrix.ja.md` を生成します（#3535）。`git ls-files --cached --others --exclude-standard` が返すファイルだけを読み、ネットワークは使いません。
- `xtask crate-status-matrix --check`（`makers crate-status-matrix-check`）: コミット済みのページを生成結果と比べ、違えば最初に異なる行を示して終了コード 1 で終わります。台帳、仕様、サンプルを変えるたびにページも変わるため、どのゲートからも呼びません。
- `src/crate_status_matrix/` の `sources.rs` がファイルを読み、`matrix.rs` が集計先のグループを決め、`maturity.rs` が成熟度を判定します。両言語の文章は `page/` にあります。ページを直接編集せず、`page/` を直してください。

## ドキュメントサイトの配信

- `xtask docs-deploy api-index <rustdoc dir>`: 文書化した全クレートを並べた `index.html` を書き、Cargo の `.lock` を消します。`cargo doc` はワークスペース全体の `index.html` を作らないためです（#2229）。
- `xtask docs-deploy publish <site dir> <wrangler> <commit sha>`: 組み立て済みのサイトを Cloudflare Pages のプロジェクト `fraktor-docs` へ本番として配信します。`CLOUDFLARE_API_TOKEN` か `CLOUDFLARE_ACCOUNT_ID` が無ければ失敗します。必須ページ（`index.html`、`ja/index.html`、`api/index.html`、`404.html`）が欠けているとき、プロジェクトが無いとき、Cloudflare が返す環境が production でないときも失敗します。アップロードの前に、commit をサイトの `deployed-commit.txt` に書きます。Wrangler は、リポジトリの外の空のディレクトリで動かします。呼び出し元は `.github/workflows/docs-deploy.yml` だけです。
