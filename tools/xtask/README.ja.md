<!-- SPDX-License-Identifier: Apache-2.0 -->
# tools/xtask

[English](README.md) | 日本語

`#767`（Stage 1a、読み取り専用・CI 非切替）向けの独立した CI ツールワークスペースです。
`.github/workflows/` への変更および本番 CI ルーティングの切替は含みません。

## クレート境界

- `xtask-domain`: 外部依存ゼロの `#![no_std]` ライブラリ。Shared セレクタコア（`selection` / `graph` / `derive` / `evidence` の識別子束縛）を保持します。
- `xtask`: 読み取り専用 CLI（`inventory` / `shadow` / `trees` / `compare`）とソース・マニフェスト走査（`syntax` / `augment`）。`xtask-domain` にのみ依存し、逆方向の依存は持ちません。
- `fsm-timer-scan-domain`: 依存ゼロ・I/O なしの `#![no_std]` ライブラリ。FSM タイマー走査カバレッジ検査（#1163）の判定を保持します。対象は取り消し実行とセットアップのみの実行のカウンタ差（`extra`）、メソッドが読む行数（`scan`）、1 サンプルの入口と行数の判定（`entered` / `scanned`）とその期待行数（`expected_rows`）、1,000 件と 2,000 件の実行で最も変わったカウンタ（`compare` / `grown`）です。`xtask fsm-timer-scan-coverage` が `crates/fraktor-actor-kernel/src` の構文木から測定対象のメソッドを探し、llvm-cov のカウンタを読み、これらの判定の結果を報告します。判定は `tools/lean/FsmTimerScan.lean` が Aeneas 抽出結果の上で証明し、`tools/xtask/tests/fsm_timer_scan.rs` がコマンドをこれらの判定に照らして再生します。

### 必須アーキテクチャ不変条件

Shared セレクタコア（`xtask-domain` の `selection` / `graph` / `derive` / `evidence`）は、Tool 専用ターゲット（`release` / `merge_line`）および `xtask` に依存してはなりません。
Shared セレクタの変更は `"both"`（Product + Tools CI）へルーティングされ、独立した Tool 専用ターゲットのみ `"tools"` へルーティングされます。
この境界は `tools/xtask/xtask-domain/Cargo.toml`（依存ゼロ）と `tools/xtask/xtask-domain/tests/selection_graph_test.rs` のテストで機械的に検証されます。

## Stage 1a 読み取り専用コマンド

- `xtask inventory <rev>`: 指定リビジョンの通常ファイルと read / generate / register 辺を走査し JSON インベントリを出力します。
- `xtask shadow <pull_request|merge_group>`: 標準入力から `git diff --raw --no-abbrev -z --no-renames` を読み取り、選択ルートと必須ジョブを出力します。
- `xtask trees <pull_request|merge_group> <base> <head>`: base / head インベントリと Git 履歴を照合し、欠落辺を補完した上で選択結果を計算します。
- `xtask compare <pull_request|merge_group> <base> <head>`: `trees` の計算結果と候補プロポーザルの一致を検証します。

## Markdown のリンク

- `xtask md-links`: リポジトリのルートで `git ls-files --cached --others --exclude-standard` が列挙する Markdown について、Markdown 記法の相対リンクと画像を検査します（#1124）。生の HTML（`<a href>`・`<img src>`）、コードスパン、コードブロック、スキームのある URI（`https:`・`mailto:`・`ftp:` など）、スキーム相対の `//host`、メールの自動リンク、脚注、同じページ内の `#アンカー` は検査しません。`/` で始まるリンクはリポジトリのルートから解決します。Markdown のシンボリックリンクは、検査対象の追跡中の Markdown を指すときだけ走査を省き、それ以外は `unchecked-symlink` として報告します。列挙したファイルを、削除以外の理由で調べられないときは失敗します。リンクは列挙されたファイルかディレクトリを指す必要があります。`*.ja.md` のページは `foo.ja.md` があればそちらへ張り、英語のページは `*.ja.md` へ張りません。例外は自分の対訳への言語切替リンクだけです。違反は `<file>:<line>: <missing|ja-to-en|en-to-ja>: (<link>) <直し方>` の形で出力し、終了コード 1 で終わります。
- `md-links-domain`: 判定（`verdict`）を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/MdLinks.lean` で証明し、`xtask/tests/md_links_mbt.rs` が `specs/md_links.qnt` を CLI 経由で再生します。
- `xtask ledger-scala-cases read <file> [--require-heading] [--steps-per-character N]`: Pekko の Scala の原典にある ScalaTest のケースを、台帳の数え方で読みます（#1183）。`lines` の各行の結果をケースにまとめます。`{"headings": [heading, ...], "cases": [[見出しの番号 | null, name], ...], "unreadable": null}` を出力し、見出しは 1 度ずつ出し、見出しの外のケースの番号は `null` です。全部を読めないファイルには `{"headings": null, "cases": null, "unreadable": "<理由>"}` を出力します。理由は、読まない宣言、入れ子の見出し、二度宣言したケース、ケースがないこと、台帳の上限を超える処理、`.scala` でないファイル、`--require-heading` のときの見出しの外のケースです。台帳の検査はまだ使いません。
- `xtask ledger-scala-cases lines <file> [--steps-per-character N]`: Pekko の Scala の原典の各行が何を宣言するかを、台帳の読み方で示します（#1183）。読んだ行ごとに、行頭の `}`、見出し（項とキーワード）かケース（名前）か、宣言する束縛、開き閉じる波括弧を出力します。読めない最初の行で止まり、その理由（このパーサが読まない宣言か、上限を超える処理）を出力します。`read` がこの出力をケースにまとめます。
- `xtask ledger-scala-cases declarations <file> [--steps-per-character N]`: Pekko の Scala の原典の各行にある ScalaTest の宣言を、台帳の読み方で数えます（#1183）。先にコメントを除き、文字列リテラルの中身を消し、三重引用符の文字列を置き換えます。`{"lines": [<数> | "exceeded", ...], "unreadable": null}` を出力し、字句解析が位置を決められない三重引用符の文字列があるときは `{"lines": null, "unreadable": "<理由>"}` を出力します。行の走査が行の 1 文字あたり `N` 文字を超えて調べることになるとき、その行は `exceeded` になります。三重引用符の処理がファイルの 1 文字あたり `N` 文字を超えて調べることになるとき、そのファイルは読めないものになります（どちらも `within_bound`）。`N` は指定しなければ台帳の上限の 8 です。再生は上限 1 でも読み、このとき三重引用符の処理は引用符を含むファイルで止まります。ほかの処理は各文字を 1 度だけ読むので、入力によらずファイルの処理量はファイルの長さに比例します。
- `ledger-scala-cases-domain`: 依存ゼロ・I/O なしの `#![no_std]` ライブラリ。読み取り（`read_scala_cases`）とそれがまとめる行ごとの読み取り（`line_verdicts`）、その行とファイルの規則（`line_unread`・`file_outcome`）、字句解析、宣言の走査（`declaration_lines`）とその上限（`StepsPerCharacter`・`within_bound`）、Rust の英数字の分類が Python の `\w` より広い符号位置の表を持ちます。上限は `tools/lean/LedgerScalaCases.lean` が Aeneas 抽出結果の上で証明し、走査は `tests/ledger_scala_cases_declarations.rs` が試験し、`xtask/tests/ledger_scala_cases_mbt.rs`・`xtask/tests/ledger_scala_cases_lines_mbt.rs`・`xtask/tests/ledger_scala_cases_read_mbt.rs` が `specs/ledger_scala_cases_declarations.qnt`・`specs/ledger_scala_cases_lines.qnt`・`specs/ledger_scala_cases_read.qnt` を CLI 経由で再生します。

## Veil の仕様登録

- `xtask veil check`: `git ls-files --cached --others --exclude-standard` が列挙する `quint-verify/<spec>.json` の `veil` 項目と、`tools/lean-veil/` 直下の証明ファイルを読みます（#1353）。`"veil": {}` は登録の `main` と `invariant` の Veil モデル検査を登録し、`"veil": {"proof": "tools/lean-veil/<Name>.lean", "invariants": [...]}` は証明ファイルのカーネル証明も登録します。`invalid-name` は、登録が Quint に渡す値が名前でない（`main`・`invariant`・`invariants` の各要素は `[A-Za-z_][A-Za-z0-9_]*`、`spec` は `-` で始まらない `.qnt` のパス）ことを表し、`--trust-smt` のようなオプションとして読まれうる値を拒否します。このコマンドは登録を確かめるだけで、Veil の検査は走らせません。検査する登録ごとに `<file>: <model-check|prove>` を出力し、そうでなければ `<file>: <invalid-name|invariants-without-proof|proof-without-invariants|proof-outside-dir|missing-proof|reserved-invariant>` または `<証明ファイル>: unregistered` を標準エラーに出して終了コード 1 で終わります。`scripts/check_fast_gates.sh` が毎回の差分で実行します。
- `xtask veil hourly`: この workflow の run が `main` の毎時の Veil の run（`refs/heads/main` そのものの `schedule` か `workflow_dispatch`）かを、`$GITHUB_OUTPUT` に `veil=true` か `veil=false` で書きます。GitHub の式の `==` は大文字と小文字を区別せず `refs/heads/Main` も通すので、`GITHUB_REF` と `GITHUB_EVENT_NAME` をバイト単位で比べます。判定は `veil-domain::hourly` です。
- `veil-domain`: 判定（`verdict`）を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/VeilRegistration.lean` で証明し、`xtask/tests/veil_registration_mbt.rs` が `specs/veil_registration.qnt` を CLI 経由で再生します。

## Wasm の実行

- `xtask wasm run <prototype> <module.wasm> <out>`: ブラウザ用 Wasm 試作の README の手順を実行します（#1718）。`approve.mjs` でモジュールを承認し、`run-node.mjs` と、ヘッドレス Chrome での `run-browser.mjs` で実行し、`approval.json`・`node.json`・`browser.json` を `<out>` に書いてから、`xtask wasm reports` と同じく2つの報告を照合します。どちらの実行も走らせるので、失敗した側の報告も残ります。両方とも終了コード 0 で終わる必要があります。Chrome は、`CHROME_FOR_TESTING` が指すディレクトリに `wasm chrome` が入れる固定の Chrome for Testing（CI はこちらを使います）か、なければ `CHROME` が指す実行ファイルです。どちらもなければ Node だけを実行し、`NOT RUN: headless Chrome` という目立つ表示を出して `browser.json` を書かず、`browser-not-run` で終了コード 1 で終わります。ブラウザを黙って飛ばすことはありません。CI の `no-std-reentry` ジョブと `scripts/check_pr.sh` が実行します。設定の仕方は試作の README にあります。
- `xtask wasm reports <node.json> <browser.json>`: ブラウザ用 Wasm 試作の Node の報告とヘッドレス Chrome の報告を読みます（#1718）。実行環境の版、各報告が示す成果物の SHA-256、判定を出力し、`$GITHUB_STEP_SUMMARY` があれば同じ行を追記します。判定が `agree` でなければ終了コード 1 で終わります。両方の報告がそろっていて、`ok: true`・`openTimers: 0`・`pendingPumps: 0` を示し、同じ成果物を指し、世代の数が同じで、順に並べた pong と tick の数が等しいときだけ `agree` です（世代の番号そのものは比べません）。欠けた項目や型の違う項目は報告を `incomplete` にし、0 とは読みません。ほかの判定は `failed`・`digest-mismatch`・`open-timers`・`pending-pumps`・`count-mismatch` です。`<browser.json>` がないときは Chrome が実行されなかったものとして、Node の報告だけで判定します。Node 自身の不備を先に示し、なければ `browser-not-run` とし、`agree` にはなりません。
- `xtask wasm deps <artifacts.jsonl> <target>`: `cargo build --message-format=json` が `<target>` 向けに書いた rlib の置き場を、重複なしで出力します。cargo 1.100 は依存の rlib を `deps/` ではなく `build/<package>/<hash>/out/` に置くので、`tools/wasm-registration/replay.sh` はこれを `rustc` の `-L dependency=` に渡します。
- `wasm-deps-domain`: `deps` が並べるファイル（`listed`: `compiler-artifact` の行で、名前が `.rlib` で終わり、パスに target が丸ごとの区切りとして入っているもの）、出力するディレクトリ（`first`: 1つずつ）、並べた結果を通すか（`outcome`）の判定を持つ、`alloc` 以外の外部依存がない `#![no_std]` ライブラリです。`tools/lean/WasmDeps.lean` で、出力するディレクトリに重複がなく、取りこぼしもないことを含めて証明し、`xtask/tests/wasm_deps_mbt.rs` が `specs/wasm_deps.qnt` を CLI 経由で再生します。
- `xtask wasm chrome <dir>`: 実行環境（Linux か macOS、x86-64 か AArch64）向けの Chrome for Testing 159.0.8154.112 を `<dir>` に入れ、実行ファイルのパスを出力します（#1718）。`<dir>` に `chrome-<platform>.zip` が無ければ取得します。zip は一度だけ読み、その SHA-256 が `chrome-pin-domain` に固定した値と一致するときだけ、読んだバイト列を自分だけが使う場所に書いてから展開します。展開した実行ファイルも、固定した値と一致しなければなりません。一致しなければ、見つけた値を示して終了コード 1 で終わり、何も展開せず、zip を消します。次の実行では取得し直します。途中で切れた取得が zip の名前になることはありません。Chrome for Testing は digest を公開していないので、固定した値は配布されている zip から一度だけ計算したものです。
- `chrome-pin-domain`: どの環境にどのビルドを固定しているか（`platform`）、固定した digest（`pinned`）、取得したものがそのビルドか（`verified`）、展開した実行ファイルが固定したものか（`binary_verified`）の判定を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/ChromePin.lean` で証明し、`xtask/tests/chrome_pin_mbt.rs` が `specs/chrome_pin.qnt` を CLI 経由で再生します。
- `wasm-reports-domain`: 判定（`verdict`）を持つ、外部依存ゼロの `#![no_std]` ライブラリです。`tools/lean/WasmReports.lean` で証明し、`xtask/tests/wasm_reports_mbt.rs` が `specs/wasm_reports.qnt` を CLI 経由で再生します。
