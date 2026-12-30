<!-- SPDX-License-Identifier: Apache-2.0 -->
# 設定：Typesafe Config / HOCON の設計

[English](config-hocon-architecture.md) | 日本語

> **クレートの場所。** `fraktor-config-*` のクレートは [`fraktor-io/config-rs`](https://github.com/fraktor-io/config-rs) へ移り、0.1.0 から crates.io で取得する。この文書が挙げる `crates/config/` 以下のパスと、`Config*` の Lean ターゲット、`config-*` の再生、`config_*` の仕様とファズターゲットは、そのリポジトリにある。

追跡 issue：#974（マイルストーン `Config: Typesafe Config / HOCON Core & Integration`）。

この文書は、fraktor-rs の中に HOCON 1.0 の設定ライブラリを作るための Phase 0 の設計である。Phase 1 のコードに入る前に、crate の構成、依存の向き、データの形、形式検証の対象、fuzz の計画を決める。Phase 1 と Phase 2 の PR の順は #974 の Sub-issue で追い、要求の ID は順方向仕様の概要（`docs/design/config-forward-specs.md`）に置く。

## 1. 目的と基準にする振る舞い

`std` の環境で使う人は、Apache Pekko と同じ形の設定ファイルを使える。`reference.conf` と `application.conf`、環境変数による上書き、`withFallback`、`${...}` の置換、時間と大きさの単位である。`#![no_std]` のベアメタルで使う人は、型付きの setup 構造体（`ActorSystemSetup` など）を引き続き主な契約とし、有効にしない設定機能の代価は払わない。

基準にする振る舞いは、Apache Pekko v2.0.0 自身が使う設定ライブラリである。Pekko v2.0.0 は `project/Dependencies.scala:63` で `"com.typesafe" % "config" % "1.4.9"` を宣言している。そこで `fraktor-config-*` の振る舞いの基準は、Lightbend `config` v1.4.9（Apache-2.0）とし、タグ `v1.4.9` の `HOCON.md` と `README.md` が書く振る舞い、同じタグの試験が確かめる振る舞いとする。

実装は独立に書いた Rust である。Lightbend `config` の `config/src/main` のコードは読まず、訳さない。Java のライブラリが JDK に任せている振る舞い（数の解析、Unicode の文字種、環境変数の読み取り）は、`HOCON.md` と Rust の標準ライブラリだけから決める。承認された方針の変更は 11 節に記録する。

## 2. crate の構成

5 つの crate が自己完結した 1 つの系をなす。各 crate は、実際のコードを初めて入れる PR でワークスペースに加わる。空の足場だけの crate は足さない。

| crate | `no_std` | 確保 | 役割 | 検証 |
|---|---|---|---|---|
| `fraktor-config-domain` | `#![no_std]` | なし（確保しない） | 純粋な値オブジェクトと判定：文字種、パス式の形、リテラルの判定（数の形、エスケープ、キーワードの接頭辞、区切り、引用）、連結の種類、解析と展開の予算、時間とメモリ量の単位の計算、マージの判定、循環を見つける訪問スタック、`CONFIG_FORCE_` の名前の変換、include のパスの方針と予算 | Aeneas による抽出と、全ソースファイルの Lean 4 証明 |
| `fraktor-config-port` | `#![no_std]` | `alloc` | sans-IO のポート：`EnvProvider`、`IncludeResolver`、`ConfigSource`、ポートのエラー | メモリ上の実装を通した契約の試験 |
| `fraktor-config-kernel` | `#![no_std]` | `alloc` | HOCON 1.0 の字句解析と構文解析、値の木、オブジェクトのマージ、遅延の置換解決、`with_fallback`、`resolve`、ポート越しの include 処理、問い合わせ API、出力 | Quint の仕様と 1:1 の実行層 MBT、適合試験、fuzz の対象 |
| `fraktor-config-adaptor-std` | `std` | `std` | `std::fs` 上で囲いの中だけを読む `file(...)` の include 解決、`std::env` の提供 | Quint の仕様と、実際の一時ディレクトリでの 1:1 の io-adaptor MBT |
| `fraktor-config` | 既定は `std`、`default-features = false` で `no_std` | `alloc` / `std` | 利用者の入口：`ConfigFactory`（層の重ね、`reference.conf` と `application.conf` の読み込み、reference の登録、`CONFIG_FORCE_` の明示的な有効化） | Quint の仕様と 1:1 の io-adaptor MBT |

issue #974 の決定 1 は、`ConfigFactory::load()`、`reference.conf` と `application.conf` の読み込み、`CONFIG_FORCE_*` の上書きを `fraktor-config-adaptor-std` に置いていた。この設計では、std の I/O（ファイルの読み取り、`std::env`）をアダプタに残し、層を重ねる処理をファサードに移す。こうするとアダプタは、リポジトリのほかのアダプタと同じくポートだけに依存し、ファサードは再エクスポートではない実際のコードを持つ（`module-wiring` は crate をまたぐ再エクスポートを禁じている）。承認されたこの変更は OD-16 に記録する。

### 2.1 依存の向き

```text
fraktor-config-domain   (no dependencies of any kind)
fraktor-config-port     (no dependencies of any kind)
        ^         ^
        |         |
fraktor-config-kernel --> fraktor-config-domain, fraktor-config-port
fraktor-config-adaptor-std --> fraktor-config-port
fraktor-config --> fraktor-config-kernel, fraktor-config-port,
                   fraktor-config-domain (optional, feature "std"),
                   fraktor-config-adaptor-std (optional, feature "std")
```

ポートはドメインに依存しない。依存を一切宣言しない既存のポート（`fraktor-actor-port`、`fraktor-stream-port`、`fraktor-remote-port`）にならう。ポートは `&str`、所有する `String`、自前のエラーの列挙型で話す。カーネルは、ポートを呼ぶ前に include の要求をすべてドメインの方針で確かめる。アダプタは、シンボリックリンクを見られるのがアダプタだけなので、ファイルシステム上の正規化したパスを改めて確かめる。

アダプタは、`fraktor-actor-adaptor-std` と `fraktor-stream-adaptor-std` と同じく、ポートだけに依存する。

### 2.2 双方向の切り離し

次の 2 つの規則で、この系を手を入れずに独立したリポジトリへ切り出せるようにする。

1. **外向き。** `fraktor-config-*` と `fraktor-config` のどの crate も、系の外の crate に依存しない。`fraktor-actor-*`、`fraktor-stream-*`、`fraktor-remote-*`、`fraktor-persistence-*`、testkit のすべての crate が対象で、依存の種類（normal、build、dev）も問わない。外部の crate もどの種類でも宣言しないので、切り出しのときに第三者のライセンスを調べる必要がない。
2. **内向き。** Fraktor の kernel・domain・port の crate（`fraktor-*-kernel`、`fraktor-*-domain`、`fraktor-*-port`）は、config のどの crate にも依存しない。Phase 2 では、ファサードの crate（`fraktor-actor`、`fraktor-actor-typed`、`fraktor-stream`、`fraktor-stream-typed`、`fraktor-remote`、`fraktor-persistence` と、#884 の `fraktor-cluster`、`fraktor-distributed-data`、`fraktor-cluster-sharding`）だけが、`config` feature の後ろの省略可能な依存として `fraktor-config-kernel` と `fraktor-config` に依存してよい。
   - **承認済みの 1 つ目の例外（2026-12-27, #3101）。** `fraktor-remote-kernel` は `fraktor-config-kernel` への normal の依存を宣言してよい。Pekko のリモートのシリアライザは、メッセージで届いた `Config` のバイト列を HOCON の構文解析器で `Config` にする（`MiscMessageSerializer.scala:553-556`）。そのため、リモートのカーネル自身が構文解析器を必要とする。
   - **承認済みの 2 つ目の例外（2026-12-27, #884）。** `fraktor-cluster-kernel` も同じ依存を宣言してよい。クラスタのノードは、join のときに `Config` の一部を送り合う（`cluster/protobuf/ClusterMessageSerializer.scala:267-281`）。利用者が書く検査は、2 つの `Config` を比べる（`JoinConfigCompatChecker.scala:40`）。
   - **限度。** 例外はこの 2 本の依存だけである。build や dev の依存、ほかの config の crate への依存、ほかの kernel・domain・port の crate からの依存は、これまでどおり拒む。外向きの規則は変わらないので、この系は切り出せるままである。

どちらの規則も、レビューではなく新しい `xtask` の検査（9.1 節）で機械的に守る。

### 2.3 ファサードの規則

`tools/syn-check` の `module-wiring` は crate をまたぐ再エクスポートを禁じている。そのため `fraktor-config` のファサードは実際のコードを持ち、カーネルの型を再エクスポートしない。利用者は `fraktor_config_kernel::Config` を直接名指しし、読み込みには `fraktor_config::ConfigFactory` を呼ぶ。std の配線（`adaptor` モジュールと実行ホスト）を持ちカーネルを再エクスポートしない `fraktor-actor` と同じ形である。

## 3. `fraktor-config-domain`

### 3.1 制約

- `#![no_std]`、`alloc` なし、依存は一切なし。`scripts/check_domain_lean_coverage.py` は `crates/*-domain` のグロブでこの crate を拾う。
- 配線だけでないソースファイルは、すべて `tools/lean/targets/<Name>.json` の `rust_paths` に正確なパスで載せ、その `Proofs.lean` は定理を 1 つ以上持つ。`sorry`、`sorryAx`、`admit`、`axiom` は使わない。新しい `omega` も使わず、`scalar_tac`、`agrind`、`decide`、`simp`、明示的な補題で証明する。
- いまの Aeneas が抽出できる形：`u128` を含む整数（前例 `RoundUp`、`RemoteDomain`、`RestartHistory`）、`&[u8]` と `&mut [u8]` のスライス（前例 `StreamDomain`、`RemoteDomain`）、固定長配列、列挙型、素朴な構造体、`-loops-to-rec` の下の `while` ループ。捕捉するクロージャ、イテレータのアダプタ、トレイトオブジェクト、`&str` のメソッド、浮動小数点は避ける。文字列は `&[u8]` としてドメインに入れる。

`StreamStage5`、`StreamStage6`、`StreamStage8`、`StreamStage9` の対象と同じく、複数の Lean の対象が 1 つの `crate_dir` を共有する。Phase 1 の各スライスは自分の対象ファイルを足すので、2 つのスライスが同じ対象の JSON を書き換えることはない。

### 3.2 モジュールの配置

`tools/syn-check` の `package-cohesion` の上限は最初から守る。1 つのディレクトリの直下の葉は 20 以下、同じ接頭辞を持つ葉は 5 以下である。検査は新しいロックや上げたロックを拒むので、`cohesion.lock` には何も足さない。

```text
crates/config/domain/src/
  lib.rs
  text/        char_class.rs, path_expr.rs, path_error.rs, segment_span.rs, nesting_budget.rs
  literal/     number_shape.rs, escape_decoding.rs, keyword_prefix.rs, unquoted_rule.rs,
               field_separator.rs, bool_word.rs, quote_decision.rs, number_rendering.rs, render_key.rs,
               copy_text.rs, text_place.rs
  concat/      concat_decision.rs, concat_kind.rs, index_key.rs
  units/       duration_unit.rs, memory_unit.rs, memory_size.rs, decimal_quantity.rs, unit_error.rs,
               unit_suffix.rs
  merge/       merge_decision.rs, value_kind.rs
  resolve/     visit_stack.rs, visit_error.rs, resolve_verdict.rs, field_outcome.rs, cycle_verdict.rs,
               cycle_cut.rs, expansion_budget.rs, expansion_error.rs, stack_window.rs, stack_scope.rs,
               stack_exhaustion.rs, around_layer.rs, lookup_visibility.rs, lookup_place.rs, lookup_step.rs,
               path_walk.rs, reference_chain.rs, object_carriers.rs, copy_form.rs, named_field.rs
    cycle/     cycle_end.rs, reference_visits.rs
    omission/  value_shape.rs
  env/         force_key_mangling.rs, mangle_error.rs, list_index_probe.rs, omission_memory.rs, known_omission.rs
  include/     include_budget.rs, include_path_policy.rs, path_verdict.rs, include_error.rs,
               include_finding.rs, include_format.rs, target_base.rs, url_rule.rs, url_verdict.rs,
               authority_rule.rs, byte_scan.rs, char_scan.rs, ipv6_rule.rs
```

いちばん大きいディレクトリは `resolve/` の 20 葉で、同じ接頭辞の繰り返しは最大 5（`include_`）である。

### 3.3 値オブジェクトと証明の対象

| 型 | 責務 | Lean の対象 | 主な定理（全体は順方向仕様の概要） |
|---|---|---|---|
| `CharClass` | 符号位置を HOCON の空白、改行（0x0A だけ）、引用なしの文字列に使えない文字（`$ " { } [ ] : = , + # \` ^ ? ! @ * & \\`）、普通の文字に分ける。空白は `HOCON.md` の "Whitespace" が挙げるものに限る。Unicode の `Zs`、`Zl`、`Zp`（0x00A0、0x2007、0x202F を含む）、バイト順マーク 0xFEFF、0x09〜0x0D、0x1C〜0x1F である。`core` に一般カテゴリの API が無いので、Unicode の分は固定の表で持つ。 | `ConfigPath` | 使えない文字は、引用なしの文字列を始めることも続けることもない。分類は全域で互いに素である。 |
| `PathExpr` | パス式を `&[u8]` の上で確保せずに走査し、入力の中の区間を返す。引用した区間は点を保つ。空の区間、先頭や末尾の点、`MAX_PATH_DEPTH` より深いパスを拒む | `ConfigPath` | 区間は順に並び、重ならず、入力の中にある。区間の数は点の数に 1 を足したもの以下で、`MAX_PATH_DEPTH` 以下である。引用の中の点は区切りにならない。 |
| `NumberShape` | `&[u8]` の上で JSON の数の文法を走査し、整数、小数、数でないものを、読んだ長さとともに返す。トークナイザは、先頭の数字か `-` から続く、数に使う文字の最も長い並びを取る。JSON の数でない並びは `1.0.0` や `-verbose` のように文字列になり、`+` を含むときは誤りになる | `ConfigLiteral` | 先頭の余分な 0 と単独の `.` を拒む。読んだ長さは入力を超えない。 |
| `EscapeDecoding` | 引用した文字列の JSON のエスケープを、`\\uXXXX` とサロゲートの対も含めて復号する | `ConfigLiteral` | 対になっていないサロゲートを拒む。対は 1 つのスカラー値にまとまる。 |
| `KeywordPrefix`, `UnquotedRule` | `true`、`false`、`null` をトークンの先頭でだけ認め、引用なしの文字列を使えない文字か `//` で止める（`HOCON.md` の "Unquoted strings"） | `ConfigLiteral` | `truefoo` は `true` と `foo` になる。`footrue` は 1 つの文字列のまま。`//` は必ず引用なしの文字列を終える。 |
| `FieldSeparator`, `BoolWord`, `QuoteDecision` | 改行を暗黙のカンマとし、`{` を暗黙の区切りとする判定、真偽の語 `true`、`yes`、`on`、`false`、`no`、`off`、出力のときにキーや文字列を引用すべきかの判定 | `ConfigLiteral` | 判定は全域である。引用せずに出力した文字列は、読み直すと同じ 1 つのトークンになる。 |
| `CopyText`、`TextPlace` | 一部だけの解決で別のフィールドから写した値を、どう出力するか。値そのものを書くか、元のフィールドへの参照を書くかの 2 つがある。マージは、その下に別の値が来ない場所でだけ、層ごとにキーを繰り返して書く | `ConfigLiteral` | 層を書き並べるのは、マージした値と同じ意味になる場所に限る。写した値の出力は、元のフィールドでの値と同じ意味になる。 |
| `ConcatKind`, `ConcatDecision` | 値の連結の結果の種類：文字列は間の空白を保って結ぶ、リストはつなげる、オブジェクトはマージする、番号のキーを持つオブジェクトはリストの隣ではリストとして扱う、それ以外の組み合わせは誤り（`HOCON.md` の "Value concatenation"） | `ConfigConcat` | 種類の混ざった連結は拒む。空白が残るのは文字列の間だけである。 |
| `IndexKey` | オブジェクトのキーが 0 以上の整数の添字かを判定し、そうしたキーを数の順に並べる。数で添字づけたオブジェクトをリストとして読むために使う | `ConfigConcat` | 当てはまるのは 0 以上の整数だけ。順は文字の順ではなく数の順である。 |
| `NestingBudget` | 構文解析の入れ子の深さ、文書のバイト数、トークン数に上限を設ける。`enter`、`leave`、`consume` は、再帰する代わりに上限で `Err` を返す | `ConfigPath` | 深さは上限を超えない。`enter` のあと `leave` すると元に戻る。消費は単調に増える。 |
| `DurationUnit` | `ns`、`nano`、`nanos`、`nanosecond`、`nanoseconds` と、`us`、`ms`、`s`、`m`、`h`、`d` の系列を、`HOCON.md` の "Duration format" が挙げるとおり大文字小文字を区別して引く。単位の無い数はミリ秒とする | `ConfigUnits` | 文書にある綴りの上で単射で、大文字を含むほかの綴りはすべて拒む。 |
| `MemorySize` | バイト数を `u128` で持ち、`get_bytes` が要る `u64` への検査つきの絞り込みを持つ | `ConfigUnits` | 絞り込みは `u64::MAX` を超えるときにちょうど失敗する。 |
| `MemoryUnit` | `B`、`b`、`byte`、`bytes`、10 の累乗の系列（`kB`、`MB`、… `YB`）、2 の累乗の系列（`K`、`k`、`Ki`、`KiB`、… `Y`、`YiB`）を、`HOCON.md` の "Size in bytes format" が挙げるとおりに引く。単位の無い数はバイトとする | `ConfigUnits` | `K` は 1024、`kB` は 1000。倍率はそれぞれ 1024 と 1000 の累乗である。 |
| `DecimalQuantity` | 正確な小数：符号なし整数の仮数、10 進の桁、符号。検査つきの `u128` の計算でナノ秒かバイトに変え、0 の方向へ切り捨てる。浮動小数点は使わない | `ConfigUnits` | 整数の入力は正確に変わる。小数の結果は正確な値との差が 1 単位未満で、0 の方向へ切り捨てる。正確な値が範囲を超えるときにちょうど `Err` になる。どの単位でも 0 は 0 である。 |
| `ValueKind`, `MergeDecision` | 値の種類の上の `withFallback` の判定表：オブジェクト同士はマージ、オブジェクトでない値は後ろの値を隠す、未解決の勝者は遅延マージになる、値の無い側は後ろの値を取る | `ConfigMerge` | 表は全域である。後ろの値の連鎖は種類の上で結合的である。解決済みのオブジェクトでない値は、どの後ろの値に対しても冪等である。 |
| `FallbackRule`、`OperandJoin` | オブジェクトが、下にあるものとマージするか。検索でコピーされた後も含む。参照を待つオペランドを、いつ 1 つのオブジェクトにするか | `ConfigMerge` | コピーが下のものとマージしないのは、元のオブジェクトがほかの種類の値を置き換えたときに限る。連結を残すのは、テキストが置き換えを失わないとき、オブジェクトでないオペランドがあるとき、フィールドへ戻るオペランドがあるときに限る。 |
| `VisitStack` | 節の識別子の固定容量のスタック。`push` は、節がすでに積まれていれば `Cycle`、容量に達していれば `DepthExceeded` を返す。置換の循環と include の循環に使う | `ConfigResolve` | `push` は節がすでに積まれているときにちょうど拒む。深さは容量の中にある。`push` のあと `pop` すると元に戻る。 |
| `ResolveVerdict` | 引いた結果を決める：見つかった、省略可能で無い（フィールドか配列の要素を除く）、必須で無い（誤り）、環境変数に頼る | `ConfigResolve` | 省略可能で無いときは誤りにならない。必須で無いときは値を返さない。 |
| `ReferenceChain`, `LookupVisibility` | 評価中のマージの層のうち、参照がどの層から後ろを見るかを決める。オブジェクトは新しい連鎖を始める。参照でたどり着いたリストも同じである。`a = ${?a} [b]` のリストは、そのフィールドと一緒に後ろを見る | `ConfigResolve` | 参照でたどり着いたリストとオブジェクトの中からは、リストが何段入れ子でも、その外の層を後ろに見ない。フィールド自身のリストには、そのフィールドの層が見える。 |
| `PathWalk` | パスを引く途中で子へ進むとき、どのマージの層を後に残すかを決める。その先の参照は別のフィールドのものなので、残した層から後ろを見ない | `ConfigResolve` | 後に残すのは、子へ入る前にその探索が積んだ層だけである。探索の前からある層は、探索が無いときと同じに見える。 |
| `ObjectCarriers` | オブジェクトがどのマージの層の値であるかを決める。`a = ${b}` のとき、エントリ `b.l` はフィールド `a.l` の値でもあるので、その中の `${a.l}` はそこから後ろを見る | `ConfigResolve` | エントリが後ろを見る層は、そこまでの経路にある最後の 2 つのリストまたはオブジェクトの間で積んだ層である。1 本の経路では、1 つの層が受け持つのは 1 つのオブジェクトのエントリだけである。 |
| `StackExhaustion` | 自分への参照が最後まで読んだマージのスタックを指す。`a = ${a}` は下にある `a` の層をすべて読むので、パスを引くときにその層をもう一度足さない。別のフィールドがそのスタックから受け取った値は、それで全部になる | `ConfigResolve` | マージは、自分のフィールドの自己参照で止まる。下に何があっても変わらない。途中にある別のマージのスタックと連結は、すべての値を読む。検索より前から評価中だったスタックから別のフィールドが受け取った値は完結していて、検索の途中のスタックはその印では止まらない。 |
| `LookupPlace`, `LookupStep` | include した文書の置換のパスを引く順序。`include` 文のそば、根、環境変数の順に引く。値が見つかると終わり、`include` 文のそばで循環になったときも終わる（`HOCON.md:1008-1049`） | `ConfigResolve` | どの設定、環境変数、位置、パスでも、3 つのうち最初に値があるものを読む。キーの数がいくつでも、引く処理は終わる。 |
| `CopyForm`、`NamedField` | 参照の先で見つけた値を、どの形で渡すか。値そのもの、そのフィールドへの参照、値とフィールドの組の 3 つがある。引いたフィールド自身の定義は、そのままの形では渡さない | `ConfigResolve` | どこから読んでも、値は、それが書いてあるフィールドでの値と同じになる。値のないフィールドは省かれ、失敗にはならない。 |
| `BackReference` | 解決中のオブジェクトや連結へ戻る参照が、どう終わるか | `ConfigResolve` | 参照が循環になるのは、参照先のフィールドか、その中のフィールドが解決中で、さかのぼって読むものが残っていないときに限る。そのとき、省略可能な参照は値が無いものとして扱い、必須の参照はエラーにする。 |
| `CopiedEntry` | 検索が、見つけた参照を、それが書いてあるエントリとの組で渡すか。オブジェクトのコピーを通って戻ってきたエントリが、自分を参照しているか | `ConfigResolve` | エントリが自分を参照するのは、そこに入ってから参照をたどり、今のレイヤーがほかのフィールドのもので、さかのぼって読むものが残っていないときに限る。 |
| `CopiedReading` | 部分解決が残したコピーが、2 回目の解決とテキストの中で、それを読んだ参照の代わりにどう答えるか | `ConfigResolve` | コピーは、その値を最後に読んだ参照と同じに答える。循環で消えるのは `${?path}` で読んだときに限り、値が無いとエラーになるのは `${path}` で読んだときに限る。 |
| `ReferenceVisits`、`CycleEnd` | もう一度たどり着いたフィールドが循環になるか、循環を閉じる参照が何を返すか | `ConfigResolve` | 循環には必ず参照が含まれる。失敗するのは、全体を解決するときの必須の参照だけで、検索が最後まで読んだ値へ戻る参照は失敗しない。 |
| `StackScope`、`AroundLayer` | フィールドを囲む層が、そのマージのスタックの一番下に何を足すか | `ConfigResolve` | 写した値は、自分のマージのスタックだけを読む。参照の下に値を見つけたパスの検索は、検索より前の層を足さない。だから、同じ層を 2 回読まない。 |
| `WholeReading` | 解決中の連結を通るパスが、何を見つけるか | `ConfigResolve` | パスが循環になるのは、解決中の層に当たり、最後に当たった解決中の連結より下のどの層にも値が無いときに限る。その連結より上にある値は数えない。 |
| `StackWindow` | 自分を参照するフィールドについて、マージのスタックのうち今の定義より厳密に下の部分を選ぶ | `ConfigResolve` | 窓は今の添字を含まないので、自己参照がそれ自身の循環になることはない。 |
| `ExpansionBudget` | 解決したバイト数と解決の手数に上限を設け、置換の広がり（`a = ${b}${b}`、`b = ${c}${c}`、…）をメモリの枯渇ではなく誤りにする | `ConfigResolve` | 積み上げたバイト数と手数は上限を超えない。使い切った状態は戻らない。 |
| `ForceKeyMangling` | `CONFIG_FORCE_` の接頭辞を持つ環境変数の名前を、呼び出し側のバッファに設定のパスとして書く。`_` の並びをひとまとまりとして、`___` を `_`、`__` を `-`、`_` を `.` にする。4 つ以上の並びは、原典のテストが求めるとおり誤りとする（`README.md` の "Optional system or env variable overrides"、`ConfigTest.testEnvVariablesNameMangling`） | `ConfigEnv` | 接頭辞の無い名前は何も生まない。出力の長さは入力の長さ以下である。3 つの並びの規則が成り立つ。 |
| `ListIndexProbe` | `${NAME[]}` について `NAME_0`、`NAME_1`、… を順に調べ、最初に欠けた添字で止まる（`HOCON.md` の "List values from environment variables"） | `ConfigEnv` | 最初の欠けで止まる。集めた数は欠けた添字に等しい。 |
| `OmissionMemory`、`KnownOmission` | 値の無い入れ子のフィールドについて、どの参照どうしが「値が無い」という結果を共有するかと、覚えた結果がいつまで有効かを決める（#3527。公開されている config 1.4.9 の jar で観察した） | `ConfigEnv` | マージの層の被演算子か、そこから辿った先にある参照だけが、結果を共有しない。共有する参照のうち最初の読み手の結果が、そのパスの結果になる。 |
| `IncludePathPolicy`, `PathVerdict` | `include file(...)` の対象についての字面の方針：呼び出し側が許さない限り、絶対パスと、`..` で基準の根より上に出るパスを拒む。判定はどのプラットフォームでも同じである。先頭のスラッシュ、バックスラッシュ、ドライブ（`C:`）は絶対パスとし、`..` は、バックスラッシュが名前を区切る場合も区切らない場合も、根より上に出てはならない。空のパスと NUL バイトを含むパスは、どの方針でも無効とする | `ConfigInclude` | 受け入れたパスは正規化しても根より上に出ない。既定では絶対パスを拒む。許可したときは、構文として正しいパスをすべて受け入れる。 |
| `TargetBase` | `include` 文の名前がどこから始まるか。相対の名前は include した文書から、`file(...)` の名前は基準の根から始まり、無効な名前はどこにも至らない。絶対の名前はそのまま使う（`HOCON.md:1148-1182`） | `ConfigInclude` | include した文書によって対象が変わるのは、`file(...)` の外にある正しい相対の名前だけである。 |
| `IncludeFormat` | include で読み込むファイルの形式を決める（`HOCON.md:1080-1101`） | `ConfigInclude` | 名前が小文字の `.json` か `.conf` で終わるときは、その形式だけを選ぶ。それ以外のときは JSON、HOCON の順に両方を選ぶ。 |
| `FileSelection` | `ConfigFactory` が読むファイルとその構文を決める | `ConfigInclude` | 構文を指定すると、ファイル名はそのままで指定した構文で読み、ベース名ならその構文の拡張子を持つファイルだけを読む。指定のないベース名では JSON、HOCON の順に読む。 |
| `IncludeFinding` | 対象を探した後で、文が何を表すか。文書、空のオブジェクト、誤りのどれかである（`HOCON.md:1051-1072`） | `ConfigInclude` | 読み込みが失敗するのは、必須の対象に文書が無いときだけである。見つけたものは何も落とさない。 |
| `IncludeBudget` | include の深さと読み込んだバイト数の合計に上限を設ける | `ConfigInclude` | 深さとバイト数は上限を超えない。入って出ると深さは元に戻る。 |
| `UrlRule`, `UrlVerdict` | `include url(...)` の文字列が `java.net.URL` にとって URL かどうかを判定する。知っているプロトコル、`jar:` のアーカイブ1つ、フラグメントを除くこと、ユーザー情報、ホストの文字、角括弧の中の IPv6 アドレスとゾーン、ポートの形、`mailto:` の後に空白以外の文字があることを見る | `ConfigInclude` | どのバイト列でも判定が終わる。判定はリスト上の仕様と等しい。 |

## 4. `fraktor-config-port`

ポートは処理を持たない。カーネルが外の世界に届く道を宣言するだけである。

```rust
pub trait EnvProvider {
  /// Returns the variable's value, `Ok(None)` when it is unset. An empty string is a value.
  fn get(&self, name: &str) -> Result<Option<String>, EnvError>;
  /// Lists names with the given prefix, for `CONFIG_FORCE_` overrides.
  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError>;
}

pub trait IncludeResolver {
  /// Resolves an include request the kernel has already validated lexically.
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError>;
}

pub struct IncludeRequest { /* includer origin, target path below the base root, kind, required flag, ordered formats */ }
pub enum IncludeOutcome { Found(Vec<ConfigSource>), Missing }
pub struct ConfigSource { /* origin description, syntax (Conf | Json), text: String */ }
```

`EnvError` と `IncludeError` は、I/O の失敗を「無い」ことと分けて持つ。`HOCON.md` の "Include semantics: missing files and required files" は、どの I/O の誤りを無視してよいかを実装に任せている。ここでの決まりは、無視してよいのは `Missing` だけ、ということである。必須でない include でも、それ以外の失敗はすべて誤りにする。

- `Found` は文書をいくつか持てる。拡張子のない `include "x"` が、`x.json` とその次の `x.conf` を表すためである（§7）。空の並びは `Missing` と同じに扱う。
- カーネルは `IncludeFormat::probes` の結果を `IncludeRequest::formats` でアダプターに渡す。形式が 1 つなら指定された名前のまま読み込み、2 つなら指定された順にそれぞれの拡張子を付けて読み込む。
- `IncludeRequest::target` は、方針が判定したパスそのものである。推測の形では、include した側のディレクトリをカーネルが名前の前に付ける。`file(...)` の対象は、いつも基準の根からの相対である。`HOCON.md` が、この形は include した側からの相対にならないと書いているためである。
- `Json` の文書の規則は、公開されている 1.4.9 の jar の `ConfigSyntax.JSON` が実行時に従う規則と同じである。コメント、引用符のない文字列、置換、`include` 文、`=`、足りないコンマや余分なコンマ、重複したキーを拒む。ただし、RFC 8259 に厳密な構文解析ではない。三重引用符の文字列、`007`・`-01`・`1.`・`-.5` という数、HOCON の空白は、jar と同じく受け付ける（#3637、#3640）。

## 5. `fraktor-config-kernel`

### 5.1 データの形

値の木は、すべての節に出どころを持つタグつき共用体である。

```rust
pub enum ConfigValue {
  Null(Origin),
  Bool(bool, Origin),
  Int(i64, Origin),
  Double(f64, Origin),
  String(String, Origin),
  List(Vec<ConfigValue>, Origin),
  Object(ConfigObject),                // BTreeMap<String, ConfigValue> + Origin; deterministic order
  Unresolved(Unresolved),
}

pub enum Unresolved {
  Substitution { path: ConfigPath, include_keys: usize, optional: bool, list_suffix: bool, origin: Origin },
  Concatenation(Vec<ConfigValue>, Origin),
  DelayedMerge(Vec<ConfigValue>, Origin),   // merge stack, first element wins
  Copied { field: ConfigPath, value: Box<ConfigValue> },   // evaluated in the field that it is written in
}

pub struct Config { root: ConfigObject }   // the query surface
```

`Origin` は共有の説明（`alloc::sync` の `Arc<str>`）と行番号を持つ。`alloc::sync::Arc` はポインタ幅の不可分な比較交換を要する。`thumbv7em-none-eabihf` はこれを持つ。持たない対象は、依存なしの規則を破らずには `portable-atomic` を使えないので、Phase 1 では扱わない。`cfg-std-forbid` の規則の `alloc::sync` の禁止は `src/kernel.rs` と `src/kernel/**` のパスに掛かり、この crate の配置はそのパスを使わない。ドメインの確保しない区間は、カーネルの境界で所有する `ConfigPath(Vec<String>)` になる。

解決済みの木と未解決の木を 1 つの `Config` 型で扱う。取得の関数が `ConfigError::NotResolved` で失敗するのは、求めたパスが未解決の節に触れるときだけである。置換に関わらない値は `resolve()` の前でも読める、という原典の性質（`PublicApiTest.canUseSomeValuesWithoutResolving`）を保つためである。型状態で分ける案（`Config<Unresolved>` と `Config<Resolved>`）は検討し、12 節で退けた。

### 5.2 構文解析

- 字句解析は `&str` の上で動き、`CharClass` で分類する。出どころと誤りのために行番号を追う。
- 構文解析は、`NestingBudget` で上限を設けた明示的なスタックの上で反復する。入れ子ごとに再帰しないので、深い入力は `ConfigError::Parse` で失敗し、呼び出しスタックを溢れさせない。
- 扱う構文（すべて `HOCON.md` の "Syntax" から）：JSON の上位集合、`#` と `//` のコメント、根の波括弧の省略、`:` と `=` の区切り、`{` の前の区切りの省略、省略可能なカンマと改行による区切り、空白の規則、重複するキーのオブジェクトのマージ、引用なしの文字列、三重引用の文字列、文字列・配列・オブジェクトの値の連結、パス式とキーとしてのパス、`${path}` と `${?path}` の置換、`+=` の区切り、`include` の指示。
- include は指示として解析し、`IncludeResolver` を通して処理する。カーネルはファイルシステムに触れない。`Config::parse_source` は、根の文書、リゾルバー、`IncludeOptions` を受け取る。`IncludeOptions` は、パスの方針、include の深さの上限（既定は上流と同じ 50）、include したバイト数の上限を持つ。1 回の読み込みに出てくる文書はすべて同じ解析の予算を使うので、include の数にも上限がある。

### 5.3 マージと解決

- `with_fallback` は `MergeDecision` に従う。未解決の勝者は `DelayedMerge` を作るので、あとの `resolve()` はスタック全体を見る（`HOCON.md` の "Duplicate keys and object merging"、"Config object merging and file merging"）。
- `resolve(options)` は遅延で、節ごとに結果を覚える。処理中の節の `VisitStack` と `ExpansionBudget` を持つ。
- 自分を参照するフィールド（`path = ${path}":/bin"`）は、マージのスタックのうち自分の定義より下の部分である `StackWindow` に対して解決する。`a += b` は `a = ${?a} [b]` に読み替える（`HOCON.md` の "Self-Referential Substitutions"、"The `+=` field separator"）。`ReferenceChain` は、オブジェクトと、参照でたどり着いたリストの中で新しく始まる。その中は最後の値を読むので、元のフィールドへ戻る参照は循環になる。`PathWalk` は、パスについて同じことをする。`${a.k.z}` は `a.k` が参照する先の最後の値を読み、途中で後ろを見るのは、評価中のフィールドだけである。参照先のオブジェクトのエントリは、参照元のフィールドに書いてあるものとして評価する。`a = ${b}` と `b.l` は `a.l = ${b.l}` と同じ意味になる。そのフィールドの層は `ObjectCarriers` が見つけるので、エントリは下の値を 1 回だけ読む。`b = ${a}` と `a = ${a}` があるときの `${b.x}` のように、パスを引く途中で自己参照を通ることがある。`StackExhaustion` はそこで `a` のマージだけを終えるので、`b.x` には `b` の下の層も入る。`a = ${c}` があるとき、`a.x` を引くと、追記 `c.x.z += 6` がフィールドの外へ写される。その中の参照は、写した先でも `c.x.z` を指す。`CopyForm` は、こうした値にフィールドを付けて渡す（`Unresolved::Copied`）。`StackScope` は、読む側の層をそこへ混ぜない。だから、追記は要素を 1 回だけ足す。追記の上に `b = ${b}` があると、検索は `b.x` 自身の定義を見つける（`NamedField::Itself`）。このときはフィールドへの参照を渡すので、追記は 1 か所だけで評価される。検索が最後まで読んだ値（`StackExhaustion::completes`）への参照は、独立したマージのスタックにする。写した先のフィールドの層は読まない。一部だけを解決すると、フィールドの中に、そのフィールドと同じパスの項目が残ることがある。`ReferenceVisits` は、これを循環と区別する。
- 連結は、全体としてだけ値を持つ。`b = {y = 1} ${?a}` を通るパス（`${?b.x}` など）は、先に `b` の全体を解決してから進む。その値は残しておく。値のある層より下に連結があるときも、その連結を解決する。`${?b.x}` が `a` の中にあると、`${?a}` は自分を囲むオブジェクトへ戻る。このとき、省略可能な参照は値が無いものとして扱う。必須の参照はエラーになり、外側の省略可能な参照も、このエラーを取り消さない（`BackReference`）。解決中の連結に当たったパスは、それより上の値を捨てて、下の層を読む。そこにも値が無ければ循環になる（`WholeReading`）。だから、2 つの参照のどちらが消えるかは、先に解決するフィールドで決まる。途中に連結が無いパスは、それが指す 1 つのエントリだけをマージする。そのエントリが、参照を囲むオブジェクトのこともある。たとえば `c = ${a}` があるとき、`a.y` の中の `${?c.y}` がそうである。このとき循環を作るのは `${?c.y}` であり、途中で通る `${a}` ではない（#3668）。
- 木に無い置換は、`ResolveOptions::use_env_fallback` を設定したとき `EnvProvider` を通して環境変数に頼る。木にある値は、`null` であっても環境変数に頼ることを止める（`HOCON.md` の "Substitution fallback to environment variables"）。
- 値の無い入れ子のフィールドは、それを囲むオブジェクトが解決されるまで、同じ名前の環境変数を隠す。解決されたオブジェクトには、そのフィールドがもう無いからである。後から読む参照の結果は、そのパスを最初に読んだ参照の結果で決まる。マージの層の被演算子である参照と、そこから辿った先は、この結果を決めも従いもしない。層に直接書かれたリストとオブジェクトは従う。別の値を置き換えたオブジェクトは、この形では環境変数を隠さない。最上位のフィールドは常に隠す（#3527。公開されている config 1.4.9 の jar で観察した）。
- `ResolveOptions::allow_unresolved` は、解決できない置換を失敗させずにそのまま残す。
- include した文書の中の置換は、`HOCON.md` の "Include semantics: substitution" のとおり、include した位置から見る。構文解析は、`include` 文を持つオブジェクトのパスを置換のパスの前に付け、そのキーの数を `include_keys` に持つ。リゾルバーは、まずパス全体を、次にそのキーを除いたパスを、どちらも根から引く。環境変数は最後で、文書に書かれた名前で引く。最初の位置で循環の一部になった置換は、2 番目の位置へ進まない。これは公開されている 1.4.9 の jar で観察した動作である。評価中のフィールドの下の層を見て何も見つからなかったとき、その答えは、2 番目の位置へ進んだ場合も含めて、そのフィールドの評価の間だけのものである（`CycleCut`）。だから `x = ${?y}, x = { k = 1 }, y = ${?x}` では、include の中でも両方のフィールドがオブジェクトを得る。必須の `y = ${x}` は、jar と同じく、そこでは解決できない。

### 5.4 問い合わせ API

取得の関数はパス式を受け取り、`Result<_, ConfigError>` を返す。

| 取得の関数 | 返すもの | 原典で対応するもの |
|---|---|---|
| `has_path`, `get_is_null` | `bool` | `hasPath`, `getIsNull` |
| `get_string` | `String`（数と真偽は変換する） | `getString` |
| `get_bool` | `bool`（文字列の `true`、`yes`、`on`、`false`、`no`、`off` から） | `getBoolean` |
| `get_int`, `get_long` | 範囲を確かめた `i32`、`i64` | `getInt`, `getLong` |
| `get_double` | `f64` | `getDouble` |
| `get_duration` | `core::time::Duration` | `getDuration` |
| `get_duration_in` | `DurationUnit` 単位の `u64` の数 | `getDuration(path, TimeUnit)` |
| `get_bytes` | `u64` | `getBytes` |
| `get_memory_size` | `MemorySize`（`u128` のバイト数） | `getMemorySize` |
| `get_config`, `get_object` | `Config`, `ConfigObject` | `getConfig`, `getObject` |
| `get_value` | `ConfigValue` | `getValue` |
| `get_list` と `get_*_list` | 各スカラー、時間、大きさの `Vec<_>` | `getList`, `getStringList`, … |
| `entries`, `root` | 葉のパスの反復 | `entrySet`, `root` |
| `render` | `RenderOptions` に従う `String` | `root().render(...)` |

0 以上の整数のキーを 1 つ以上持つオブジェクトは、リストを求められたときと、連結でリストと隣り合ったときに、リストに変わる。ほかのキーは無視し、番号の抜けは詰める（`HOCON.md` の "Conversion of numerically-indexed objects to arrays"）。`CONFIG_FORCE_items_0=a` はこれに頼る。

### 5.5 誤りの形

```rust
pub enum ConfigError {
  Missing { path }, Null { path }, WrongType { path, expected, actual },
  BadValue { path, reason }, BadPath { text, reason },
  Parse { origin, reason }, UnresolvedSubstitution { origin, path },
  Cycle { chain }, NotResolved { path }, ExpansionExceeded { limit },
  Include { origin, reason }, IncludeDenied { origin, verdict },
  IncludeCycle { origin, chain }, IncludeBudgetExceeded { origin, limit },
  Env { reason },
}
```

種類の混ざった連結は、原典と同じく、その値のパスを付けた `WrongType` で読み取りに失敗する。

各列挙子の rustdoc は、原典で対応するものを "Upstream analogue: Lightbend config `ConfigException.Missing`" のように書く。この系の rustdoc では "Mirrors"、"Ported from"、"the original"、"corresponding to" の語句を使わない。ライセンスヘッダーの出どころの分類器はこれらを Pekko 由来の証拠として読むが、これらのファイルは独自に書いたものだからである。出どころの行がある誤りは、すべてその行を持つ（`ConfParserTest.lineNumbersInErrors`）。

### 5.6 Quint のモデルと MBT

各 `.qnt` は、実行層か io-adaptor 層の MBT の登録をちょうど 1 つ持つ。`mbt-replays/` に正の再生と負の対照、`quint-verify/<name>.json` の項目、共有の `scripts/quint_run_fixtures.py` が生成して `crates/<crate>/tests/` に置く fixture である。`tools/syn-check` の `module-examples` が禁じるので、どの crate にも `examples/` ディレクトリは作らない。

| 仕様 | 持ち主の crate | 有限の状態 | MBT の層 |
|---|---|---|---|
| `config_resolution.qnt` | kernel | キー 3 つ、深さ 2 以下のマージのスタック、フィールドの値は {リテラル、必須の置換、省略可能な置換、自己連結、オブジェクト}、環境変数 {無い、有る}、展開の予算 4 以下 | 実行層。メモリ上の `EnvProvider` とともに `Config::resolve` で再生する |
| `config_include.qnt` | kernel | 文書 3 つ、include の辺 {省略可能、必須}、対象の状態 {有る、無い、外に出る、絶対パス}、深さの予算 2 | 実行層。メモリ上の `IncludeResolver` とともに `Config` の解析で再生する |
| `config_include_sandbox.qnt` | adaptor-std | 根と 2 つのディレクトリ、シンボリックリンク 1 つ、許可の印 | io-adaptor 層。実際の一時ディレクトリで再生する |
| `config_load_layering.qnt` | facade | 層 {強制の環境変数、application、reference 1、reference 2}、許可の印、層をまたぐ置換 1 つ | io-adaptor 層。`ConfigFactory::load_with` で再生する |

予算は `docs/guides/testing-and-verification.md` の "Checking Quint Budgets and CI Timeouts" に従う。各 `quint-verify` の項目は `max_steps` 6、`timeout_sec` 60、`full_max_steps` 10、`full_timeout_sec` 90 から始める。数は整数の状態変数で持ち、不変条件の中で `.size()` は使わない。手元で 48 秒を超える仕様は、流し直さずに書き直す。

## 6. `fraktor-config-adaptor-std`

- `FsIncludeResolver::new(root)` は、要求の対象を `root` の下で解決する。推測の `include "x"` では、include した側のディレクトリをカーネルが名前の前に付けてある。`include file("x")` は `root` からの相対である。まずドメインの判定（カーネルの中）を通し、次に正規化して、正規化した根の外にあるパスを拒む。これでシンボリックリンクで外に出るものも捕まえる。`FsIncludeResolver::allow_outside_root()` が明示的な許可である。
- 拡張子の無い対象は `.json`、次に `.conf` を試し、両方あれば両方をマージし、`.conf` を最後に解析する（`HOCON.md` の "Include semantics: file formats and extensions"）。Phase 1 では `.properties` を扱わない。
- `StdEnvProvider` は `std::env::var_os` を読む。UTF-8 でない値は黙って捨てずに `EnvError` にする。名前の比較は、どの環境でも大文字小文字を区別する（`HOCON.md` の "Note on Windows and case sensitivity of environment variables"）。
- アダプタは解析しない。ポートを通して `ConfigSource` の文字列を返すだけなので、依存は `fraktor-config-port` だけである。`ConfigFactory::parse_file(path)` と `ConfigFactory::parse_file_any_syntax(basename)` はファサードに置き、アダプタの読み取りとカーネルの解析を組み合わせる。

## 7. `fraktor-config` のファサード

`ConfigFactory` は、JVM のクラスパスからすべての `reference.conf` を探す仕組みを、決定的で明示的な形に置き換える。

```rust
let config = ConfigFactory::new()
  .register_reference("fraktor-actor", fraktor_actor::REFERENCE_CONF)
  .load()?;                       // std: reads application.conf / application.json from the working directory
```

層の重ね方（優先の高い順）：

1. `CONFIG_FORCE_*` の上書き。`LoadOptions::override_with_env_vars(true)` を設定したときだけ使う。原典は JVM のシステムプロパティ `config.override_with_env_vars` で有効にする。Rust にはシステムプロパティが無いので、API の設定にする。
2. application の層。明示したファイル（`LoadOptions::application_file`）、無ければ設定したディレクトリの `application.conf` と `application.json`。
3. 登録した reference を登録した順に。クラスパスの先頭にあるものが勝つのと同じく、先に登録したものが勝つ。

置換は 2 度解決する。`README.md` の "Note about resolving substitutions in `reference.conf` and `application.conf`" の説明と、公開されている 1.4.9 の jar の動作に従う。

1. すべての reference をマージし、上の層なしで解決できることを確かめる。できなければ読み込みは失敗する。したがって application と `CONFIG_FORCE_` の変数は reference の不足を補えず（`PublicApiTest.referenceConfMustResolveIndependently`）、reference は別の reference の値を読める。Pekko のファイルにはこれが要る。`cluster-sharding/src/main/resources/reference.conf:370` は `${pekko.cluster.singleton}` を読む。この結果は検査だけに使う。設定は既定の `ResolveOptions` で、環境変数にも頼る。
2. 上の層を、解決していない reference に重ね、全体を呼び出し側の設定で解決する。したがって application は、reference の中の置換が読む値も上書きする（`PublicApiTest.applicationConfCanOverrideReferenceConf`）。

登録する reference の文字列には `include` 文を書けない。`ParseOptions` で、ファイルの構文、ファイルが無くてもよいか、include の上限を選ぶ。include されるファイルは、呼び出し側が指定したファイルのディレクトリの下に無ければならない。

`default-features = false` のときファサードは `std` なしで組み立てられ、`ConfigFactory::layer(&application)` を使える。解析済みの `Config` を登録済みの reference に重ね、環境変数は読まない。

## 8. Phase 2：Fraktor への組み込み

- **根の名前空間。** Fraktor のキーはすべて `fraktor { ... }` の下に置く：`fraktor.actor.*`、`fraktor.remote.*`、`fraktor.stream.*`、`fraktor.persistence.*`。`pekko.*` の別名は作らない。Pekko のキーからの対応表は移行の手引きに置き、`docs/pekko-differences/` の項目が名前空間を記録する。
- **feature。** 各ファサードの crate は省略可能な `config` feature を持ち、`std` では既定で有効、`default-features = false` では無効にする。
- **reference のファイル。** 各ファサードは `reference.conf` を持ち、`pub const REFERENCE_CONF: &str = include_str!("../reference.conf");` を公開する。ファイルのキーとコメントは対応する Pekko v2.0.0 の `reference.conf` に由来するので、Pekko の帰属のヘッダーを付ける。
- **入口。** `ActorSystem` は `fraktor-actor-kernel` で定義されているので、ファサードは固有のメソッドを足せない。各ファサードは `config` feature の後ろに拡張トレイト（たとえば `ActorSystemConfigExt::from_config`）を置くので、トレイトをスコープに入れれば issue が書くとおり `ActorSystem::from_config(&config)` と書ける。
- **層の重ね。** ファサードの入口（`ActorSystem::from_config` と、typed、stream、remote、persistence の同等のもの）は、自分の `REFERENCE_CONF` を決まった順に `with_fallback` で重ねる。全体での登録、リンカのセクション、`unsafe` は使わない。
- **写像。** `Config` から `ActorSystemSetup` や typed、stream、remote、persistence の設定への写像は、feature の後ろでファサードの crate に置く。値の検査は既存のカーネルの setup の型に残す。カーネルが `Config` を見ることはない。ただし `fraktor-remote-kernel` と `fraktor-cluster-kernel` だけは、メッセージで届く `Config` を解析する（2.2 節の承認済みの例外）。
- **優先順位。** 明示した setup の値は設定の値より強く、設定の値は reference の値より強い。`config_load_layering.qnt` はこのためにモジュールの reference の動作を得て、`ActorSystem::from_config` で再生する。

## 9. リポジトリへの組み込み

### 9.1 依存の表の強制

いまの検査 `scripts/check_crate_dependencies.py` は Python の CI の台本である。リポジトリの方針では、新しい CI の検査や変更する CI の検査は Rust の `xtask` に移し、純粋な判定は Lean 4 で証明した `xtask` のドメインの crate に、実際のコマンドとの一致は MBT で示す。そこで config の系には、Python に項目を足す代わりに新しい `xtask crate-boundary` のコマンドを用意する。

- 純粋な判定 `boundary_verdict(package_family, dependency_family, kind, optional)` は、依存の無い新しい crate `tools/xtask/crate-boundary-domain` に置き、Lean の対象を持つ。`pr-readiness-domain` や `check-domain` と同じく、既存の `tools/xtask/Cargo.toml` のワークスペースに依存の無いメンバーとして入るので、Aeneas はこれだけを抽出できる。
- `tools/xtask/xtask` の `crate-boundary` サブコマンドは `cargo metadata --no-deps` を読み、すべてのパッケージに、2.2 節の承認済みの 2 つの例外を含めて、2.1 節と 2.2 節を強制する。新しいロックファイルは作らない。9.3 節の順方向仕様の追跡も同じ形にする。`forward-trace-domain` のメンバーと `forward-trace` のサブコマンドで、YAML は `pr-signal-yaml` と同じく `serde-saphyr` 3.1.0（`default-features = false, features = ["deserialize"]`）で読む。
- `.github/workflows/ci.yml` と `scripts/check_pr.sh` は、既存の Python の検査の隣でこれを呼ぶ。これは CI の変更なので、CI の変更のレビューを通す。
- Phase 1 では Python の台本は変えない。`ALLOWED` の表に無いパッケージは `DOMAIN_USERS` に対してだけ確かめるので、config の crate はそのまま通る。
- Phase 2 は違う。`ALLOWED` には `fraktor-actor`、`fraktor-actor-typed-kernel`、`fraktor-stream` の行があり、行に無いローカルの `fraktor-*` の依存は、省略可能なものでも違反になる。そこで Phase 2 の各ファサードのスライスは、その行に config の crate を足す（OD-17）。
- `scripts/select_pr_ci_jobs.py` とその `xtask-domain` の影（`selection.rs`）は、変わったパスを PR の重いジョブに対応させ、知らない `crates/` のパスでは安全側に全部を選ぶ。どの重いジョブも config の crate を組み立てないので、ツールの前提のスライスで `crates/config/*/` を重いジョブなしに対応させる。これが無いと、config の PR ごとに重いジョブ 6 本がすべて流れる。

### 9.2 crate ごとのそのほかの変更

| 場所 | 変更 |
|---|---|
| ルートの `Cargo.toml` | crate を作るスライスで、`members` と `[workspace.dependencies]` に足す。 |
| crate のマニフェスト | `version = "0.0.0"`、`publish = false`、`license.workspace = true`、`exclude = ["**/*.qnt"]`、`[lints] workspace = true`。`LICENSE-APACHE` と `NOTICE` はルートのファイルとバイト単位で同じ写しで、`scripts/check_crate_packaging.py` が確かめる。ルートの `NOTICE` は Pekko の移植を説明しているので、独立に切り出すときに書き直す（OD-15）。 |
| `scripts/check_pr.sh` と `.github/workflows/ci.yml` | どちらも `thumbv7em` の crate を列挙しているので、`no_std` の crate（domain、port、kernel、既定の feature なしのファサード）ごとに、それぞれへ `cargo check --target thumbv7em-none-eabihf` の行を 1 行足す。`check_pr.sh` の行は `in_scope` で絞る。`ci.yml` の行のため、crate を作るスライスは CI の変更になる。 |
| `tools/lean/targets/` | Lean の対象（`ConfigPath`、`ConfigLiteral`、`ConfigConcat`、`ConfigUnits`、`ConfigMerge`、`ConfigResolve`、`ConfigEnv`、`ConfigInclude`）ごとに JSON を 1 つ置き、それぞれ `tools/lean/<src_dir>/<Name>.lean` の根と `<Name>/{Types,Funs,Proofs,Axioms}.lean` を持つ。`lakefile.lean` は対象のディレクトリを読むので変えない。 |
| `quint-verify/` | 仕様ごとに JSON を 1 つ。 |
| `mbt-replays/` | 仕様ごとに正の登録を 1 つと負の対照を 2 つ以上。 |
| `tools/syn-check/cohesion.lock` | 変えない。3.2 節と 10 節の配置はどちらの上限も下回る。 |
| `docs/verification/public-api-coverage.tsv`、`public-api-evidence.json` | 新しい公開の項目ごとに、それを足すスライスで行とプロファイルを足す。 |
| `.github/release_workspace.py` | 変えない。`crates/` の下のライブラリをすべて選ぶので、この系は自動的に同時リリースの組に入る。切り替えまでは `publish = false` のままにする。 |
| `deny.toml` | 変えない。この系は外部の crate を足さない。 |
| PR のジョブの選択 | ツールの前提のスライスで、`scripts/select_pr_ci_jobs.py`、`tools/xtask/xtask-domain/src/selection.rs`、`scripts/select_fast_gates_parity_cases.json` の一致の例に、`crates/config/*/` の規則を 1 つ足す。 |
| `.github/workflows/codspeed.yml` | 変えない。`crates/*/src/**` と `crates/*/Cargo.toml` で動き、`benchmarks/codspeed/Cargo.toml` が宣言するすべての `[[bench]]` を `--locked` で組み立てる。 |
| 独立したロックファイル | `fuzz/Cargo.lock` と `benchmarks/codspeed/Cargo.lock` は、届く config の crate が依存を得るたびに変わる（カーネルがポートを得るときなど）。Phase 2 では、独立したパッケージがファサードの既定の feature を使うところだけロックファイルが変わる。どの feature も有効にしない省略可能な依存は独立したロックファイルに入らないことを確かめた。そのため `fraktor-actor` では `benchmarks/actor-compare/Cargo.lock` と `benchmarks/codspeed/Cargo.lock` が、`fraktor-actor-typed-kernel` では `tools/no-std-reentry-verify/Cargo.lock` が変わる。 |

### 9.3 順方向の仕様

既存の `specs/requirements/<domain>/` は、`tools/requirements-trace` が Pekko v2.0.0 の原典にたどる逆向きの下書きである。この道具は `reverse-draft` と `reviewed` の状態と Pekko の原典のパスしか受け付けない。config の要求は、`HOCON.md` と Lightbend `config` v1.4.9 の試験にたどる順方向の仕様である。`specs/forward/<domain>/` に、同じ 4 つのファイル（`srs.yaml`、`ears.yaml`、`scenarios.feature`、`links.yaml`）と、`pekko` の代わりの `upstream` の区画を置く。新しい `xtask forward-trace` のコマンドがこれを確かめる。Python の追跡の道具は変えない。形式は順方向仕様の概要に書く。

### 9.4 fuzz

fuzz は #983 の共有の仕組みに従う。その仕組みは、ルートのワークスペースから外した独立の `fuzz/` パッケージで、自分の `Cargo.lock` を持つ。定時の `ubuntu-latest` のワークフローで流し、`pull_request` や `merge_group` のゲートでは流さない。

| 対象 | 入るスライス | 入力 | 判定 |
|---|---|---|---|
| `config_parse` | HOCON の中核の構文のスライス | 任意のバイト列。損失のある復号をして渡し、UTF-8 として正しいときはそのままも渡す | panic しない。どの入力も `Ok` か `ConfigError::Parse` で終わる。入れ子、バイト、トークンの予算が守られる。解析の時間は入力の長さに比例するので、libFuzzer の `-timeout` が止まりを見つける。 |
| `config_resolve` | マージのスタックのスライス | `arbitrary` で組んだ、キー 8 つ以下、置換、連結、自己参照からなる構造つきの文書を HOCON の文字列にしたもの | panic しない。どの入力も解決済みの `Config`、`Cycle`、`UnresolvedSubstitution`、`ExpansionExceeded` のどれかで終わる。展開の予算が守られる。手数に上限がある。 |
| `config_include` | include の相対化のスライス | fuzz したメモリ上の include の図 | panic しない。include の深さとバイトの予算が守られる。循環を報告する。 |

fuzz の crate はパスで `fraktor-config-kernel` に依存する。config の fuzz の対象は、#983 がすでに認めているもの（crate を限った `NCSA` のライセンスの例外のもとの `libfuzzer-sys` を含む）を超える外部の crate を `fuzz/Cargo.lock` に足さず、`check_cargo_deny_licenses` を通したままにする。`libfuzzer-sys` と `arbitrary` は `fuzz/Cargo.lock` にだけ現れるので、製品の crate は外部の依存なしのままで、ルートの `Cargo.lock` は変わらない。`scripts/check_cargo_deny_licenses.py` は、`fuzz/` の下のものも含めて、追跡しているすべての `Cargo.lock` をすでに確かめている。

**回帰への戻し。** fuzz が見つけた落ちや止まりは、`cargo fuzz tmin` で縮め、直す PR で `crates/config/kernel/tests/fuzz_regressions/<target>-<short-hash>.bin` として入れる。安定版の Rust の `cargo test`（`fuzz_regressions_test.rs`）が、このディレクトリのファイルをすべて再生し、同じ判定を確かめる。止まりは実時間の打ち切りではなく予算の誤りとして確かめるので、試験は決定的なままである。bug の PR のシフトレフトの節には `Test Strength` と足したファイルを書く。

### 9.5 ベンチマーク

CodSpeed のケースを #984 に従って 1 つ足す。`benchmarks/codspeed/benches/config.rs` が `config/parse_resolve` を足す。置換、連結、マージのスタックを持つ決まった `reference.conf` と `application.conf` の組を、1 つのスレッドで決定的に解析して解決する。計る反復ごとに解決した値を確かめるので、壊れた解決は速い時間として報告されずに失敗する。ベンチマークのパッケージは自分の `Cargo.lock` を持って独立し、パスの依存だけを得る。このケースは、すべての解決の形がそろう `+=` のスライスで入る。

## 10. カーネル、アダプタ、ファサードのモジュールの配置

```text
crates/config/kernel/src/
  lib.rs, config.rs, config_error.rs, parse.rs, value.rs, resolve.rs, include.rs, query.rs, render.rs
  parse/     token.rs, tokenizer.rs, parser.rs, parse_error.rs, path_key.rs, unquoted.rs, multiline.rs
  value/     config_value.rs, config_object.rs, config_list.rs, config_path.rs, origin.rs,
             concatenation.rs, unresolved.rs
  resolve/   resolver.rs, resolve_options.rs, substitution.rs, delayed_merge.rs, self_reference.rs,
             env_fallback.rs, force_overrides.rs
  include/   include_context.rs, include_options.rs, request_for.rs
  query/     conversion.rs, duration_query.rs, size_query.rs, list_query.rs
  render/    render_options.rs, renderer.rs
crates/config/port/src/
  lib.rs, env_provider.rs, env_error.rs, include_resolver.rs, include_request.rs,
  include_kind.rs, include_outcome.rs, include_error.rs, config_source.rs, source_syntax.rs
crates/config/adaptor-std/src/
  lib.rs, fs_include_resolver.rs, sandbox_root.rs, std_env_provider.rs
crates/config/bundle/src/
  lib.rs, config_factory.rs, load_options.rs, parse_options.rs, std_loader.rs
```

いちばん大きいディレクトリは 9 葉（ポートの `src/`）と 7 葉（`parse/`、`value/`、`resolve/`、ドメインの `literal/`）である。同じ接頭辞のいちばん大きい組は 5 葉（ポートの `include_*`）と 4 葉（`value/` の `config_*`）である。どちらの上限（葉 20、接頭辞ごとに 5）も守られるので、`cohesion.lock` の項目は要らない。ポートに 6 つ目の `include_*` を足すときは、専用のディレクトリが要る。

## 11. 方針とライセンス

- **根拠にしてよい資料。** `docs/guides/porting-and-design.md` は、Apache Pekko v2.0.0 の原典、Rust の標準ライブラリ、依存の公開の文書を根拠として認めている。`fraktor-config-*` に限り、Lightbend `config` v1.4.9 の `HOCON.md`、`README.md`、`config/src/test` の下の試験（Apache-2.0、`LICENSE-2.0.txt`、このタグには `NOTICE` が無い）も認めるよう改めた。`config/src/main` を読むことは引き続き禁じる。オーナーはこの改定を 2026-12-18 に承認した（OD-1）。
- **試験のケース。** 適合試験は、原典の各ケースが名指す振る舞いから新しく書く。一覧は fraktor の試験を原典のケースに名前で結ぶ。原典の試験の本体やベクタの一覧は写さない（OD-2）。
- **ヘッダー。** カーネル、ポート、ドメイン、アダプタ、ファサードのファイルは独自に書いたもので、`// SPDX-License-Identifier: Apache-2.0` だけを付ける。Phase 2 の `reference.conf` は Pekko に由来するので、Pekko の帰属のヘッダーを付ける。

## 12. 退けた案

| 案 | 理由 |
|---|---|
| 既存の HOCON の crate に依存する | 系に外部の実行時の依存と `std` を足し、Fraktor の使い方で形が決まる前に API を固めてしまう。 |
| 最初の PR で 5 つの crate の足場を作る | 空の crate は確かめるものの無い水平分割である。各 crate は最初の実際のコードとともに入る。 |
| 型状態 `Config<Resolved>` | 置換に関わらない値を `resolve()` の前に読めなくなる。原典はこれを許し、Pekko の起動もこれに頼る。 |
| issue #974 の決定 1 のとおり `ConfigFactory` を `fraktor-config-adaptor-std` に置く | アダプタがほかのアダプタと違ってカーネルに依存し、ファサードは `module-wiring` が禁じる再エクスポートだけになる。アダプタは std の I/O を持ち、ファサードは層の重ねを持つ（OD-16）。 |
| 時間と大きさを浮動小数点で持つ | Aeneas は浮動小数点を抽出できず、浮動小数点は大きな値で精度を失う。切り捨てつきの正確な小数なら証明できる。 |
| `reference.conf` の全体での自動発見（リンカのセクション、`inventory` 風の登録） | `no_std`、Wasm、`std` で決定的でなく、`unsafe` か外部の crate が要る。 |
| `pekko.*` の別名のキー | 名前空間が 2 つあると、引くたびに 2 倍になり、綴りの誤りを隠す。移行の対応表のほうが安い。 |
| Python の依存の検査と追跡を広げる | リポジトリの方針は、CI の検査の変更を Lean と MBT つきの `xtask` に移すことである。 |

## 13. Phase 1 でしないこと

- `include classpath(...)`。Rust では `include_str!` と `ConfigFactory::register_reference` で置き換える。
- `include url(...)` とすべてのネットワークからの取得。
- Java の `.properties` の解析と混在。`.properties` を探す `include "foo"` も含む。
- `ConfigBeanFactory` と、リフレクション風の結び付け。
- `serde::Deserialize` との結び付け。Phase 2 以降に、省略可能な feature か `fraktor-config-serde` の crate として送る。
- 上書きの層としての JVM のシステムプロパティ、クラスローダーの選択、`ConfigFactory` のキャッシュと無効化。
- `getPeriod` と `getTemporal`。Rust の標準に同等のものが無い `java.time` の型を返す。
- `ConfigDocument` と `ConfigNode` の編集の API。
- 設定の値と出どころの Java の直列化。

## 14. 決定

Phase 0 のレビューで、次の決定はすべて定まった。結果の列が承認された内容である。

| ID | 決定 | 承認された結果 | 対象 |
|---|---|---|---|
| OD-1 | Lightbend `config` v1.4.9 の `HOCON.md`、`README.md`、`config/src/test` を `fraktor-config-*` の根拠として認める | `fraktor-config-*` に限って認める。`config/src/main` は引き続き禁じる。 | Phase 0 の PR |
| OD-2 | 原典の試験の本体やベクタをそのまま移すか、名指す振る舞いから書き起こすか | 書き起こす。ケースの名前でだけ結ぶ。 | 最初の適合試験 |
| OD-3 | 境界と順方向の追跡を新しい `xtask` のコマンドで強制するか、例外として Python の台本を広げるか | 新しい `xtask` のコマンド | 最初の crate の PR |
| OD-4 | Phase 1 で `${NAME[]}` の環境変数のリストの展開を扱うか | 扱う | 環境変数のスライス |
| OD-5 | Phase 1 で `+=` の区切りを扱うか | 扱う | 自己参照のスライス |
| OD-6 | `include required(...)` と拡張子の無い include（`.json`、`.conf` だけ） | 扱う | include のスライス |
| OD-7 | 数で添字づけたオブジェクトをリストに変える | 扱う（`CONFIG_FORCE_items_0` が要る） | リストのスライス |
| OD-8 | `withOnly`、`without`、`atPath`、`atKey`、`withValue`、`checkValid`、`resolveWith` | Phase 2 に送る | なし |
| OD-9 | Phase 1 で `render` と出どころの説明を扱うか | 扱う（Pekko の `log-config-on-start` が要る） | 出力のスライス |
| OD-10 | 負の時間 | `get_duration` は `BadValue` で拒む。`get_duration_nanos` は `i128` を返す。`docs/pekko-differences/1010-config-negative-duration.yaml` に記録する。 | 単位のスライス |
| OD-11 | 1 ナノ秒や 1 バイトより細かい端数 | 正確な小数で 0 の方向へ切り捨てる。原典が 1 単位より細かい丸めの規則を書いていないので、`docs/pekko-differences/1010-config-sub-unit-truncation.yaml` に記録する。 | 単位のスライス |
| OD-12 | `include file(...)` の囲いを既定にするか | 既定で有効、明示的に外せる。`docs/pekko-differences/` に記録する。 | 囲いのスライス |
| OD-13 | リリースの方針 | `publish = false`、版は `0.0.0`、切り出すまでは同時リリースの組に入れる | 最初の crate の PR |
| OD-14 | remote と persistence への組み込み | `fraktor-remote` と `fraktor-persistence` のファサードの crate が `main` に入るまで止める | Phase 2 |
| OD-15 | config の crate の `NOTICE` | `check_crate_packaging.py` が求めるとおり、ルートの `NOTICE` とバイト単位で同じ写し。独立に切り出すときに自分のものを書く。 | 最初の crate の PR |
| OD-16 | `ConfigFactory` と `reference.conf` / `application.conf` の層の重ねを、issue #974 の決定 1 のようにすべてアダプタに置くのではなく、std の I/O をアダプタに、層の重ねをファサードに置く | ファサードに置く（2 節） | ファサードのスライス |
| OD-17 | Phase 2 の `scripts/check_crate_dependencies.py` の `ALLOWED` の行：ファサードごとにデータを直すか、先に検査を `xtask` に移すか | ファサードごとに 1 行のデータを直す | Phase 2 |

OD-1、OD-10、OD-11 はオーナーが 2026-12-18 に承認した。ほかの決定は、Phase 0 の分割計画と CI のレビューで承認された。
