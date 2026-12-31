# 仕様の種別と `xtask spec-kind`

[English](spec-kind.md) | 日本語

Issue #1191 と #2745。#1190 の 2 つの段階である。Quint の仕様はどれも、どの契約を述べているかを示す。`xtask spec-kind` は、種別を宣言しない仕様を拒否し、利用者に見えることと内部のことが混ざった仕様を見つける。種別の宣言に例外の一覧はない。種別を宣言していて、まだ分離していない仕様は、分離するまで一覧に載せておける（5 節）。

```
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind <repository root> [--list]
```

`scripts/check_fast_gates.sh` が毎回の差分でこのコマンドを実行する。実行しなくなると `xtask check-workflows` が失敗する。

## 1. 種別

仕様は、最初の `module` 行より前の 1 行のコメントで種別を宣言する。新しい仕様は版も宣言し、版が全体の書き方を決める（9 節）。

```quint
// spec-kind: interface
module retry { ... }
```

| 種別 | 仕様が述べること |
|---|---|
| `interface` | クレートの利用者が頼れる振る舞い。公開項目の振る舞いで、port の trait の契約を含む。port の trait は公開の拡張点である。 |
| `boundary` | 内部のモジュール境界の契約、またはライブラリクレートでないパッケージ（ツール、examples）の契約。 |
| `impl` | 仕組み。データ構造や実行順を表す状態と、呼び出し側が直接は起こさない手順。 |

`interface` を証明できるのは、公開 API を通した外部の再生だけである。ほかの再生を持つ `interface` の仕様は、示したこと以上を主張している。`boundary` と `impl` の仕様は、どの再生も受け入れる。その代わりに契約に属する。`boundary` の仕様は契約を述べ、`impl` の仕様は契約を守る（4 節）。

この行のない仕様は拒否する。何をモデルにした仕様かは、ツールには文面から分からない。そこで書き手が種別を宣言し、コマンドは再生がそれに見合うかを調べる。

### 1.1 Pekko のソースと意図した違い

新しい仕様と、変更で編集する既存の仕様は、ファイル冒頭のコメントの、種別の行より後、モデルより前に、次の 3 つを書く。

1. 対応する Pekko v2.0.0 のコード。[`pekko-baseline.env`](../../tools/pekko-source/pekko-baseline.env) の commit でのファイルと行で示す。
2. 意図して変えたことと、その理由。
3. 仕様の全体か一部に対応するものが Pekko にないときは、ないこと。

再生は、コードがモデルに従うことを示す。モデルが Pekko に従うことは示さない。Pekko にない仕組みの仕様はすべての検査を通りうる。仕様がそれを書かなければ、違いには誰も気づかない。

この説明は文章である。`// spec-version: 0.2.x` のない仕様では、後で述べる `interface` の仕様の `CAUTION` を除いて、決まった書式もタグもない。0.2.x の仕様の決まった書式は 9 節にある。次の例は `crates/actor/kernel/specs/impl/scheduler_catch_up_impl.qnt` をもとにしている。

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// How one turn of the system's driver catches the scheduler up after a clock jump.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:
// - `schedule` (:223-240) puts a task with a positive delay into a queue.
// - `checkQueue` (:284-305) moves the queued tasks into the wheel.
// - `nextTick` (:331-369) steps one bucket per pass, with no limit, on a thread of its own.
//
// Changed on purpose: a tick budget can limit the ticks of one turn. fraktor runs the
// scheduler inside the system's driver, and a host such as a browser main thread cannot
// preempt a long turn. Without a budget the turn steps every due tick, as Pekko does.
//
// Also changed on purpose: a turn moves an empty wheel to the clock in one step, where Pekko
// steps every empty bucket. Pekko's thread steps the wheel even when no task is scheduled.
// A turn with nothing scheduled does nothing here, so the wheel can fall far behind the
// clock, and stepping the empty buckets would run no task.
//
// The budget itself has no counterpart in Pekko.
module scheduler_catch_up { ... }
```

どこまで違ってよいかは、種別で決まる。

| 種別 | Pekko との関係 |
|---|---|
| `interface` | Pekko の公開の契約に忠実に合わせる。違いには 1 つずつ、オーナーの承認、`CAUTION` の注記、[`docs/pekko-differences/`](../pekko-differences/README.ja.md) の記録が要る。 |
| `boundary`、`impl` | 細部は違ってよいが、Pekko の意味論から離れない。違うところは、コメントに理由を書く。利用者が観測できる違いと、[`docs/pekko-differences/` の管理](../guides/porting-and-design.ja.md)の一覧にある違いには、`interface` と同じ記録が要る。 |

`interface` の仕様の注記は、`CAUTION` という語と何が違うかを英語で書き、同じ段落で承認を `(YYYY-MM-DD, #<issue>)` の形で示す。内部の項目番号や追跡番号は使わない。`xtask spec-kind` はこの形を調べ、`xtask qnt-spec-lint` は記録と突き合わせる（9.6 節）。

ツールの仕様と、Pekko にないモジュールの仕様は、対応するものがないことだけを書く。`crates/edge/kernel/specs/interface/edge_frame_stream_contract.qnt` がその例である。

読んで引用してよいのは、[クリーンルームの方針](../guides/porting-and-design.ja.md)が許すソースだけである。Pekko が JDK を呼ぶところでは、呼び出している Pekko の行を引用し、JDK のソースは引用しない。

独立したレビュアーは、引用された Pekko のコードを仕様と並べて開き、次のことを確かめる。

- 引用した行が基準の commit にあり、仕様がモデルにしたコードである
- 両者の違いがすべて、成り立つ理由とともに書いてある
- Pekko に対応するものがないという主張が正しい
- `docs/pekko-differences/` の記録が要る違いに、記録がある
- `CAUTION` が示す承認をオーナーが出していて、それがこの違いについての承認である

説明がないことと、書かれていない違いは、レビューの指摘になる。`xtask spec-kind` に分かるのは、`interface` の仕様が Pekko のファイルの行を 1 つでも引用しているか（`NO_PEKKO_LINES`）と、`CAUTION` が承認を示しているか（`CAUTION_NOT_APPROVED`）だけである。変更で編集しない既存の仕様は、書き直さない。

## 2. 公開の範囲

公開 API は、公開のライブラリクレートの `pub` 項目のうち、rustdoc に現れるものすべてである。`pub` と宣言され、クレートのルートから `pub mod` のパスで届き、`#[doc(hidden)]` が付いていない。このリポジトリは再エクスポートを禁じているので、ここの規則は再エクスポートに左右されない。

最初のリリースまで、ライブラリクレートはどれも `publish = false` である。それまでは、`crates/` の下のライブラリクレートをすべて公開とみなす。examples のパッケージと `tools/` の下のパッケージは、公開とみなさない。

コマンドは、ルートのワークスペースについては `cargo metadata --no-deps` から、再生が取り込みうるクレート名についてはリポジトリのほかのすべての `Cargo.toml`（`tools/` のワークスペース）から、これを求める。クレートを並べた設定ファイルはない。マニフェストが `crates/<name>/Cargo.toml` で、ルートのワークスペースに属し、ライブラリのターゲットを持つパッケージが、ライブラリクレートである。それ以外はほかのパッケージである。

外部の再生では、`pub` でない項目や届かない項目は `rustc` が拒否する。そのためコマンドは、名指しした項目がどのパッケージのものかと、ソースが `test_support` を使うかを調べる。

コマンドは、再生のソースファイルから決まった語を探す。`#[doc(hidden)]` が別の名前で隠す項目、`mod` や `#[path]` の先の補助モジュールが使うもの、`::name`・`use name as alias`・`extern crate name` と書いたパスの起点は見えない。再生が `interface` を証明している `boundary` や `impl` の仕様も報告しない。これらはレビューで見る。

## 3. 規則

コマンドは、`crates/` の下で git が追跡しているか、これから加えうる `.qnt` をすべて判定する。`specs/` ディレクトリの下にない `.qnt` は、ほかの検査が見つけられないのでエラーにする。種別を宣言するだけでよい仕様が 2 つある。ツールの仕様（`tools/*/specs/**/*.qnt`）と、正の再生がすべて `examples/` にある仕様である。再生のない仕様は MBT のゲートに任せる。ゲートがそれを拒否する（`UNREGISTERED_QNT`）。

コマンドは、`mbt-replays/*.json` の正の再生と、`quint-verify/*.json` に登録した不変条件を読む。

| 事実 | コマンドの読み方 |
|---|---|
| ホスト | リポジトリからの相対パス `source` のディレクトリのどれかが `src` なら `in-crate`（深さは問わず、その下の `tests` も含む）。それ以外は `external`。 |
| 再生が名指しするパッケージ | `target_crate` と、ソースがクレート名をパスの起点に使うリポジトリのパッケージ。起点は、識別子の文字や `:` が前にない `name::` である。 |
| 再生の範囲 | 名指しするパッケージがどれも `crates/` の下のライブラリクレートなら公開。1 つでも違えば内部。 |
| 再生の隠れた項目 | ソースのコメント以外にある `test_support` という語。 |
| 仕様の状態 | 規則のモジュール（4.1 節）と型 `Observation` があれば、その型のフィールド。なければすべての変数。レコードの変数は、フィールドに置き換える。 |
| 再生が名指しする状態 | ソースのコメント以外のすべての語。名前は、そのままの綴りでもスネークケースでも数える。 |
| `CAUTION` の承認 | `(YYYY-MM-DD, #<issue>)`。実在する日付と番号で、語の後ろ、次の `CAUTION` か次の空行の前にある。改行は空白とみなす。 |

| コード | 種別 | 見つかる条件 | 扱い |
|---|---|---|---|
| `INTERFACE_REPLAY_IN_CRATE` | `interface` | 正の再生がクレートの中で動く。その再生がほかのパッケージも名指しするときも、このコードだけを報告する。 | 確実 |
| `INTERFACE_REPLAY_OFF_SURFACE` | `interface` | 外部の再生が、ツールか examples のパッケージを名指しする。行の末尾は `names <package>`。 | 確実 |
| `HIDDEN_ITEM` | `interface` | 正の再生が `test_support` を使う。 | 確実 |
| `NO_CONTRACT_FORM` | `boundary` | 4.1 節の形の契約がないか、契約を検査するものがない。 | 確実 |
| `NO_CONTRACT_ABOVE` | `impl` | モデルが契約に結ばれていない（4.2 節）。 | 確実 |
| `STATE_NOT_SEEN` | `interface` | 状態の一部を、どの正の再生も名指ししない。 | 手がかり |
| `NO_PEKKO_LINES` | `interface` | Pekko のファイルの行を引用していない。Pekko に edge のモジュールはないので、`crates/edge/` は対象外。 | 手がかり |
| `CAUTION_NOT_APPROVED` | `interface` | `CAUTION` と書いてあり、オーナーの承認を示していない（1.1 節）。 | エラー |
| `KIND_UNDECLARED` | すべて | 最初の `module` 行より前に `// spec-kind:` の行がない。 | エラー |
| `PROOF_PART` | すべて | 登録に `proof_part_of` があり、仕様が 4.4 節の規則を破っている。 | エラー |
| `SPEC_KIND_INPUT` | すべて | 入力を読めない。知らない種別、2 つの宣言、一覧の壊れた行、読めない登録・再生のソース・マニフェスト、`cargo metadata` の失敗。 | エラー |

エラーは、どの仕様でも止める。確実な指摘は、一覧に行のない仕様を止める。手がかりは名前だけで判断していて外れることも多いので、新しい仕様を止めない。一覧の規則は 5 節にある。

仕様を止める指摘は、`[CODE] <path>: <detail>` として stderr に出し、続けて `  fix: <hint>` を 1 行出す。1 つでも出せば終了コードは 1、なければ 0 である。読めない宣言があっても止まらないので、1 回の実行ですべてが分かる。

ヒントは、弱い種別に変えることを逃げ道として示さない。実際、逃げ道にもならない。`impl` に付け替えた仕様は契約を守る必要があり、`boundary` に付け替えた仕様は契約を述べる必要があるので、前と同じく行が要る。ツールの仕様については宣言だけを読むので、付け替えはレビューで見る。

`--list` は、仕様ごとに、宣言した種別（なければ `undeclared`）とコード（なければ `-`）を出す。その下に、正の再生ごとに 1 行、ホストと、ライブラリクレートでないパッケージの名前（なければ `-`）を出す。

### 3.1 既存の仕様の種別の決め方

コマンドより前からある仕様の宣言は、#1190 のもとになった分析の一覧（仕様ごとに内容の分類を 1 つ付けたファイル別の表）から、ツールで求めた。分類と種別の対応は次のとおりである。

| 一覧の分類 | 種別 |
|---|---|
| 公開の契約（読んだもの、読んでいないもの、port の adaptor） | `interface` |
| 内部のモジュールの契約 | `boundary` |
| 仕組み | `impl` |
| 契約と仕組みが混ざったファイル | 文面が `pub` 項目の契約を述べていれば `interface`。そうでなければ、両方を述べているので、オーナーが決めるまで `impl` |
| リポジトリのツール | `boundary` |
| 正の再生がない | `impl` |
| 分類を問わず、再生が `interface` を証明する | `interface` |
| ほかのファイルのモデルを具体化するだけのファイル | もとのファイルの種別 |

一覧より新しい仕様は、再生が証明する種別を取る。examples の 8 つの仕様は、公開 API にならない examples のパッケージのプログラムをモデルにしているので、`boundary` である。公開の契約を述べる仕様は、再生がクレートの中で動いていても `interface` のままにする。コマンドを通すために付け替えるのは、名前を変えた例外である。結果は、`interface` が 284、`boundary` が 34、`impl` が 49 である（このコマンドの仕様を含む）。

### 3.2 再生をクレートの外に移す

`INTERFACE_REPLAY_IN_CRATE` か `INTERFACE_REPLAY_OFF_SURFACE` のある仕様は、再生を外部の試験クレートに移し、公開項目だけを名指しすると、指摘がなくなる。その仕様に触れる修正か機能追加が、再生も移す（5 節）。公開 API でモデルを動かせないときは、3.3 節に従う。

### 3.3 公開 API でモデルを動かせないとき

移す必要のある再生が、公開でない項目を通してモデルの手順を動かしていることがある。executor（`Executor::lend`）、アクターセルの状態、ステージの非公開フィールド、制限付きのコンストラクタ、`test_support` などである。移す変更は次を順に試し、最初にうまくいったところで止める。

1. 公開 API でその手順を動かす。たいていの手順には、公開のきっかけがある。メッセージ、公開メソッド、制限付きの項目が代わりをしていた公開の設定である。制限付きの呼び出しを、それに置き換える。
2. 公開のきっかけがなければ、仕様が何を述べているかを確かめる。どの呼び出し側も起こせない手順は、契約ではなく仕組みである。同じ変更で仕様を分ける。利用者が起こす手順と観測するものは、外部の再生とともに `interface` の仕様に残す。仕組みは新しい `impl` の仕様に移す。新しい仕様の宣言と文面は仕組みだけを述べ、クレートの中の再生を引き継ぐ。新しい仕様は、自分の Pekko のソースと意図した違い（1.1 節）を書き、守る契約に結ぶ（4.2 節）。分けた結果、利用者が観測できる手順が `interface` の側から消えるときは、レビューで拒否する。
3. 契約そのものに公開でない項目が要るときは、変更を止めてオーナーに聞く。答えは、Pekko v2.0.0 が公開 API として持つものを、試験とともに新しい公開項目として加えるか、仕様の契約を変えるかのどちらかである。`#[doc(hidden)]` や `test-support` の項目、試験専用のコンストラクタ、弱い種別の宣言は、どれも答えにならない。初めの 2 つは、外部の試験クレートから `rustc` が受け入れても公開 API ではない。3 つ目はリポジトリが禁じている。4 つ目は名前を変えた例外である。

宣言は、最初の SPDX かエディタの設定の行があればその次の行、なければ最初の行に置く。追跡している文書が示す仕様の行番号は、commit を固定したリンクを除いて、1 つ下にずれた。

## 4. 契約

コマンドは決まった 1 行の形を探し、名前は解決しない。別の書き方をした契約は見つからない。モデルが契約を守るかどうかは、quint が調べる（4.3 節）。

### 4.1 契約の形

```quint
// spec-kind: boundary
module message_queue_rules {
  type Contract = { arrival: int -> int, accepted: int, left: int, closed: bool, outOfOrder: bool }

  pure def fresh(messages: Set[int]): Contract = ...
  pure def enqueue(c: Contract, m: int): Contract = ...
  // `m` leaves the queue as the message number `place`.
  pure def leave(c: Contract, m: int, place: int): Contract =
    { ...c, left: c.left + 1, outOfOrder: c.outOfOrder or c.arrival.get(m) != place }

  pure def contractHolds(c: Contract): bool =
    and { not(c.outOfOrder), c.closed implies c.left == c.accepted }
}
```

コマンドが求めるのは次の 3 つである。

1. `var`・`action`・`run` のないモジュール `<x>_rules`。
2. その中の、最初の引数を使う `pure def contractHolds(...)`。いつも真になるものは、何も約束しない。
3. 契約を検査するもの。規則だけのファイルには、それに結ばれた `impl` の仕様が要る。自分で手順を持つ `boundary` の仕様は、`contractHolds(...)` か `val contractKept = contractHolds(...)` を、`quint-verify/` に登録した不変条件に加える。

ほかに 2 つ、コマンドは調べないが、そうするとよいことがある。

- 規則を独立したファイルに置く。MBT のゲートはライブラリとして扱うので、登録も再生も要らない（[MBT の定義とゲート](mbt-definition-and-gate.ja.md)）。
- 契約の状態は、大きさの決まった map、数、フラグで持つ。大きくなるリストや集合は `quint verify` を遅くする。破った約束はフラグに残し、実行の最後の状態でも分かるようにする。

### 4.2 内部のモデルの結び方

`0.2.x` の仕様は、これに代えて、1 つの状態レコードに契約の状態を持つ（9.3 節）。

```quint
// spec-kind: impl
module unbounded_queue {
  import message_queue_rules as contract from "./message_queue_rules"

  var s: State
  var seen: contract::Contract

  action enqueue(m: int): bool = all { s' = ..., seen' = contract::enqueue(seen, m) }

  invariant contractKept = contract::contractHolds(seen)
  val invariant = and { contractKept, ... }
}
```

1. `import <x>_rules as contract from "<file>"` を 1 行書く。ファイルは、4.1 節の規則を持つ `interface` か `boundary` の仕様である。
2. モデル自身の状態を持つモジュールに、型 `contract::Contract` の変数を 1 つ置く。独立した変数にするのは、それがどうなるかを書かないアクションを quint が拒否するからである。レコードのフィールドを書き忘れても、quint は気づかない。
3. `invariant contractKept = contract::contractHolds(<variable>, ...)` を 1 行書く。Quint 0.35.0 は、`invariant` を `quint run` の手順ごとに調べ、`val` は名指しされたところでだけ調べる。
4. `quint-verify/` に登録した不変条件に `contractKept` を加える。`and { ... }`、`all { ... }`、`... and ...` の項にする。
5. ファイルのほかのモジュールは、`import <model>.*` でモデルを取り込む。名前を付けてよいのは登録した主モジュールだけで、その不変条件は `<name>::contractKept` を加える。名前を付けて取り込んだモデルの `contractKept` を、quint は調べない。

モデルは最も近い契約に結ぶ。実装する trait の契約か、その内側にある境界の契約である。契約の隣でモデルの手順を繰り返す 2 つ目のモジュールは、結んだことにならない。再生は元のモデルを動かすので、写しで抜けた手順には誰も気づかない。

契約を加えると `quint verify` は遅くなる。どれだけ遅くなるかは書き方で決まる。外から見えることを、アクションごとに 1 行で書く。何も見せない手順では、変数をそのままにする。2 つの契約の呼び出しの間の状態には、`val` で名前を付ける。`unbounded_queue` では、呼び出しの引数の中にほかの呼び出しを書くと、命令数が契約のないモデルの 3.6 倍になり、状態に名前を付けると 1.3 倍で済んだ（7 手順、quint 0.35.0）。

### 4.3 契約を検査するもの

| 検査 | 契約を見るとき |
|---|---|
| `quint run` による再生 | すべてのトレースの手順ごと |
| `quint test` による再生 | `run` が不変条件を期待するところだけ。宣言した `invariant` は無視する |
| 固定した fixture の再生 | 見ない |
| Apalache と `quint` のジョブ | 上限の中で `step` が届くすべての状態 |

そこで、正の `run` はどれも `.expect(... invariant)` で終える。契約がすべての約束を挙げているか、約束が十分に強いか、手順が実際に起きたことを契約に伝えているかは、どの検査も示さない。レビューがその行を読む。

モデルの壊れた版は、契約も破ることが多い。すると、実装がトレースを拒否する前に quint が止まる。そのため、壊れた写しを書く試験は、契約のファイルも写し、写しの `invariant` を `val` に変える。

### 4.4 1 ステップ帰納法の証明の部分

1 回の `quint verify` で終わらない 1 ステップ帰納法は、部分に分けられる（#3212）。部分は `impl` の仕様で、親のアクションの一部を 1 ステップだけ進める。モデル、状態、シナリオ、再生は親のものである。`quint-verify/` の登録に親を書く。

```json
{
  "spec": "crates/actor/kernel/specs/impl/task_slot_cancel_impl.qnt",
  "main": "task_slot_cancel_impl",
  "invariant": "invariant",
  "max_steps": 1,
  "full_max_steps": 1,
  "proof_part_of": "crates/actor/kernel/specs/impl/task_slot_impl.qnt"
}
```

`crates/actor/kernel/specs/impl/task_slot_cancel_impl.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The cancellation of a task: one part of the proof by induction for `task_slot_impl`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: those of `task_slot_impl`.
module task_slot_cancel_impl {
  import task_slot_rules as contract from "../boundary/task_slot_boundary"
  import task_slot_impl as model from "./task_slot_impl"

  // fraktor-added: any state of the parent in which this part may take its step.
  action init: bool = model::init

  // fraktor-added: the actions of this part.
  action step: bool = model::cancel

  // fraktor-added: the invariant of the parent.
  val invariant: bool = and {
    contract::contractHolds(model::state.seen),
    model::invariant,
  }
}
```

`xtask spec-kind` と `xtask qnt-spec-lint` が仕様を部分として扱うのは、次のすべてが成り立つときだけである。

1. `quint-verify/<仕様の名前>.json` が、その仕様のただ 1 つの登録である。`proof_part_of` は、実在する別の `.qnt` ファイルの正規化したパスである。`max_steps` は `1` で、`full_max_steps` もあれば `1` である。
2. 親にも、自分の名前の登録が 1 つだけある。その登録に `proof_part_of` はない。
3. 両方とも `impl` の仕様である。`interface` と `boundary` の仕様の約束は、1 つのファイルに置く。
4. 部分は、親のファイルを直接 import する。
5. 部分は `var` も `run` も宣言しない。`var` のあるファイルのうち、親が import しないものを import しない。

キー `proof_part_of` があれば、値が何であっても部分の宣言になる。規則が 1 つでも破れていれば、ふつうの仕様の規則をすべて満たしていても、両方のコマンドが `[PROOF_PART]` と `error[qnt-spec-lint/proof-part]` で拒否する。一覧の行があっても通らない。

正しい部分がほかの `impl` の仕様と違うのは、次の 2 点である。

- `qnt-spec-lint` は、`type State`、`var state`、`run` を求めない。9 節のほかの規則はすべて当てはまる。
- `spec-kind` は、自分の状態による結びの代わりに、親の結びを求める。親が契約を守っていなければ、親の行が一覧にあっても、部分は `NO_CONTRACT_ABOVE` になる。部分は親と同じ契約を import し、登録した不変条件に `contract::contractHolds(<親に付けた名前>::<親の契約の状態>, ...)` を加える。この項がなければ、証明は契約に及ばない。

親の再生については、MBT のゲートに別の規則がある。`init` が不変条件を満たすすべての状態を含むか、部分を合わせると親のすべてのステップになるかは、どのコマンドも調べない。上の `init` はひな形のただ 1 つの初期状態で、帰納法にはなっていない。レビューがその行を読む。

## 5. 一覧

`docs/verification/spec-separation.lock` は、`crates/` の仕様のうちまだ分離していないものを、1 行に 1 つ、パスの順に並べる。

```
crates/actor/bundle/specs/old_model.qnt
crates/actor/bundle/specs/new_model.qnt  # <the reason>
```

このファイルは、`quint verify` の登録の近くに置く。`tools/xtask/` の下に置くと、行を消す修正のたびにワークスペース全体が検査の対象になる。

`main` にある仕様について、一覧は短くなるだけである。載っている仕様に触れる修正か機能追加が、仕様を分離して行を消す。仕様を分離するだけの Pull Request は出さない。

| 規則 | コード |
|---|---|
| 確実な指摘のある仕様には行がある。 | 指摘のコード |
| エラーは、行があっても許されない。 | エラーのコード |
| 行は指摘に対応する。仕様がなくなるか、指摘がなくなれば、行も消す。 | `ROW_UNUSED` |
| それ以外では消さない。手がかりが 1 つあれば残す。 | `ROW_REMOVED` |
| base に行なしである仕様には、行を足さない。 | `ROW_ADDED` |
| 新しい行には理由があり、行は理由を持ち続ける。 | `REASON_MISSING` |
| どの行も `<path>` か `<path>  # <reason>` で、順に並び、パスごとに 1 つである。空の理由と壊れた理由はエラーになる。 | `SPEC_KIND_INPUT` |
| base にあるファイルは、行がなくても残す。 | `LIST_GONE` |

base は、`xtask mbt-replay-policy` が比べる commit である。Pull Request ではマージコミットの最初の親、マージキューでは `MBT_BASE_SHA`、開発者のマシンでは `main` との merge base になる。CI で base がないのはエラーである。base に一覧がなければ比べるものがない。これは一度だけ起きる。

### 5.1 新しい仕様を一覧に載せてよい場合

新しい仕様は、最初から分離して書く。理由を書いて行を足してよいのは、次の場合だけである。

- 緊急のバグ修正と一緒に入る。
- 開いている別の Pull Request が契約を変えている。理由にその Pull Request を書く。
- 契約を結ぶと `quint verify` が制限時間に収まらない。理由に測った時間を書く。代わりに手順の数を減らさない。
- 一覧にある仕様が移った。理由は `moved from <old path>` とし、古い行は消す。

ほかは理由にならない。「契約がまだない」は理由ではない。契約を書く。Pekko との違いも理由ではない。オーナーに相談する。コマンドは、理由があることを調べて表示する。それがこのどれかに当たるかは、レビューが決める。

### 5.2 実行時の出力

実行のたびに、次の行を stderr に出す。伝えることのない行は出さない。

- 行ごとに `warning[unseparated-spec]: <path>: <codes>`。
- 行の数。確実な指摘のあるもの、手がかりだけのもの、理由のあるものに分ける。
- 利用者に見える、Pekko との恒久の違いの数。[`docs/pekko-differences/`](../pekko-differences/README.ja.md) の項目のうち、open でなく、`api_visible: false` と書いていないものである。
- 新しい行とその理由。
- 載っている仕様のうち、このツリーが変更して、一覧に残したもの。コメントと import は変更に数えない。
- 新しい内部の仕様とその長さ。

最初のもの以外は `warning[spec-kind]` で始まり、GitHub Actions では `::warning::` の注釈にもなる。行がなくなると、一覧とその規則を消すように求める（`warning[empty-spec-separation-lock]`）。

## 6. 証明するものと試験するもの

| 部分 | 確かめる方法 |
|---|---|
| `tools/xtask/spec-kind-domain` の関数 | Aeneas で抽出したコードに対する Lean 4（`tools/lean/tooling/SpecKind.lean`）、Quint のモデル、その再生 |
| どのファイルを判定するか、その宣言の行 | 試験だけ：再生、`every_spec_of_a_crate_is_judged`、`spec_kind_reads_headers_and_kinds`、`spec_kind_reads_the_header_of_a_tool`、`spec_kind_fails_closed_on_a_missing_input` |
| `mbt-replays/`（正の登録だけ）、`cargo metadata`、ほかのマニフェストの読み取り | 試験だけ：再生（別のワークスペースにあるツール）、`spec_kind_names_a_tool_outside_the_root_workspace`、`spec_kind_skips_negative_registrations` |
| 再生のソースがパスの起点に使うクレート名 | 試験だけ：再生（ライブラリでないパッケージは `use` からだけ来る） |
| ホスト | 試験だけ：`spec_kind.qnt` の再生が、`src/` の直下、2 段下、`src/tests/` にソースを書く |
| API の仕様とその再生が示すもの | 試験だけ：`an_api_spec_shows_what_no_user_can_see`、`an_internal_spec_has_no_further_duty` |
| 4 節の形 | 試験だけ：`a_boundary_spec_checks_its_contract`、`a_contract_that_promises_nothing_ties_no_model`、`a_model_may_keep_its_contract_in_these_forms`、`a_model_that_is_not_tied_says_which_piece_is_missing` |
| 4.4 節の証明の部分について、登録と本文から読み取ること | 試験だけ：`proof_part_boundary.qnt` の再生と `tools/xtask/tests/proof_part.rs`。どちらも両方のコマンドを試す。読み取った内容の判定（`spec-kind-domain::proof_part` の `judge_part`）は `tools/lean/tooling/SpecKind/ProofPart.lean` で証明する |
| 一覧の行と base | 試験だけ：`spec_separation.qnt` の再生、`every_line_of_the_list_is_a_path_or_a_path_with_a_reason`、`ci_needs_a_base_to_compare_the_list_with` |
| 実行時の出力 | 試験だけ：`spec_separation.qnt` の再生（行）、`a_run_prints_every_row_and_the_totals`、`a_change_of_a_listed_spec_is_named`、`an_empty_list_asks_to_be_deleted_with_its_rules` |

1 つの仕様とその行についての判定は、すべてドメインのクレートにあり、証明してある。一覧のファイルが残ること（`LIST_GONE`）はコマンドの中の 1 つの条件で、モデルとその再生が確かめる。読み取りは adaptor のコードで、[Lean のガイド](../guides/lean-aeneas.ja.md)の免除の分類 3 に当たる。fast gates は `quint` を入れないので、コマンドは `quint` の CLI を呼ばない。

コマンドが知らない `target_crate` は、ほかのパッケージとして数える。ソースにある、リポジトリのパッケージでないクレート名（`std`、`tokio`）は、何も名指ししない。

| Lean の定理 | 内容 | Quint |
|---|---|---|
| `interface_needs_black_box` | `replay_verdict .Interface h s = ok .Allowed ↔ h = .External ∧ s = .Public` | `interfaceNeedsExternal`、`interfaceNeedsLibraries` |
| `weaker_kinds_admit_all` | `k ≠ .Interface` なら `replay_verdict k h s = ok .Allowed` | `replayFindingsEarned` |
| `library_crate_public` | `package_surface` は、ライブラリクレートを `Public` に、ほかのパッケージを `Internal` にする | `surface` |
| `replay_surface_spec`、`one_internal_item_denies_interface` | 範囲が `Internal` になるのは、内部の項目が 1 つでもあるときに限る。そのような項目が 1 つあれば、外部の interface の再生を拒否する | `surface`、`interfaceNeedsLibraries` |
| `undeclared_rejected` | 種別を宣言した仕様だけが、宣言の検査を通る | `everySpecDeclared` |
| `hint_total` | `Allowed` にヒントはなく、拒否には必ずある | すべてのコードに `fix:` の行がある |
| `sign_counts_by_kind` | 契約がないことは `boundary` と `impl` だけで数え、ほかの兆候は `interface` だけで数える | `SHAPES` の各形の種別 |
| `finding_weights`、`spec_weight_spec` | 指摘はどれも、エラー、確実、手がかり、なしのどれかで、仕様の重さは最も重い指摘の重さである | `ERRORS`、`certain`、`HINTS` |
| `judged_by_the_rule` | どの指摘の列、どの行、どの base でも、仕様が通るのは 5 節の規則（`Passes`）を満たすときに限る | 1 つの変更についての、すべての不変条件 |
| `no_row_for_a_spec_of_the_base` | base に行なしである仕様は、行を足すと通らない | `noRowForASpecOfMain` |
| `certain_finding_needs_a_row` | 確実な指摘のある仕様は、行がなければ通らない | `certainNeedsARow` |
| `row_without_a_finding_fails` | 仕様がなくなるか指摘がなくなった行は通らない | `everyRowStandsForAFinding` |

## 7. Quint のモデルと再生

どちらのモデルも `// spec-kind: boundary` を宣言する。ライブラリクレートでないツールをモデルにしているからである。

### 7.1 種別と再生

`tools/xtask/specs/spec_kind.qnt` では、リポジトリは `impl` を宣言した 2 つの仕様から始まる。

| Quint | Rust |
|---|---|
| `specs`（パスごとに `absent`、`none`、または種別） | `.qnt` のファイルとその `// spec-kind:` の行。`spec_kind::specs` が読む |
| `replays`（`spec`、`host`、`extra`）：再生は `lib-a` と、多くてもう 1 つのパッケージを名指しする | `mbt-replays/*.json`（`spec`、`source`、`target_crate`）とソースが使うクレート。`spec_kind::replays` が読む |
| `LIBRARIES` | `cargo metadata` でライブラリのターゲットを持つ `crates/` の下のパッケージ |
| `surface`、`replayCode` | `package_surface`、`replay_surface`、`replay_verdict` |
| `found`（宣言の部分） | `header_verdict` |
| `violations`、`passes` | stderr の `[CODE] <path>:` の行と終了コード |
| `addSpec`、`annotate`、`addReplay` | 仕様のファイル、その宣言（`none` は消す）、ソース付きの正の登録を書く |

`tools/xtask/tests/spec_kind_mbt.rs` は、トレースの状態ごとに、独立したディレクトリにリポジトリを書く。どのリポジトリにも、Cargo のワークスペース（`crates/lib-a`、`crates/lib-b`、`examples`）、別のワークスペースのツール（`tools/demo-tool`）、仕様、登録とそのソースがある。登録の `target_crate` はどれも `lib-a` で、ソースはもう 1 つのパッケージを `use` だけで名指しする。`boundary` と `impl` の仕様は契約を挙げないので、一覧にその行がある。試験は、それに対して実際のバイナリを動かし、通ったかどうかと `(code, path)` の組の集合を、手順ごとにモデルと比べる。このモデルの `Verdict` の値に再生されないものがあれば、`spec_kind_traces_cover_every_verdict` が失敗する。

トレースは `tools/xtask/examples/spec_kind_trace.rs` が作る。固定した版の `quint test` を、モデルと 3 つの変異に対して実行する（`--check` は書かずに比べる）。負の対照はどれも、run、手順、コマンドだけが出す報告の項目を確かめる。

| 負の対照 | モデルの変異 | 最初の食い違い |
|---|---|---|
| `interface_accepts_in_crate` | interface の仕様が、クレートの中の再生を受け入れる | `inCrateInterfaceTest[2]`：`INTERFACE_REPLAY_IN_CRATE crates/lib-a/specs/a.qnt` |
| `interface_accepts_non_library` | どの再生も公開とみなす | `examplesInterfaceTest[2]`：`INTERFACE_REPLAY_OFF_SURFACE crates/lib-a/specs/b.qnt` |
| `undeclared_accepted` | 宣言のない仕様が通る | `undeclaredTest[1]`：`KIND_UNDECLARED crates/lib-b/specs/c.qnt` |

範囲は、仕様のパスが 3 つ、パッケージが 4 つ（ライブラリクレート 2 つ、examples、ツール）、両方のホスト、3 つの種別である。再生は `lib-a` と、多くてほかの 1 つのパッケージを名指しする。これで Apalache が制限時間に収まる。再生ごとにパッケージの集合を持たせると、4 手順で 110 秒を超えた。`quint-verify/spec_kind.json` は 6 手順（全体の実行では 8）にしている。共有のマシンで測ると、Apalache は 6 手順で 14 秒、8 手順で 28 秒かかり、10 手順の標本 5,000 個の `quint run` は違反を見つけなかった。

### 7.2 一覧

`tools/xtask/specs/spec_separation.qnt` は、2 つの仕様と一覧を持つツリーを、編集とマージを通して追う。`main` は一覧なしで始まる。仕様は、コマンドがその中に見つけるものを表す形に縮めてある。

| Quint | Rust |
|---|---|
| `main`、`tree`（パスごとの形と行、一覧のファイルの有無） | git のリポジトリの最後の commit と作業ツリー |
| `SHAPES`（それぞれの形のコード） | その形の実際の仕様と再生に対する `spec_kind::findings` |
| `codesAt` | `spec_verdict` |
| `reported`、`passes` | stderr の `[CODE] <path>:` の行と終了コード |
| `warnings` | `warning[unseparated-spec]` の行 |
| `writeSpec`、`writeRow`、`removeList`、`merge` | 仕様を再生とともに書く、一覧を書く、一覧を消す、`git commit` |

`tools/xtask/tests/spec_separation_mbt.rs` は、名前の付いた 7 つの run をすべて、quint-connect で実際のコマンドに対して再生する。コマンドは base をリポジトリの `main` から読む。run はすべてのアクションを通り、すべてのコードを見せる。負の対照はどれも、1 つの規則が報告するものを、その規則のないコマンドのように隠す。そして、手順、出来事、そこで欠ける指摘を確かめる。

| 負の対照 | 最初の食い違い |
|---|---|
| `rejects_a_command_that_accepts_an_unlisted_spec` | `firstListTest[0]`、`Started`：`HIDDEN_ITEM` |
| `rejects_a_command_that_accepts_a_row_for_a_spec_of_main` | `shrinkingListTest[7]`、`Listed`：`ROW_ADDED` |
| `rejects_a_command_that_accepts_a_row_without_a_finding` | `shrinkingListTest[3]`、`Wrote`：`ROW_UNUSED` |
| `rejects_a_command_that_accepts_a_removed_row` | `hintsTest[4]`、`Listed`：`ROW_REMOVED` |
| `rejects_a_command_that_accepts_a_row_without_a_reason` | `firstListTest[4]`、`Listed`：`REASON_MISSING` |
| `rejects_a_command_that_skips_a_line_it_cannot_read` | `brokenRowTest[1]`、`Listed`：`SPEC_KIND_INPUT` |
| `rejects_a_command_that_accepts_a_missing_list` | `listGoneTest[3]`、`RemovedList`：`LIST_GONE` |
| `rejects_a_command_whose_rows_excuse_a_difference_from_pekko` | `errorsTest[4]`、`Listed`：`CAUTION_NOT_APPROVED` |
| `rejects_a_command_that_prints_no_warning` | `firstListTest[1]`、`Listed`：`HIDDEN_ITEM` の警告 |

範囲は、仕様が 2 つ、形が 14、行の形が 4 つである。`main` の履歴に上限はない。`quint-verify/spec_separation.json` は、不変条件を満たすすべての状態から 1 手順を調べる（`spec_separation_induction`）。そのため、変更とマージの回数を問わず証明になる。Apalache は 14 秒かかる。

## 8. 所有クレートの `specs/{interface,boundary,impl}/` への配置と命名（#2782）

`crates/` の下の Quint の仕様は、配置と命名の 3 つの規則に従う。

1. **所有クレート**：`.qnt` は、モデルにした型と実装を持つクレートの `specs/` の下に置く。kernel の仕様は `crates/<group>/kernel/specs/`、バンドルが持つ仕様は `crates/<group>/bundle/specs/`、adaptor は `crates/<group>/adaptor-*/specs/`、typed の仕様は `crates/<group>/typed/specs/` である。`crates/<group>/bundle/specs/` の下では、**3 つの種別のどれも**（`interface`、`boundary`、`impl`）、正の再生が別のクレートだけを対象にしておらず、ファイル名の幹が `crates/<group>/bundle/src/**` の実在する末端の実装モジュールに一致するときに限って許す（`lib.rs`、`mod.rs`、`tests.rs`、`*_test.rs` と、`adaptor.rs` や `dsl.rs` のようなモジュールをつなぐだけの親は除く。`<prefix>_<group>_bundle.rs` があるときは `<group>_bundle` も認める）。バンドル以外の `boundary` と `impl` の仕様で、正の再生が別のライブラリクレートを対象にするものは、そのクレートに置く。
2. **種別のサブディレクトリ**：クレートの `specs/` を、`// spec-kind:` に合わせて 3 つに分ける。
   - `specs/interface/`（`// spec-kind: interface`）
   - `specs/boundary/`（`// spec-kind: boundary`）
   - `specs/impl/`（`// spec-kind: impl`）
3. **ファイル名の接尾辞**：
   - `interface` の仕様は `_contract.qnt` で終わる
   - `boundary` の仕様は `_boundary.qnt` で終わる。規則だけのものは `_rules.qnt` でもよい（9 節）
   - `impl` の仕様は `_impl.qnt` で終わる

`xtask spec-kind` は、これらの規則（`SPEC_LAYOUT_SUBDIR`、`SPEC_LAYOUT_FILENAME`、`SPEC_OWNING_CRATE`）を、減る方向にしか動かないラチェット `docs/verification/spec-layout.lock` とともに守らせる。
- `docs/verification/spec-layout.lock` に載っていて変更していない仕様は、実行のたびに、ファイルごとの `warning[spec-layout]` を stderr に、まとめの `::warning title=spec-layout::` を 1 つ GitHub Actions に出す。
- 規則に合わない仕様を新しく加えるか変更すると、エラーになる（載っている仕様の変更は `SPEC_LAYOUT_TOUCHED`。import の向き先を変えて、解決した先の内容が変わる場合も含む）。
- 行の追加（`LAYOUT_ROW_ADDED`）、移行や削除が済んだ行の残り（`LAYOUT_ROW_UNUSED`）、行の重複や並びの乱れ（`LAYOUT_LOCK_INVALID`）、ラチェットが有効な間のファイルの削除（`LAYOUT_LOCK_GONE`）は、エラーになる。
- `docs/verification/spec-layout.lock` の行がなくなると、`xtask spec-kind` は `warning[empty-spec-layout-lock]` を出し、ファイルとラチェットのコードを消すように促す。

内容を保つだけの移動と改名（コメントを除いた字句、推移的な import、`spec` 以外の `quint-verify/*.json` の登録がどれも同じもの）では、`quint-pr-specs` が `quint typecheck` だけに縮め、Apalache による全体の検証は行わない。これは検証の費用だけの話である。移動が `spec-version` のラチェットの行にどう影響するかは 9.1 節にあり、そこでは仕様のすべてのバイトを比べる。

### 8.1 1 つのサブシステムの仕様が共有する型（#3071）

同じサブシステムの複数の仕様が、同じドメインの型を使うことがある。監督の指示（directive）や ask の結果がその例である。そのような型の定義は 1 つにする。

- **定義はサブシステムごとに 1 つ**：直和型やレコード型の完全な形を、そのサブシステムにすでにある契約のモジュールに 1 回だけ書く。`<base>_rules` モジュールに置いてもよい。同じサブシステムのほかの仕様は、モジュール名を示して import する（`import supervision_types.* from "./guardian_strategy_contract"`）。同じ名前でも別の名前でも、写しを書かない。
- **リポジトリ全体のファイルは作らない**：`common.qnt` や `specs/common/` を加えない。import されるファイルを変えると、それを import するすべての仕様が `quint verify` の対象になり、`itf-cache/` のそれらの項目もすべて古くなる。import はサブシステムの外に広げない。
- **使わない値も含めてすべて書く**：モデルを小さくするために、写しから値を省かない。代わりに入力を絞る。`nondet` が選ぶ集合か、アクションのガードで絞る。
- **`_` のない `match`**：import する仕様はそれぞれ、import した直和型のすべての値を挙げる `match` を少なくとも 1 つ持ち、範囲外の値がどうなるかをそこで述べる。値が増えると、どの仕様も、その値の扱いを決めるまで型検査に失敗する。
- **ドメインの型にない値には、別の型を作る**：その値が要る仕様の中で、共有の型を包む。`actor_termination_core` には `type Answer = ByDefault | Decides(Directive)` がある。「decider が原因に一致しない」は Pekko の directive ではないからである。

| モジュール | ファイル | 型 | import する側 |
|---|---|---|---|
| `supervision_types` | `crates/actor/kernel/specs/interface/guardian_strategy_contract.qnt` | `Directive` | `guardian_strategy`、`supervisor_strategy`、`supervisor_hierarchy_stress`、`actor_termination_core` |
| `ask_types` | `crates/actor/kernel/specs/interface/ask_start_contract.qnt` | `Asker`、`Recipient`、`Outcome` | `ask_start`、`ask_await`、`ask_pipe_timeout`、`explicit_ask` |
| `stream_hub_types` | `crates/stream/kernel/specs/interface/partition_hub_contract.qnt` | `Signal`、`End`、`Delivery` | 3 つのハブの契約とモデル |
| `stream_hub_impl_types` | `crates/stream/kernel/specs/impl/partition_hub_impl.qnt` | `LastAction` | `partition_hub_impl`、`broadcast_hub_internals` |
| `system_message_types` | `crates/actor/kernel/specs/impl/mailbox_scheduling_impl.qnt` | `SysMsg` | `mailbox_scheduling`、`system_replay_tail`、`bubble_walker` |
| `fsm_timer_types` | `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` | `TimerMode` | `fsm_timing`、`fsm_timing_replay`、`fsm_timer_cadence` |
| `typed_delivery_chunked_rules` | `crates/actor-typed/kernel/specs/interface/typed_delivery_chunked_contract.qnt` | `Asked` | `typed_delivery_chunked_contract`、`typed_delivery_only_flow_control` |
| `durable_producer_queue_rules` | `crates/actor-typed/kernel/specs/interface/durable_producer_queue_contract.qnt` | `Qualifier` | `durable_producer_queue_contract`, `typed_delivery_durable_queue_contract` |
| `xtask_spec_types` | `tools/xtask/specs/spec_kind.qnt` | `Finding` | `spec_kind`、`spec_separation` |

名前が同じだけの型は分けたままにする。`State`、`Action`、`Phase` などの名前は、1 つの仕様の中での型の役割を表していて、ドメインの型ではない。

上のファイルは 9 節より古い。`0.2.x` の仕様では、主モジュールの隣に置くモジュールの名前は `<base>_rules` なので（9.2 節）、共有の型はそこに置く。

2 つ目のモジュールを加えたファイルでは、再生（`main`）と、マニフェスト `itf-cache/manifests/<spec_stem>.json` の項目に、主モジュールの名前が要る。この節の規則を検査するコマンドはない。レビューで確かめる。

## 9. 仕様の書き方：`// spec-version: 0.2.0` と `xtask qnt-spec-lint`（#3000）

仕様は、どの版の規則に従って書いたかを示す。版は Semantic Versioning と同じ `<major>.<minor>.<patch>` で、接尾辞は付けない。`xtask spec-kind` は仕様が何を述べるかを調べ、`xtask qnt-spec-lint` はどう書いてあるかを調べる。

```
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- qnt-spec-lint [--path <file> | <repository root>]
```

`--path <file>` は 1 つの仕様をすぐに調べる。付けなければ、git が追跡しているか、これから加えうる `.qnt` のすべてと、ラチェットを調べる。`scripts/check_fast_gates.sh` が毎回の差分で実行するので、`xtask light-check` でも実行される。スクリプトが実行しなくなると、`xtask check-workflows` が失敗する。

違反は `file:line: error[qnt-spec-lint/<rule>]: <message>` と `help:` の行で示し、終了コードは 1 になる。

### 9.1 版とラチェット

| `// spec-version:` | 行がない | 行がある |
|---|---|---|
| `0.2.x` | この節の規則が当てはまる。 | エラー `ratchet-row`：行を消す |
| `0.1.x`、または宣言なし | エラー `spec-version` | 警告 `legacy-version` |
| ほかの版、版でない文字列、2 つの宣言 | エラー `spec-version` | エラー `spec-version` |

`docs/verification/spec-version-legacy.lock` は、この規則より前からある仕様の一覧である。したがって、新しい仕様はすべて `0.2.x` になる。行の数は増えない。

- base にない行はエラーになる（`ratchet-growth`）。純粋な移動の行だけは例外である。
- 純粋な移動では、仕様の行も一緒に移す。古い行を消し、`<新しいパス>  # moved from <古いパス>` と書く（`#` の前は空白 2 つ）。行が認められるのは、base に古いパスの行があり、古いパスに仕様がもうなく、仕様が base とバイト単位で同じで、ほかの行が同じ古いパスを挙げていないときである。そうでなければエラーになり（`ratchet-growth`）、満たさない条件を示す。
- 移すときに変更した仕様には、行が認められない。相対パスの `import` の変更も含む。その仕様は新しいパスで `0.2.x` に従う。
- 注記は、base にその行が入ったあとなら消してよい。パスの後ろのほかの文字列はエラーになる（`ratchet-row`）。
- 仕様のない行、重複した行、順に並んでいない行はエラーになる（`ratchet-row`）。base にあるファイルがなくなるのもエラーになる（`ratchet-gone`）。
- 実行のたびに、行ごとに `warning[qnt-spec-lint/legacy-version]: <path>: ...` を出し、GitHub Actions では行ごとに `::warning file=<path>,line=1,title=qnt-spec-lint/legacy-version::` の注釈も出す。合計の 1 行で置き換えることはない。
- 行がなくなると、ファイルをその規則とともに消すように求める（`warning[qnt-spec-lint/empty-ratchet]`）。

base は 5 節と同じである。

### 9.2 ファイル、モジュール、ヘッダー

| 規則 | 求めること |
|---|---|
| `placement`、`file-name`、`owning-crate` | 8 節の配置と命名。どの lockfile も免除しない。ツールも同じ 3 つのディレクトリに仕様を置く。規則だけの `boundary` の仕様は `_rules.qnt` で終わってもよい。 |
| `module-name` | 主モジュールの名前は、`.qnt` を除いたファイル名と同じにする。もう 1 つだけ `<base>_rules` を置ける。`<base>` は、その名前から `_contract`、`_boundary`、`_impl`、`_rules` を除いたものである。 |
| `rules-module` | `<base>_rules` に `var`、`action`、`run` を置かない。 |
| `header-order` | 1 行目がライセンス、2 行目が種別、3 行目が版である。 |
| `header-provenance` | ヘッダーに、[`pekko-baseline.env`](../../tools/pekko-source/pekko-baseline.env) の commit、`// impl: <path>:<line>` と `// spec: <path>:<line>` の行、`// Differences:` の行を書く。複数の場所は `, ` で区切る。`impl:` と `spec:` の一方だけは `no counterpart.` でもよい。 |
| `caution` | `CAUTION` にはどれも承認を示す（1.1 節）。`Differences:` が `none.` でない `interface` の仕様は、ヘッダーに `CAUTION` を書く。 |
| `pekko-origin` | `interface` の仕様には、Pekko に由来する宣言が少なくとも 1 つあり、`Pekko: no counterpart.` と書かない。`crates/edge/` だけは対象外である。 |

Pekko にないものについての `boundary` と `impl` の仕様と、`crates/edge/` の仕様は、commit、`impl:`、`spec:`、`Differences:` の代わりに `// Pekko: no counterpart.` と書く。

### 9.3 宣言と 7 つの区分

`import` 以外の宣言は、どれも独立した行から始め、すぐ上のコメントに由来を書く（`provenance`）。

- `// Pekko <pekko-baseline.env の commit> <path>:<line>`、または `<path>:<line>-<end>`
- `// fraktor-added: <reason>`。変異、モデルの補助、Rust が加える境界の場合に使う。

`interface` の仕様は、Pekko に由来する宣言とともに、`fraktor-added` でシナリオ、変異、境界の場合を足してよい。振る舞いの違いには、承認を示した `CAUTION` が要る。

主モジュールの宣言は、次の順に並べる（`section-order`）。import は先頭に置く。

| 区分 | 宣言 | 規則 |
|---|---|---|
| 1. 定数 | `pure val` | `UPPER_SNAKE_CASE` |
| 2. 型 | `type` | `UpperCamelCase`。`type State = { ... }` が要る。 |
| 3. 状態変数 | `var` | `var state: State` が要る。再生のために `var lastAction: Action` を並べてよい。ほかの変数は置かない（`state-record`）。 |
| 4. 初期状態と純粋な補助 | `pure val initial: State`、`pure def` | 初期状態が 1 つに決まらないモデルでは `initial` を省く。 |
| 5. 状態の遷移 | `action` | `lowerCamelCase`。`action init: bool` と `action step: bool` が要る。変異の名前は `bug` か `mutant` で始める（`mutant-name`）。 |
| 6. 不変条件 | `val` | `val invariant: bool` が要る。`boundary` と `impl` の仕様では、直接か、1 つの `val` を通して `contractHolds(...)` を加える（`contract`）。 |
| 7. 証拠のシナリオ | `run` | `<scenarioName>Test`。少なくとも 1 つ。 |

`const`、`pure` のない `def`、`assume`、`temporal`、宣言としての `invariant` には区分がない（`declaration-form`）。コマンドは、どの括弧の中にもないキーワードを宣言として読む。そのため、入れ子の定義は波括弧の中に書く。

状態は直和型にする（`state-code`）。コマンドは、名前から分かる生の `int` と `str`（`phase: int`、`type Mode = int`、`State`・`Status`・`Phase`・`Mode`・`Stage`・`Kind`・`Code` で終わるフィールド）、番号を付けた定数（`PHASE_IDLE = 0`、`PHASE_BUSY = 1`）、数に意味を与えるコメント（`0 = idle`）を見つける。別の名前の生の状態は、レビューで見る。

規則だけのファイルは、`_rules.qnt` という名前か、モジュールが `<base>_rules` だけの `boundary` の仕様である。状態がないので、区分 3、5、7 と、`type State`、`val invariant` は当てはまらない。代わりに `pure def contractHolds` が要る。

正しい証明の部分（4.4 節）の状態とシナリオは親のものなので、区分 3 と 7、`type State` は省ける。`type State` や `initial` を宣言するなら、上の規則に従う。それ以外の仕様に `proof_part_of` があれば、`proof-part` になる。

`impl` の仕様では、契約の状態も 1 つの状態レコードに、型 `contract::Contract` のフィールドとして持つ。そのため `0.2.x` の仕様について、`xtask spec-kind` は、4.2 節の 2 から 5 の代わりに、このフィールドと、登録した不変条件の中の `contract::contractHolds(state.<field>, ...)` を求める。quint は、アクションが書き忘れた変数には気づくが、フィールドには気づかない。レコードを変えるアクションでは、必ずこのフィールドを書く。

### 9.4 種別ごとのひな形

コマンドの試験は、次の 3 つのファイルをこのまま調べる。

`crates/actor/kernel/specs/interface/cancellable_once_contract.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A task that is scheduled once, as its `Cancellable` shows it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:449-466
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-135
// Differences: none.
module cancellable_once_contract {
  // fraktor-added: bound of the calls in one run of the model.
  pure val MAX_CALLS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:437-438
  type Phase = Pending | Cancelled | Executed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:458
  type Answer = NotAsked | Accepted | Refused

  // fraktor-added: one record for what a caller can see.
  type State = { phase: Phase, answer: Answer, calls: int }

  // fraktor-added: the step that a replay plays.
  type Action = Init | Cancel | Execute | MutantCancel

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:130
  pure val initial: State = { phase: Pending, answer: NotAsked, calls: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
  pure def cancelled(s: State): State =
    if (s.phase == Pending) { phase: Cancelled, answer: Accepted, calls: s.calls + 1 }
    else { ...s, answer: Refused, calls: s.calls + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:130
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:451-458
  action cancel: bool = all {
    state.calls < MAX_CALLS,
    state' = cancelled(state),
    lastAction' = Cancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-414
  action execute: bool = all {
    state.phase == Pending,
    state' = { ...state, phase: Executed },
    lastAction' = Execute,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { cancel, execute }

  // fraktor-added: negative control, a cancel that is accepted after the task ran.
  action mutantCancel: bool = all {
    state.phase == Executed,
    state' = { ...state, answer: Accepted },
    lastAction' = MutantCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:148-155
  val refusedOnceExecuted: bool = state.phase == Executed implies state.answer != Accepted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:131-134
  val invariant: bool = and {
    refusedOnceExecuted,
    state.phase == Pending implies state.answer == NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-135
  run cancelTwiceTest = init
    .then(cancel).expect(state.answer == Accepted and invariant)
    .then(cancel).expect(state.answer == Refused and state.phase == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:148-155
  run cancelAfterExecutionTest = init
    .then(execute).then(cancel).expect(state.answer == Refused and state.phase == Executed and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantCancelTest = init.then(execute).then(mutantCancel).expect(not(invariant))
}
```

`crates/actor/kernel/specs/boundary/task_slot_boundary.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the slot of a task promises: its task leaves it at most once.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392-435
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: none.
module task_slot_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:396-401
  type Contract = { taken: int, cancelled: bool, ran: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392
  pure val initial: Contract = { taken: 0, cancelled: false, ran: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
  pure def cancel(c: Contract): Contract = { ...c, taken: c.taken + 1, cancelled: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-414
  pure def execute(c: Contract): Contract = { ...c, taken: c.taken + 1, ran: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:396-401
  pure def contractHolds(c: Contract): bool = and {
    c.taken <= 1,
    not(c.cancelled and c.ran),
  }
}
```

`crates/actor/kernel/specs/impl/task_slot_impl.qnt`:

```quint
// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The task holder of the wheel: a marker takes the place of the task.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392-435
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: none.
module task_slot_impl {
  import task_slot_rules as contract from "../boundary/task_slot_boundary"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:437-438
  type Slot = Task | CancelledTask | ExecutedTask

  // fraktor-added: the slot, and the contract state it has to keep.
  type State = { slot: Slot, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392
  pure val initial: State = { slot: Task, seen: contract::initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:392
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:418-425
  action cancel: bool = all {
    state.slot == Task,
    state' = { slot: CancelledTask, seen: contract::cancel(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-414
  action execute: bool = all {
    state.slot == Task,
    state' = { slot: ExecutedTask, seen: contract::execute(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:398
  action refuse: bool = all { state.slot != Task, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { cancel, execute, refuse }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:396-401
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    state.slot == Task iff state.seen.taken == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-135
  run cancelTwiceTest = init.then(cancel).then(refuse).expect(state.slot == CancelledTask and invariant)
}
```

### 9.5 証明するものと試験するもの

版の読み取りと 9.1 節の判定は `spec-kind-domain::version` にあり、Aeneas で抽出したコードに対して `tools/lean/tooling/SpecKind/Version.lean` で証明する。

| Lean の定理 | 内容 |
|---|---|
| `parse_version_iff` | どのバイト列でも、版が得られるのは、先頭に 0 を付けない 3 つの数を点で区切ったものに限る |
| `parse_version_total` | どのバイト列にも答えを返す |
| `strict_iff`、`legacy_iff` | 規則が当てはまるのは、行のない `0.2.x` の仕様に限る。警告で済むのは、行のある `0.1.x` か宣言なしの仕様に限る |
| `stale_row_iff`、`unlisted_legacy_iff` | 行が余分なのは `0.2.x` の仕様に限る。行が足りないのは、行のない `0.1.x` か宣言なしの仕様に限る |
| `new_spec_passes_only_strict` | 行がなければ、通るのは `0.2.x` だけである |
| `no_row_excuses`、`broken_header_fails` | ほかの版、壊れた版、重複した版は、行があってもなくても通らない |
| `legacy_row_iff` | 行が認められるのは、仕様があり、base にファイルがあるならその行もあるときと、純粋な移動の行であるときに限る |

定理は `tools/xtask/specs/boundary/qnt_spec_lint_version_boundary.qnt` を訳したもので、この仕様自身も `0.2.0` に従う。`tools/xtask/tests/qnt_spec_lint_version_mbt.rs` が、quint-connect で再生する。その場で作ったトレースと ITF キャッシュの両方を使う。手順ごとに、仕様、一覧、base のコミットを git のリポジトリに書き、`xtask qnt-spec-lint` を実行して、出力から答えを読む。負の対照はどれも規則を 1 つ壊し、再生が食い違う手順を名指しする。

| 負の対照 | 誤って通すもの |
|---|---|
| `accept_leading_zero_diverges` | 版としての `0.02.0` |
| `accept_stale_row_diverges` | `0.2.x` の仕様の行 |
| `accept_unlisted_legacy_diverges` | 行のない古い仕様 |
| `accept_added_row_diverges` | base にない行 |
| `accept_edited_move_diverges` | 移すときに変更した仕様の行 |

9.2 節と 9.3 節の規則は文面を読むので、試験だけで確かめる。`tools/xtask/xtask/src/qnt_spec_lint_test.rs` に規則ごとの違反があり、`tools/xtask/tests/qnt_spec_lint.rs` がそれらについてコマンドを動かす。4.4 節については `tools/xtask/tests/proof_part.rs` が動かす。

`tools/xtask/specs/boundary/proof_part_boundary.qnt` は、4.4 節によってどの仕様が証明の部分になるかと、退けるときにどの規則を挙げるかのモデルである。`tools/xtask/tests/proof_part_mbt.rs` が、quint-connect で再生する。その場で作ったトレースと ITF キャッシュの両方を使う。手順ごとに、登録と本文をリポジトリに書き、`xtask qnt-spec-lint` と `xtask spec-kind` を実行して、それぞれの答えを比べる。run はすべての答えを見せる。負の対照はどれも片方のコマンドだけを変え、再生が食い違う手順を名指しする。

| 負の対照 | コマンドの誤り |
|---|---|
| `lint_accepts_two_steps_diverges` | `qnt-spec-lint` が `max_steps: 2` の部分を通す |
| `kind_accepts_own_declaration_diverges` | `spec-kind` が自分の `var` を持つ部分を通す |
| `lint_rejects_absent_full_steps_diverges` | `qnt-spec-lint` が `full_max_steps` のない部分を退ける |
| `kind_rejects_shared_state_diverges` | `spec-kind` が、親も取り込む状態を理由に部分を退ける |

### 9.6 `CAUTION` の注記と記録した違い（#3014）

実行のたびに、版によらずすべての `interface` の仕様を、`docs/pekko-differences/` と両方向に突き合わせる。残す違いとは、`status` が `open` でない項目のことである。

| 規則 | 求めること |
|---|---|
| `caution-orphan` | `CAUTION` が示す issue は、残す違いの `issue` である。ラチェットの行があっても見逃さない。 |
| `caution-link` | 対になる残す違いと `interface` の仕様には、承認を示す `CAUTION` がある。承認とは、項目の `issue` と、項目の本文にある日付である。 |
| `caution-row` | ラチェットの行は、注記がまだない対を指す。 |

項目と仕様が対になるのは、仕様が項目のファイル名を挙げているか、項目が仕様のファイル名を挙げているときである。仕様の `CAUTION` が、項目の issue を項目にない日付で示しているときも対になる。`api_visible: false` の項目に注記は要らない。項目のファイル名を挙げた注記は、その項目だけの注記とみなす。挙げていない注記は、承認が一致するすべての項目の注記とみなす。

`docs/verification/spec-caution.lock` は、この規則より前からある対の一覧で、1 行に `<項目> <仕様のファイル名>` と書く。行の数は増えない。base にない行（`ratchet-growth`）、順に並んでいない行と重複した行（`ratchet-row`）、base にあるファイルがなくなること（`ratchet-gone`）は、どれもエラーになる。実行のたびに、行ごとに `warning[qnt-spec-lint/caution-link]` を出し、GitHub Actions では `::warning` の注釈も出す。行がなくなると、ファイルを消すように求める。

どちらからも相手を挙げていない違いは、コマンドには見えない。項目にある日付が承認の日かどうかも分からない。この 2 つはレビューで確かめる。判定は `spec-kind-domain::caution` の `judge_citation` と `judge_link` にあり、すべての入力について `tools/lean/tooling/SpecKind/Caution.lean` で証明する。`tools/xtask/tests/qnt_spec_lint.rs` は、それぞれの場合についてコマンドを実行する。
