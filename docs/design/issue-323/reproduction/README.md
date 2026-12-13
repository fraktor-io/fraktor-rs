# #323 の Rust と Pekko の配送順を再現する

この手順は、停止時に dead letters へ届くメッセージの順序、件数、分類、送り手と受け手を比較する。

- Rust はコミット `bd440533032a879c0692882532da9222a8946b4f`。依存はこのコミットの `Cargo.lock` を使う。
- Pekko は `v2.0.0`（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。Maven Central の `pekko-actor_3:2.0.0`、`config:1.4.9`、`scala-library:2.13.18`、`scala3-library_3:3.3.9` を使う。取得先と SHA-256 は [reproduce.sh](reproduce.sh) に記載した。

## 実行

このディレクトリを含むクリーンなチェックアウトで、リポジトリのルートから実行する。Git、Bash、tar、curl、shasum、Rust stable、JDK 17 以降が必要。浅いクローンで Rust の基点が見つからない場合は、`git fetch --unshallow` で履歴を取得する。

```sh
bash docs/design/issue-323/reproduction/reproduce.sh
```

スクリプトは一時ディレクトリに Rust の基点を展開し、[rust-baseline.patch](rust-baseline.patch) を適用して `cargo test --locked -p fraktor-actor --lib issue323_probe` を実行する。続いて、JAR を Maven Central から取得し、SHA-256 を照合してから [MailboxOrderProbe.java](MailboxOrderProbe.java) をコンパイル・実行する。最初に表示されるディレクトリにソース、取得した JAR、`rust.log` と `pekko.log` が残る。

PR 先端 `909274f5081d287166e3f080689e40a52f1c08ba` の Rust 試験では、Pekko と同じ順序を検査する。このコミットをチェックアウトして実行すると対象7件が成功する。

```sh
cargo test --locked -p fraktor-actor --lib issue323_ -- --test-threads=1
```

## 期待する配送順

`batch1`、`batch2` は停止前に入れた二通の Resume。 `suppressed:batchStop` は後続の Terminate。 `queued1`、`queued2` は停止フック内で入れた Create と Suspend。 `closed` は `queued1` の観測中に閉鎖済みメールボックスへ送った Recreate。各行の件数は実行終了後の送信を含まない。

| ケース | 件数 | Rust 基点 | Pekko v2.0.0 |
| --- | ---: | --- | --- |
| 基本 | 6 | b, a, batch1, c, late1, late2 | b, a, c, late1, late2, batch1 |
| 混在 | 10 | b, a, batch1, batch2, suppressed:batchStop, queued1, queued2, c, late1, late2 | b, a, queued1, queued2, c, late1, late2, batch1, batch2, suppressed:batchStop |
| 停止フック失敗 | 10 | 混在と同じ | 混在と同じ |
| 後片付け中の再入送信 | 11 | b, a, batch1, batch2, suppressed:batchStop, queued1, closed, queued2, c, late1, late2 | b, a, queued1, closed, queued2, c, late1, late2, batch1, batch2, suppressed:batchStop |

両プローブとも実行終了後の Recreate が `afterRun` として末尾に一件だけ加わることを検査する。Rust は停止フックが失敗するケースで意図した panic のメッセージを表示してから試験を続ける。ログの最後で Rust の1試験が成功し、Pekko が4ケースの順序と終了後の送信を出力して終了値0を返せば再現できている。
