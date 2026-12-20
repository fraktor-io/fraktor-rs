# 関数の複雑度

[English](function-complexity.md) | 日本語

リポジトリのルートで `bash scripts/check_pr.sh` を実行します。ローカルの構造検査と継続的インテグレーションの `syn checker` ステップは `bash scripts/syn_check.sh` を呼びます。クレートと例のファイルを読み、本番関数を `syn-check metrics` と同じ方法で採点します。

循環的複雑度と認知的複雑度の上限と重大度は [rules.json](../rules.json) にあります。チェッカーはこのファイルをバイナリに組み込むので、変更はチェッカーを作り直したときに効きます。変更の base のコミットで作ったチェッカーは、候補を base の `rules.json` で判定します。同じ変更で上限を上げても、キーを足しても、その検査は緩まず、止まりもしません（#1873）。`--ledger <path>` は、外部のソースツリーや試験の再生のために別の設定を読みます。走査するパスまたは走査するファイルを解決したうえで、`tools/syn-check/rules.json` を持つチェックアウトの中にあれば、そのチェックアウトより上のディレクトリから走査した場合も含めて、終了コード 2 で拒みます。

```json
{
  "function-complexity": {
    "cyclomatic": { "limit": 15, "severity": "warn" },
    "cognitive": { "limit": 15, "severity": "warn" }
  }
}
```

超過した指標ごとに、ファイル、行、関数、指標名、実測値、上限、改善方法を表示します。警告だけなら終了値は 0 です。エラー、読み取りや構文解析の失敗、設定の欠落や不正は非 0 になります。

main `bc554f2a` の通常検査では、次の警告が出ました。

```text
crates/fraktor-actor-adaptor-std/src/dns/windows_ip_helper.rs:106:1: warning[function-complexity]: adapters cognitive 16, limit 15
  help: Extract independent decisions into named functions or use early returns to reduce nesting; rerun the structural check.
```

循環的複雑度を下げるには、独立した判断を名前付き関数に移します。認知的複雑度を下げるには、早期リターンで入れ子を浅くするか、入れ子になった判断を名前付き関数に切り出します。検査を再実行し、両方とも 15 以下になったことを確認します。製品コードの修正は [課題 #1236](https://github.com/fraktor-io/fraktor-rs/issues/1236) で追跡します。
