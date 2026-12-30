<!-- entry-source-sha256: a90ac4a788117470ee432a8163c75c4055e21d842920e4e6d3d56b9b6e610335 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · **日本語** · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**AI トレーディングエージェントを作り、バックテストし、同じ戦略で取引する。**

LumiBot は無料のオープンソース Python フレームワークです。Python のルール、AI エージェントの判断、または両方を組み合わせて取引ボットを作れます。過去データで検証し、判断と取引を確認して、模擬取引や実取引のブローカーに接続できます。

**毎週無料の競技会（$50 を獲得）：** [無料で参加](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_top_competition) · **完全ドキュメント：** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **マネージドクラウド：** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP：** [AI コーディングエージェント向け BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

> **強く推奨：無料の [BotSpot MCP](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free) を接続してください。** Claude、Codex、Antigravity、Cursor、VS Code、ChatGPT に、LumiBot 戦略作成スキル、無料のニュース・経済指標・SEC 提出書類データ、チャート付きクラウドバックテスト、24時間365日のスケジュール実行、コミュニティとマーケットプレイス、1クリックのブローカー連携を追加できます。LumiBot 自体の AI エージェントにもリアルタイム調査ツールを付与します（`lumibot connect botspot`）。[接続する理由](https://lumibot.lumiwealth.com/botspot_mcp.html?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_why#why-botspot-mcp)

このページは英語 README とドキュメントのホームページの要約です。完全なコードは [英語 README](README.md) と [ドキュメント](https://lumibot.lumiwealth.com/) にあります。

## LumiBot を選ぶ理由

- **ネイティブな AI 取引：** プロンプトに基づき、エージェントが調査、推論、発注を行います。
- **取引前にバックテスト：** AI の判断と Python ルールを過去データで評価し、チャート、取引、ログを確認できます。
- **検証と取引で同じ戦略を使用：** 戦略クラスを維持し、データソースとブローカーの実行設定を変更します。
- **複数の資産クラス：** [対応ブローカー](https://lumibot.lumiwealth.com/brokers.all.html) に応じて、株式、オプション、先物、外国為替、暗号資産、予測市場に対応します。
- **無料のファンダメンタルデータ：** SEC 報告書の損益計算書、貸借対照表、キャッシュフローと、すぐ使える指標（PER、利益率、成長率）を、各日付で公開されていた値のまま使えます。バックテストに未来の情報は混ざりません。[ファンダメンタルデータ](https://lumibot.lumiwealth.com/fundamentals.html)。
- **判断をブローカーに届けます。** 注文、約定、判断の記録を確認できます。[実行の仕組み](https://lumibot.lumiwealth.com/execution_gap.html).

## 戦略を作る 3 つの方法

1. **[AI ネイティブ戦略](README.md#run-your-first-ai-backtest)：** 市場調査と発注を行う取引エージェントのプロンプトを記述します。
2. **[Python 戦略](README.md#backtest-a-strategy)：** 決定的なルール、テクニカル指標、SEC ファンダメンタル抽出を Python で実装します。
3. **[ハイブリッド戦略](README.md#build-a-hybrid-strategy)：** Python のシグナルやリスク管理に AI の調査・承認を組み合わせます。

## はじめに

Python 3.10 以降が必要です。無料の日足データを使うサンプルのバックテストを実行できます。

```bash
pip install lumibot
lumibot demo
```

AI の例にはモデルの認証情報が必要で、呼び出しには料金がかかる場合があります。模擬取引や実取引にはブローカー口座と認証情報が必要です。[AI の例](README.md#run-your-first-ai-backtest)、[CLI 設定](https://lumibot.lumiwealth.com/cli.html)、[実行モード](https://lumibot.lumiwealth.com/strategy_run_modes.html) を参照してください。バックテストは将来の成績を保証しません。

## 毎週無料の AI トレーディング競技会（$50 を獲得）

> **毎週 $50 を獲得 · 今週の AI 取引で私に勝てますか？**
>
> 自分のブローカー口座または無料の模擬口座で、LumiBot 開発者 Rob Grzesik とリアルタイム対決できます。週間リターンを上回って $50 を獲得しましょう（Rob に勝つ参加者がいない場合、翌週の賞金は $50 増えます）。
>
> | 形式 | 参加可能な口座 | 賞金 | 参加費 |
> | :--- | :--- | :--- | :--- |
> | Rob Grzesik との週間リターン対決 | 自分のブローカー口座または無料模擬口座 | Rob を上回る 1 位に **$50**（勝者なしで +$50 増額） | **$0**（無料、クレジットカード不要） |
>
> **[無料競技会に参加する →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_card_cta)**
>
> *購入不要。18+ 歳の適格な参加者が対象、禁止地域では無効です。主催：Lumiwealth, Inc. 公式ルール・利用規約・リスク開示：[https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_terms)。*

## AI アシスタントを接続してエージェントにスーパーパワーを

**BotSpot MCP で LumiBot エージェントにスーパーパワーを。** 無料の BotSpot MCP を Claude、Codex、Antigravity（さらに Cursor、VS Code、ChatGPT Web・モバイルにも対応、ローカル構築不要）に一度接続するだけで、無料の市場データと SEC 報告書、Spot Charts 上のクラウドバックテスト、リアルタイム注文追跡、ワンクリックのブローカー連携と 24 時間デプロイを利用できます。

![Claude、Codex、Antigravity、LumiBot エージェント向け BotSpot MCP](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png)

**[無料 MCP を接続 →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_mcp_card_cta)** · 接続は無料（ホスト機能はプランに依存） · ローカル支援：[無料 LumiBot トレーディングスキル](https://github.com/Lumiwealth/lumibot-trading-skills) · 戦略内データ：[BotSpot MCP ガイド](https://lumibot.lumiwealth.com/botspot_mcp.html)

Python 戦略内に直接リサーチツールを組み込むには、戦略フォルダーで次を実行してください（または Claude Code、Codex、Antigravity、Cursor に「この LumiBot プロジェクトを BotSpot MCP に接続して」と指示してください）。

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## 戦略を 24 時間 365 日ホストして稼働

**専用 VPS より低コストで、LumiBot を数秒で 24 時間稼働。** ローカルで作成した LumiBot 戦略をそのままアップロードして素早く開始。内蔵の市場データ、ブローカー認証トークンの自動更新、リアルタイム注文追跡、通知、即時停止スイッチを 1 か所で管理できます。Render や Replit でのセルフホストも可能です（[ホスティングガイド](https://lumibot.lumiwealth.com/deployment.html)）。

**[ボットをデプロイ →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [ホスティングとデプロイのガイド](https://lumibot.lumiwealth.com/deployment.html)

## フレームワークを調べる

[Python の例](https://lumibot.lumiwealth.com/examples.html) · [AI の例](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [ブローカー](https://lumibot.lumiwealth.com/brokers.all.html) · [ファンダメンタルデータ](https://lumibot.lumiwealth.com/fundamentals.html) · [24/7 ホスティング](https://lumibot.lumiwealth.com/deployment.html)

本オープンソースソフトウェアは GNU GPL v3 のもと現状有姿（AS IS、無保証）で提供され、教育およびソフトウェアツール用途のみを目的とし、投資助言ではありません。Lumiwealth, Inc. は登録投資助言業者、ブローカー・ディーラー、商品取引顧問ではありません。取引には重大な損失リスクがあり、バックテストおよび過去の結果は仮想的（17 CFR 4.41）であり将来の成績を保証しません。利用規約とリスク開示：[https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_disclaimer_terms)。
