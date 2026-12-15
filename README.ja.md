<!-- entry-source-sha256: eb8639e4f38cd070d2ccd36997da37f4bd3d860efb5c6626bcfd363d5f2e8672 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · **日本語** · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**AI トレーディングエージェントを作り、バックテストし、同じ戦略で取引する。**

LumiBot は無料のオープンソース Python フレームワークです。Python のルール、AI エージェントの判断、または両方を組み合わせて取引ボットを作れます。過去データで検証し、判断と取引を確認して、模擬取引や実取引のブローカーに接続できます。

**毎週無料の競技会（$50 を獲得）：** [無料で参加](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition) · **完全ドキュメント：** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **マネージドクラウド：** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP：** [AI コーディングエージェント向け BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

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
> **[無料競技会に参加する →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**

## エージェントにスーパーパワーを。接続は無料

LumiBot戦略にBotSpot MCPを接続すると、経済データ、ニュース、SEC文書、Marketplaceの戦略、Communityの知識を利用できます。

![エージェントにスーパーパワーを。接続は無料](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

すでにアシスタントをBotSpotに接続していますか？「このLumiBotプロジェクトをBotSpot MCPに接続して」と伝えてください。アシスタントがAPIキーを作成し、設定を保存できます。

**[エージェントを接続する](https://lumibot.lumiwealth.com/botspot_mcp.html)**

戦略のフォルダーで次のコマンドを実行し、サインインして接続を承認した後、戦略を再実行します。設定はプロジェクトの `.env` に保存され、エージェントを作成すると LumiBot が調査ツールを自動的に追加します。`system_prompt` に調査内容を記載し、出典、日付、過去データの制約を示すよう指示してください。

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## AI アシスタントを接続

**Claude や ChatGPT に無料の市場データ・クラウドバックテスト・ブローカー連携を追加。** 無料の BotSpot MCP を一度接続するだけで、機関レベルのニュース、SEC 報告書、Spot Charts 上のクラウドバックテスト、ワンクリックのブローカー連携とクラウドデプロイを利用できます（ローカル Python 不要で ChatGPT Web・モバイルや Claude、Codex、Cursor、VS Code で動作）。

**[無料 MCP を接続 →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · 接続は無料（ホスト機能はプランに依存） · ローカル支援：[無料 LumiBot トレーディングスキル](https://github.com/Lumiwealth/lumibot-trading-skills) · 戦略内データ：[BotSpot MCP ガイド](https://lumibot.lumiwealth.com/botspot_mcp.html)。

## 戦略を 24 時間 365 日ホストして稼働

**専用 VPS より低コストで、LumiBot を数秒で 24 時間稼働。** ローカルで作成した LumiBot 戦略をそのままアップロードして素早く開始。内蔵の市場データ、ブローカー認証トークンの自動更新、リアルタイム注文追跡、通知、即時停止スイッチを 1 か所で管理できます。Render や Replit でのセルフホストも可能です（[ホスティングガイド](https://lumibot.lumiwealth.com/deployment.html)）。

**[ボットをデプロイ →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [ホスティングとデプロイのガイド](https://lumibot.lumiwealth.com/deployment.html)

## フレームワークを調べる

[Python の例](https://lumibot.lumiwealth.com/examples.html) · [AI の例](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [ブローカー](https://lumibot.lumiwealth.com/brokers.all.html) · [ファンダメンタルデータ](https://lumibot.lumiwealth.com/fundamentals.html) · [24/7 ホスティング](https://lumibot.lumiwealth.com/deployment.html)

取引には損失のリスクがあります。過去のシミュレーションは利益を保証しません。
