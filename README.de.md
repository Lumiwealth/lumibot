<!-- entry-source-sha256: a90ac4a788117470ee432a8163c75c4055e21d842920e4e6d3d56b9b6e610335 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · **Deutsch** · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Baue KI-Trading-Agenten. Teste sie mit historischen Daten. Handle mit derselben Strategie.**

LumiBot ist ein kostenloses Open-Source-Python-Framework für Trading-Bots. Schreibe Regeln in Python, lass KI-Agenten entscheiden oder kombiniere beides. Führe historische Backtests aus, prüfe Entscheidungen und Trades und verbinde einen Broker für simulierten oder echten Handel.

**Kostenloser wöchentlicher Wettbewerb (50 $ gewinnen):** [Kostenlos teilnehmen](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_top_competition) · **Vollständige Doku:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Managed Cloud:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot für KI-Coding-Agenten](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

> **Dringend empfohlen: verbinde den kostenlosen [BotSpot MCP](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free).** Gib Claude, Codex, Antigravity, Cursor, VS Code oder ChatGPT LumiBot-Strategie-Skills, kostenlose Nachrichten-, Makro- und SEC-Daten, Cloud-Backtests mit Charts, geplante 24/7-Cloud-Deployments, Community- und Marketplace-Zugang sowie 1-Klick-Broker-Verbindung. Er stattet auch LumiBots eigene KI-Agenten mit Live-Recherchetools aus (`lumibot connect botspot`). [Warum verbinden](https://lumibot.lumiwealth.com/botspot_mcp.html?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_why#why-botspot-mcp)

Diese Seite fasst die englische README und die Startseite der Dokumentation zusammen. Vollständige Beispiele stehen in der [englischen README](README.md) und der [Dokumentation](https://lumibot.lumiwealth.com/).

## Warum LumiBot

- **Natives KI-Trading:** Agenten recherchieren, bewerten und erteilen Orders anhand deiner Prompts.
- **Vor dem Handel backtesten:** Prüfe KI-Entscheidungen und Python-Regeln mit historischen Daten, Charts, Trades und Logs.
- **Dieselbe Strategie für Backtests und Handel:** Behalte die Strategieklasse; ändere Datenquelle und Broker-Startkonfiguration.
- **Mehrere Anlageklassen:** Aktien, Optionen, Futures, Devisen, Krypto und Prognosemärkte je nach [unterstütztem Broker](https://lumibot.lumiwealth.com/brokers.all.html).
- **Kostenlose Fundamentaldaten:** Gewinn- und Verlustrechnungen, Bilanzen und Cashflow aus SEC-Berichten sowie fertige Kennzahlen (KGV, Margen, Wachstum), so wie sie an jedem Datum bekannt waren. Backtests sehen keine Zukunft. [Fundamentaldaten](https://lumibot.lumiwealth.com/fundamentals.html).
- **Die Entscheidung erreicht einen Broker.** Prüfe Orders, Ausführungen und Entscheidungsprotokolle. [So funktioniert die Ausführung](https://lumibot.lumiwealth.com/execution_gap.html).

## Drei Wege zur Strategie

1. **[KI-native Strategien](README.md#run-your-first-ai-backtest):** Schreibe Prompts für Trading-Agenten, die Märkte analysieren und Orders ausführen.
2. **[Python-Strategien](README.md#backtest-a-strategy):** Schreibe deterministische Regeln, Indikatoren und SEC-Screenings direkt in Python.
3. **[Hybride Strategien](README.md#build-a-hybrid-strategy):** Kombiniere Python-Signale und Risikomanagement mit KI-Prüfung.

## Einstieg

Python 3.10 oder neuer ist erforderlich. Starte einen Beispiel-Backtest mit kostenlosen Tagesdaten:

```bash
pip install lumibot
lumibot demo
```

KI-Beispiele benötigen Modell-Zugangsdaten; Modellaufrufe können Kosten verursachen. Simulierter oder echter Handel benötigt ein Brokerkonto und dessen Zugangsdaten. Siehe [KI-Beispiel](README.md#run-your-first-ai-backtest), [CLI-Einrichtung](https://lumibot.lumiwealth.com/cli.html) und [Ausführungsmodi](https://lumibot.lumiwealth.com/strategy_run_modes.html). Backtests garantieren keine zukünftigen Ergebnisse.

## Kostenloser wöchentlicher KI-Trading-Wettbewerb (50 $ gewinnen)

> **50 $ JEDE WOCHE GEWINNEN · Kannst du mich diese Woche im KI-Trading schlagen?**
>
> Handle live gegen Rob Grzesik (Erfinder von LumiBot) mit deinem eigenen Broker oder einem kostenlosen Demokonto. Übertriff meine Wochenrendite und gewinne 50 $ in bar (der Preis steigt um 50 $, wenn niemand Rob schlägt).
>
> | Format | Zulässige Konten | Preis | Teilnahme |
> | :--- | :--- | :--- | :--- |
> | Wöchentliche Rangliste gegen Rob Grzesik | Eigener Broker oder kostenloses Demokonto | **50 $** für Platz 1 vor Rob (steigt um 50 $, falls unbesiegt) | **0 $** (Kostenlos, keine Kreditkarte) |
>
> **[Kostenlos am Wettbewerb teilnehmen →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_card_cta)**
>
> *Kein Kauf erforderlich. Offen für teilnahmeberechtigte Personen ab 18+. Ungültig, wo gesetzlich verboten. Gesponsert von Lumiwealth, Inc. Offizielle Regeln, Nutzungsbedingungen und Risikohinweise: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_terms).*

## Verbinde deinen KI-Assistenten & gib deinen Agenten Superkräfte

**Gib deinen LumiBot-Agenten Superkräfte mit BotSpot MCP.** Verbinde das kostenlose BotSpot MCP einmal für Claude, Codex und Antigravity (sowie Cursor, VS Code oder ChatGPT im Web und mobil ohne lokales Setup) und nutze kostenlose Markt- und SEC-Daten, Cloud-Backtests auf Spot Charts, Live-Order-Tracking, 1-Klick-Broker-Verbindung und 24/7 Cloud-Deploy.

![BotSpot MCP für Claude, Codex, Antigravity und LumiBot-Agenten](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png)

**[Kostenloses MCP verbinden →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_mcp_card_cta)** · Verbindung kostenlos (gehostete Nutzung hängt vom Tarif ab) · Lokal: [kostenlose LumiBot-Trading-Skills](https://github.com/Lumiwealth/lumibot-trading-skills) · Strategie-Forschung: [BotSpot-MCP-Leitfaden](https://lumibot.lumiwealth.com/botspot_mcp.html)

Für Recherche-Tools direkt in deiner Python-Strategie führe diesen Befehl im Strategieordner aus (oder sage Claude Code, Codex, Antigravity oder Cursor: „Verbinde dieses LumiBot-Projekt mit BotSpot MCP.“):

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Strategie rund um die Uhr hosten und ausführen (24/7)

**Starte deinen LumiBot in Sekunden 24/7, günstiger als ein eigener VPS.** Lade genau deine lokal geschriebene LumiBot-Strategie hoch und gehe schnell live: integrierte Marktdaten, automatische Broker-Token-Erneuerung, Live-Order-Tracking, Alerts und Kill-Switch an einem Ort, oder hoste selbst auf Render oder Replit ([Hosting-Leitfaden](https://lumibot.lumiwealth.com/deployment.html)).

**[Meinen Bot bereitstellen →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Vollständiger Hosting-Leitfaden](https://lumibot.lumiwealth.com/deployment.html)

## Framework erkunden

[Python-Beispiele](https://lumibot.lumiwealth.com/examples.html) · [KI-Beispiele](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Broker](https://lumibot.lumiwealth.com/brokers.all.html) · [Fundamentaldaten](https://lumibot.lumiwealth.com/fundamentals.html) · [24/7 Hosting](https://lumibot.lumiwealth.com/deployment.html)

Open-Source-Software unter GNU GPL v3 (wie besehen, ohne Gewährleistung), nur zu Bildungszwecken und als Software-Werkzeug, keine Anlageberatung. Lumiwealth, Inc. ist kein registrierter Anlageberater, Broker-Dealer oder Commodity Trading Advisor. Trading birgt ein erhebliches Verlustrisiko; Backtests und historische Ergebnisse sind hypothetisch (17 CFR 4.41) und garantieren keine künftige Wertentwicklung. Bedingungen und Hinweise: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_disclaimer_terms).
