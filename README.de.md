<!-- entry-source-sha256: 7b008189adfb6bf46412cf6781c089ee7925def21b592c96eea0b2e90bcad9a3 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · **Deutsch** · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Baue KI-Trading-Agenten. Teste sie mit historischen Daten. Handle mit derselben Strategie.**

LumiBot ist ein kostenloses Open-Source-Python-Framework für Trading-Bots. Schreibe Regeln in Python, lass KI-Agenten entscheiden oder kombiniere beides. Führe historische Backtests aus, prüfe Entscheidungen und Trades und verbinde einen Broker für simulierten oder echten Handel.

**Vollständige Doku:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Managed Cloud:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot für KI-Coding-Agenten](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Kostenloser wöchentlicher Wettbewerb (50 $ gewinnen):** [Kostenlos teilnehmen](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)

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

## Superkräfte für Ihre Agenten, kostenlos

Verbinden Sie BotSpot MCP mit Ihrer LumiBot-Strategie: Wirtschaftsdaten, Nachrichten, SEC-Dokumente, Marketplace-Strategien und Wissen aus der Community.

![Superkräfte für Ihre Agenten, kostenlos](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

Ist Ihr Assistent bereits mit BotSpot verbunden? Sagen Sie: „Verbinde dieses LumiBot-Projekt mit BotSpot MCP.“ Er kann den API-Schlüssel erstellen und die Einstellungen für Sie speichern.

**[Agenten verbinden](https://lumibot.lumiwealth.com/botspot_mcp.html)**

Führe diesen Befehl im Strategieordner aus, melde dich an und bestätige die Verbindung. Starte anschließend die Strategie erneut. Die Einstellungen werden in der `.env` des Projekts gespeichert; LumiBot fügt die Recherchewerkzeuge beim Erstellen des Agenten automatisch hinzu. Beschreibe im `system_prompt`, was er recherchieren soll, und verlange Quellen, Datumsangaben und Hinweise auf Lücken in historischen Daten.

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Verbinde deinen KI-Assistenten

**Lass Claude, ChatGPT oder Codex deine LumiBot-Strategien entwickeln und backtesten.** Verbinde den kostenlosen BotSpot MCP einmalig, damit Claude, ChatGPT, Codex, Cursor oder VS Code gültige LumiBot-Strategien schreiben, Cloud-Backtests mit Charts starten, kostenlose Nachrichten und SEC-Berichte abrufen und deinen Broker verknüpfen können. Der Assistent hilft beim Code; die Agenten in der Strategie treffen die Handelsentscheidungen.

**[KI-Assistenten verbinden →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · Verbindung kostenlos (gehostete Nutzung hängt vom Tarif ab) · Lokal: [kostenlose LumiBot-Trading-Skills](https://github.com/Lumiwealth/lumibot-trading-skills) · Strategie-Forschung: [BotSpot-MCP-Leitfaden](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Strategie rund um die Uhr hosten und ausführen (24/7)

Führe dieselbe LumiBot-Strategie lokal für schnelle Tests, selbst gehostet auf Render oder Replit ([Hosting-Leitfaden](https://lumibot.lumiwealth.com/deployment.html)) oder im verwalteten Cloud-Hosting auf BotSpot ohne Serverpflege, Cron-Jobs und manuelle Broker-Token-Erneuerung aus.

**[Strategie bereitstellen →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Vollständiger Hosting-Leitfaden](https://lumibot.lumiwealth.com/deployment.html)

## Kostenloser wöchentlicher KI-Trading-Wettbewerb (50 $ gewinnen)

> **50 $ JEDE WOCHE GEWINNEN · Kann dein Bot den Erfinder von LumiBot schlagen?**
>
> Tritt in unserem kostenlosen wöchentlichen KI-Trading-Wettbewerb mit deinem eigenen Broker oder einem kostenlosen Demokonto gegen Rob Grzesik (Erfinder von LumiBot) an. Belege Platz 1 vor Robs Wochenrendite und gewinne 50 $ (nicht gewonnene Preise werden in die nächste Woche übertragen).
>
> | Format | Zulässige Konten | Preis | Teilnahme |
> | :--- | :--- | :--- | :--- |
> | Wöchentliche Rangliste gegen Rob Grzesik | Eigener Broker oder kostenloses Demokonto | **50 $** für Platz 1 vor Rob (Rollover-Preis) | **0 $** (Kostenlos, keine Kreditkarte) |
>
> **[Kostenlos am Wettbewerb teilnehmen →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**

## Framework erkunden

[Python-Beispiele](https://lumibot.lumiwealth.com/examples.html) · [KI-Beispiele](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Broker](https://lumibot.lumiwealth.com/brokers.all.html) · [Fundamentaldaten](https://lumibot.lumiwealth.com/fundamentals.html) · [24/7 Hosting](https://lumibot.lumiwealth.com/deployment.html)

Beim Trading sind Verluste möglich. Eine historische Simulation garantiert keine Rendite.
