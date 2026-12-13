<!-- entry-source-sha256: ffa0bda516b1ca5df928f8b7c4c50194f17f702f7d19c869800eea67fe64e25a -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · **Français** · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Créez des agents de trading IA. Testez-les sur l'historique. Tradez avec la même stratégie.**

LumiBot est un framework Python gratuit et open source pour créer des robots de trading. Écrivez vos règles en Python, confiez les décisions à des agents IA ou combinez les deux. Exécutez des backtests, examinez décisions et transactions, puis connectez un courtier pour le trading simulé ou réel.

**Documentation complète :** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Cloud géré :** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP :** [BotSpot pour assistants IA](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Atelier en direct gratuit :** [AI Trading Challenge](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_challenge_link)

Cette page résume le README anglais et la page d'accueil de la documentation. Le code complet figure dans le [README anglais](README.md) et la [documentation](https://lumibot.lumiwealth.com/).

## Regardez le replay de la session en direct de la semaine dernière

<p align="center">
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">
    <img src="https://i.ytimg.com/vi/iLnG8AQvjLM/maxresdefault.jpg" alt="Regardez Rob Grzesik construire et trader avec LumiBot en direct" width="560">
  </a>
</p>

<p align="center">
  <a href="https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=video_preview"><strong>Réserver une place gratuite</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp"><strong>Connecter BotSpot MCP gratuitement</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">Regarder le replay de 53 minutes sur YouTube</a>
</p>

| Parcours | Ce que vous obtenez | Commencer |
| --- | --- | --- |
| **Session hebdomadaire en direct gratuite (AI Trading Challenge)** | Regardez Rob Grzesik (créateur de LumiBot) créer, backtester et analyser une stratégie de trading IA en direct sur Zoom chaque semaine. Gratuit, sans carte bancaire. | [Réserver une place gratuite](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_challenge) |
| **BotSpot Cloud & MCP** | Backtests hébergés, données SEC et de marché, exécution planifiée dans le cloud et MCP pour Claude, ChatGPT, Codex et Cursor. | [Connecter BotSpot MCP gratuitement](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp) |

## Pourquoi LumiBot

- **Trading IA natif :** les agents recherchent, raisonnent et passent des ordres à partir de vos instructions.
- **Backtester avant de trader :** évaluez les décisions IA et les règles Python sur des données historiques, avec graphiques, transactions et journaux.
- **La même stratégie en backtest et chez le courtier :** conservez la classe de stratégie ; changez la source de données et la configuration d'exécution.
- **Plusieurs classes d'actifs :** actions, options, contrats à terme, devises, crypto et marchés prédictifs selon les [courtiers pris en charge](https://lumibot.lumiwealth.com/brokers.all.html).
- **Données fondamentales gratuites :** comptes de résultat, bilans et flux de trésorerie des rapports SEC, et ratios prêts à l'emploi (PER, marges, croissance) tels qu'ils étaient connus à chaque date. Les backtests ne voient pas le futur. [Données fondamentales](https://lumibot.lumiwealth.com/fundamentals.html).
- **La décision atteint un courtier.** Consultez les ordres, les exécutions et les journaux de décision. [Fonctionnement de l’exécution](https://lumibot.lumiwealth.com/execution_gap.html).

## Connectez votre assistant IA

**Construisez plus vite avec BotSpot MCP**

Utilisez Claude, ChatGPT, Codex, Cursor, VS Code ou un autre assistant compatible MCP. L'assistant de programmation vous aide à écrire et tester le code ; les agents dans la stratégie prennent ses décisions à l'exécution.

BotSpot MCP propose des compétences de création, des données de recherche gratuites, des backtests avec graphiques, l'hébergement planifié, une communauté, une marketplace et la connexion de comptes de courtage. La connexion est gratuite ; l'utilisation hébergée dépend du forfait.

**[Connectez votre assistant IA](https://botspot.trade/agents)**

Pour l'aide au code en local, installez les [compétences gratuites LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills). Pour les outils de recherche dans une stratégie, voir le [guide BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Trois façons de créer une stratégie

1. **[Stratégies IA natives](README.md#run-your-first-ai-backtest) :** modifiez les prompts de l'agent de trading.
2. **[Stratégies Python](README.md#backtest-a-strategy) :** écrivez les règles en Python.
3. **[Stratégies hybrides](README.md#build-a-hybrid-strategy) :** combinez règles Python et décisions IA.

## Commencer

Python 3.10 ou ultérieur est requis. Lancez un exemple de backtest avec des données quotidiennes gratuites :

```bash
pip install lumibot
lumibot demo
```

Les exemples IA nécessitent les identifiants du modèle ; les appels peuvent être facturés. Le trading simulé ou réel nécessite un compte et les identifiants du courtier. Voir l'[exemple IA](README.md#run-your-first-ai-backtest), la [configuration CLI](https://lumibot.lumiwealth.com/cli.html) et les [modes d'exécution](https://lumibot.lumiwealth.com/strategy_run_modes.html). Un backtest ne garantit pas les résultats futurs.

## Donnez des superpouvoirs à vos agents, gratuitement

Connectez BotSpot MCP à votre stratégie LumiBot : données économiques, actualités, documents SEC, stratégies du Marketplace et connaissances de la communauté.

![Donnez des superpouvoirs à vos agents, gratuitement](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

Votre assistant est déjà connecté à BotSpot ? Dites-lui : « Connecte ce projet LumiBot à BotSpot MCP. » Il peut créer la clé API et enregistrer les paramètres pour vous.

**[Connecter vos agents](https://lumibot.lumiwealth.com/botspot_mcp.html)**

Exécutez cette commande dans le dossier de la stratégie, connectez-vous et approuvez la connexion, puis relancez la stratégie. Les paramètres sont enregistrés dans le fichier `.env` du projet et LumiBot ajoute automatiquement les outils à la création de l'agent. Précisez dans `system_prompt` les recherches à effectuer et demandez les sources, les dates et les limites des données historiques.

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Explorer le framework

[Exemples Python](https://lumibot.lumiwealth.com/examples.html) · [Exemples IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Courtiers](https://lumibot.lumiwealth.com/brokers.all.html) · [Données fondamentales](https://lumibot.lumiwealth.com/fundamentals.html)

Le trading comporte un risque de perte. Une simulation historique n'est pas une garantie de rendement.
