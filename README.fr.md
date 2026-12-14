<!-- entry-source-sha256: 7b008189adfb6bf46412cf6781c089ee7925def21b592c96eea0b2e90bcad9a3 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · **Français** · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Créez des agents de trading IA. Testez-les sur l'historique. Tradez avec la même stratégie.**

LumiBot est un framework Python gratuit et open source pour créer des robots de trading. Écrivez vos règles en Python, confiez les décisions à des agents IA ou combinez les deux. Exécutez des backtests, examinez décisions et transactions, puis connectez un courtier pour le trading simulé ou réel.

**Documentation complète :** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Cloud géré :** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP :** [BotSpot pour assistants IA](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Compétition hebdomadaire gratuite (Gagnez 50 $) :** [Participer gratuitement](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)

Cette page résume le README anglais et la page d'accueil de la documentation. Le code complet figure dans le [README anglais](README.md) et la [documentation](https://lumibot.lumiwealth.com/).

## Pourquoi LumiBot

- **Trading IA natif :** les agents recherchent, raisonnent et passent des ordres à partir de vos instructions.
- **Backtester avant de trader :** évaluez les décisions IA et les règles Python sur des données historiques, avec graphiques, transactions et journaux.
- **La même stratégie en backtest et chez le courtier :** conservez la classe de stratégie ; changez la source de données et la configuration d'exécution.
- **Plusieurs classes d'actifs :** actions, options, contrats à terme, devises, crypto et marchés prédictifs selon les [courtiers pris en charge](https://lumibot.lumiwealth.com/brokers.all.html).
- **Données fondamentales gratuites :** comptes de résultat, bilans et flux de trésorerie des rapports SEC, et ratios prêts à l'emploi (PER, marges, croissance) tels qu'ils étaient connus à chaque date. Les backtests ne voient pas le futur. [Données fondamentales](https://lumibot.lumiwealth.com/fundamentals.html).
- **La décision atteint un courtier.** Consultez les ordres, les exécutions et les journaux de décision. [Fonctionnement de l’exécution](https://lumibot.lumiwealth.com/execution_gap.html).

## Trois façons de créer une stratégie

1. **[Stratégies IA natives](README.md#run-your-first-ai-backtest) :** rédigez des prompts pour des agents qui analysent les marchés et passent les ordres.
2. **[Stratégies Python](README.md#backtest-a-strategy) :** écrivez des règles déterministes, des indicateurs et des filtres SEC directement en Python.
3. **[Stratégies hybrides](README.md#build-a-hybrid-strategy) :** associez signaux Python et contrôle du risque à une validation par IA.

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

## Connectez votre assistant IA

**Laissez Claude, ChatGPT ou Codex créer et backtester vos stratégies LumiBot.** Connectez gratuitement BotSpot MCP une seule fois afin que Claude, ChatGPT, Codex, Cursor ou VS Code écrivent des stratégies LumiBot valides, lancent des backtests cloud avec graphiques, récupèrent gratuitement les actualités et dépôts SEC et lient votre courtier. L'assistant aide à coder ; les agents dans la stratégie prennent les décisions à l'exécution.

**[Connecter votre assistant IA →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · Connexion gratuite (l'utilisation hébergée dépend du forfait) · Local : [compétences gratuites LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Recherche en stratégie : [guide BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Hébergez et exécutez votre stratégie 24/7

Exécutez le même code LumiBot en local pour vos tests rapides, sur votre propre serveur avec Render ou Replit ([guide d'hébergement](https://lumibot.lumiwealth.com/deployment.html)) ou sur BotSpot Cloud sans gérer de serveurs, de tâches cron ni le renouvellement des jetons courtier.

**[Déployer votre stratégie →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Guide complet d'hébergement](https://lumibot.lumiwealth.com/deployment.html)

## Compétition hebdomadaire gratuite de trading IA (Gagnez 50 $)

> **GAGNEZ 50 $ CHAQUE SEMAINE · Votre bot peut-il battre le créateur de LumiBot ?**
>
> Affrontez Rob Grzesik (créateur de LumiBot) dans notre compétition hebdomadaire gratuite de trading IA avec votre propre courtier ou un compte de démonstration gratuit. Terminez n° 1 devant le rendement hebdomadaire de Rob pour remporter 50 $ (la prime est reportée si personne ne bat Rob).
>
> | Format | Comptes éligibles | Prix | Coût |
> | :--- | :--- | :--- | :--- |
> | Classement hebdomadaire face à Rob Grzesik | Votre courtier ou un compte de démo gratuit | **50 $** pour le #1 devant Rob (prime reportable) | **0 $** (Gratuit, sans carte) |
>
> **[Participer gratuitement à la compétition →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**

## Explorer le framework

[Exemples Python](https://lumibot.lumiwealth.com/examples.html) · [Exemples IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Courtiers](https://lumibot.lumiwealth.com/brokers.all.html) · [Données fondamentales](https://lumibot.lumiwealth.com/fundamentals.html) · [Hébergement 24/7](https://lumibot.lumiwealth.com/deployment.html)

Le trading comporte un risque de perte. Une simulation historique n'est pas une garantie de rendement.
