<!-- entry-source-sha256: a90ac4a788117470ee432a8163c75c4055e21d842920e4e6d3d56b9b6e610335 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · **Français** · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Português](README.pt.md) · [Русский](README.ru.md)

**Créez des agents de trading IA. Testez-les sur l'historique. Tradez avec la même stratégie.**

LumiBot est un framework Python gratuit et open source pour créer des robots de trading. Écrivez vos règles en Python, confiez les décisions à des agents IA ou combinez les deux. Exécutez des backtests, examinez décisions et transactions, puis connectez un courtier pour le trading simulé ou réel.

**Compétition hebdomadaire gratuite (Gagnez 50 $) :** [Participer gratuitement](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_top_competition) · **Documentation complète :** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Cloud géré :** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP :** [BotSpot pour assistants IA](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

> **Fortement recommandé : connectez le [BotSpot MCP gratuit](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free).** Offrez à Claude, Codex, Antigravity, Cursor, VS Code ou ChatGPT les compétences de création de stratégies LumiBot, des actualités, données économiques et dépôts SEC gratuits, des backtests cloud avec graphiques, des déploiements planifiés 24/7, la communauté, le marketplace et la connexion courtier en 1 clic. Il équipe aussi les agents IA de LumiBot d'outils de recherche en direct (`lumibot connect botspot`). [Pourquoi le connecter](https://lumibot.lumiwealth.com/botspot_mcp.html?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_why#why-botspot-mcp)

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

## Compétition hebdomadaire gratuite de trading IA (Gagnez 50 $)

> **GAGNEZ 50 $ CHAQUE SEMAINE · Pouvez-vous me battre en trading IA cette semaine ?**
>
> Affrontez Rob Grzesik (créateur de LumiBot) en direct avec votre courtier ou un compte de démonstration gratuit. Battez son rendement hebdomadaire et gagnez 50 $ en espèces (le prix augmente de 50 $ si personne ne bat Rob).
>
> | Format | Comptes éligibles | Prix | Coût |
> | :--- | :--- | :--- | :--- |
> | Classement hebdomadaire face à Rob Grzesik | Votre courtier ou un compte de démo gratuit | **50 $** pour le #1 devant Rob (+50 $ si personne ne gagne) | **0 $** (Gratuit, sans carte) |
>
> **[Rejoindre la compétition gratuite →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_card_cta)**
>
> *Aucun achat requis. Ouvert aux participants éligibles de 18+. Nul là où la loi l'interdit. Organisé par Lumiwealth, Inc. Règlement officiel, Conditions d'utilisation et Avertissements sur les risques : [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_terms).*

## Connectez votre assistant IA et donnez des superpouvoirs à vos agents

**Donnez des superpouvoirs à vos agents LumiBot avec BotSpot MCP.** Connectez le BotSpot MCP gratuit une fois dans Claude, Codex et Antigravity (ainsi que Cursor, VS Code ou ChatGPT web et mobile sans installation locale) pour accéder gratuitement aux données de marché et rapports SEC, aux backtests cloud sur Spot Charts, au suivi des ordres en direct et à la connexion courtier en 1 clic.

![BotSpot MCP pour Claude, Codex, Antigravity et vos agents LumiBot](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png)

**[Connecter MCP gratuitement →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_mcp_card_cta)** · Connexion gratuite (l'utilisation hébergée dépend du forfait) · Local : [compétences gratuites LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Recherche en stratégie : [guide BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html)

Pour ajouter les outils de recherche directement dans votre stratégie Python, exécutez cette commande dans le dossier du projet (ou dites à Claude Code, Codex, Antigravity ou Cursor : « Connecte ce projet LumiBot à BotSpot MCP. ») :

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Hébergez et exécutez votre stratégie 24/7

**Déployez votre LumiBot 24/7 en quelques secondes, moins cher qu'un VPS dédié.** Importez votre stratégie LumiBot exacte et passez en direct rapidement avec données de marché intégrées, renouvellement automatique des jetons courtier, suivi des ordres et alertes en un seul endroit, ou hébergez-le sur Render ou Replit ([guide d'hébergement](https://lumibot.lumiwealth.com/deployment.html)).

**[Déployer mon bot →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Guide complet d'hébergement](https://lumibot.lumiwealth.com/deployment.html)

## Explorer le framework

[Exemples Python](https://lumibot.lumiwealth.com/examples.html) · [Exemples IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Courtiers](https://lumibot.lumiwealth.com/brokers.all.html) · [Données fondamentales](https://lumibot.lumiwealth.com/fundamentals.html) · [Hébergement 24/7](https://lumibot.lumiwealth.com/deployment.html)

Logiciel open source sous licence GNU GPL v3 (fourni en l'état, sans garantie), à vocation éducative et logicielle uniquement, ne constituant pas un conseil en investissement. Lumiwealth, Inc. n'est ni conseiller en investissement agréé, ni courtier, ni conseiller en matières premières. Le trading comporte un risque substantiel de perte ; les backtests et résultats historiques sont hypothétiques (17 CFR 4.41) et ne garantissent pas les performances futures. Conditions complètes : [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_disclaimer_terms).
