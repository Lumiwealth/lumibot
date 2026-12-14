<!-- entry-source-sha256: 7b008189adfb6bf46412cf6781c089ee7925def21b592c96eea0b2e90bcad9a3 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · **Português** · [Русский](README.ru.md)

**Crie agentes de trading com IA. Faça backtests. Opere com a mesma estratégia.**

O LumiBot é um framework Python gratuito e de código aberto para criar bots de trading. Escreva regras em Python, deixe os agentes de IA tomarem decisões ou combine os dois. Rode backtests históricos, examine decisões e operações e conecte uma corretora para operar em simulação ou com dinheiro real.

**Documentação completa:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Nuvem gerenciada:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot para agentes de código](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Competição semanal gratuita (Ganhe US$ 50):** [Participar grátis](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)

Esta página resume o README em inglês e a página inicial da documentação. O código completo está no [README em inglês](README.md) e na [documentação](https://lumibot.lumiwealth.com/).

## Por que LumiBot

- **Trading nativo com IA:** agentes pesquisam, raciocinam e enviam ordens com base nos seus prompts.
- **Backtest antes de operar:** avalie decisões da IA e regras Python com dados históricos, gráficos, operações e registros.
- **A mesma estratégia para backtest e trading:** mantenha a classe da estratégia; troque a fonte de dados e a configuração de execução da corretora.
- **Várias classes de ativos:** ações, opções, futuros, câmbio, cripto e mercados de previsão, conforme as [corretoras compatíveis](https://lumibot.lumiwealth.com/brokers.all.html).
- **Dados fundamentalistas grátis:** demonstrações de resultados, balanços e fluxo de caixa dos relatórios da SEC, e indicadores prontos (P/L, margens, crescimento) como eram conhecidos em cada data. Os backtests não veem o futuro. [Dados fundamentalistas](https://lumibot.lumiwealth.com/fundamentals.html).
- **A decisão chega a uma corretora.** Consulte ordens, execuções e registros de decisão. [Como a execução funciona](https://lumibot.lumiwealth.com/execution_gap.html).

## Três maneiras de criar uma estratégia

1. **[Estratégias nativas de IA](README.md#run-your-first-ai-backtest):** escreva prompts para agentes que pesquisam mercados e enviam ordens.
2. **[Estratégias Python](README.md#backtest-a-strategy):** escreva regras determinísticas, indicadores e filtros fundamentalistas da SEC em Python.
3. **[Estratégias híbridas](README.md#build-a-hybrid-strategy):** combine sinais e gestão de risco em Python com revisões de IA.

## Primeiros passos

É necessário Python 3.10 ou superior. Execute um backtest de exemplo com dados diários gratuitos:

```bash
pip install lumibot
lumibot demo
```

Os exemplos de IA exigem credenciais do modelo; as chamadas podem ter custo. Operar em simulação ou com dinheiro real exige conta e credenciais da corretora. Consulte o [exemplo de IA](README.md#run-your-first-ai-backtest), a [configuração da CLI](https://lumibot.lumiwealth.com/cli.html) e os [modos de execução](https://lumibot.lumiwealth.com/strategy_run_modes.html). Um backtest não garante resultados futuros.

## Dê superpoderes aos seus agentes, de graça

Conecte BotSpot MCP à sua estratégia LumiBot: dados econômicos, notícias, documentos da SEC, estratégias do Marketplace e conhecimento da comunidade.

![Dê superpoderes aos seus agentes, de graça](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

Seu assistente já está conectado ao BotSpot? Diga: “Conecte este projeto LumiBot ao BotSpot MCP.” Ele pode criar a chave API e salvar a configuração para você.

**[Conecte seus agentes](https://lumibot.lumiwealth.com/botspot_mcp.html)**

Execute este comando na pasta da estratégia, entre na conta e aprove a conexão; depois execute a estratégia novamente. As configurações ficam no arquivo `.env` do projeto, e o LumiBot adiciona as ferramentas de pesquisa automaticamente ao criar o agente. Defina no `system_prompt` o que pesquisar e peça fontes, datas e limitações dos dados históricos.

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## Conecte seu assistente de IA

**Deixe Claude, ChatGPT ou Codex criarem e testarem suas estratégias LumiBot.** Conecte o BotSpot MCP grátis uma vez para que Claude, ChatGPT, Codex, Cursor ou VS Code escrevam estratégias LumiBot válidas, executem backtests na nuvem com gráficos, consultem notícias e documentos da SEC grátis e vinculem sua corretora. O assistente ajuda no código; os agentes dentro da estratégia tomam as decisões durante a execução.

**[Conectar seu assistente de IA →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)** · Conexão gratuita (uso hospedado depende do plano) · Local: [habilidades gratuitas LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills) · Pesquisa na estratégia: [guia BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Hospede e execute sua estratégia 24/7

Execute o mesmo código LumiBot localmente para testes rápidos, em servidor próprio no Render ou Replit ([guia de hospedagem](https://lumibot.lumiwealth.com/deployment.html)) ou no BotSpot Cloud sem gerenciar servidores, cron jobs nem renovação manual de tokens da corretora.

**[Implantar sua estratégia →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [Guia completo de hospedagem](https://lumibot.lumiwealth.com/deployment.html)

## Competição semanal gratuita de trading com IA (Ganhe US$ 50)

> **GANHE US$ 50 TODA SEMANA · Seu bot consegue vencer o criador do LumiBot?**
>
> Enfrente Rob Grzesik (criador do LumiBot) em nossa competição semanal gratuita de trading com IA usando sua própria corretora ou uma conta de prática gratuita. Termine em 1º lugar acima do retorno semanal de Rob e leve US$ 50 em dinheiro (o prêmio acumula quando ninguém vence Rob).
>
> | Formato | Contas elegíveis | Prêmio | Custo |
> | :--- | :--- | :--- | :--- |
> | Ranking semanal contra Rob Grzesik | Sua corretora ou conta de prática gratuita | **US$ 50** para o #1 acima de Rob (prêmio acumulável) | **US$ 0** (Grátis, sem cartão) |
>
> **[Participar gratuitamente da competição →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**

## Explore o framework

[Exemplos Python](https://lumibot.lumiwealth.com/examples.html) · [Exemplos de IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Corretoras](https://lumibot.lumiwealth.com/brokers.all.html) · [Dados fundamentalistas](https://lumibot.lumiwealth.com/fundamentals.html) · [Hospedagem 24/7](https://lumibot.lumiwealth.com/deployment.html)

Operar envolve risco de perda. Uma simulação histórica não garante rentabilidade.
