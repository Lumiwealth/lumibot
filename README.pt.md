<!-- entry-source-sha256: ffa0bda516b1ca5df928f8b7c4c50194f17f702f7d19c869800eea67fe64e25a -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · **Português** · [Русский](README.ru.md)

**Crie agentes de trading com IA. Faça backtests. Opere com a mesma estratégia.**

O LumiBot é um framework Python gratuito e de código aberto para criar bots de trading. Escreva regras em Python, deixe os agentes de IA tomarem decisões ou combine os dois. Rode backtests históricos, examine decisões e operações e conecte uma corretora para operar em simulação ou com dinheiro real.

**Documentação completa:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **Nuvem gerenciada:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [BotSpot para agentes de código](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **Sessão ao vivo gratuita:** [AI Trading Challenge](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_challenge_link)

Esta página resume o README em inglês e a página inicial da documentação. O código completo está no [README em inglês](README.md) e na [documentação](https://lumibot.lumiwealth.com/).

## Assista à gravação da construção ao vivo com IA da semana passada

<p align="center">
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">
    <img src="https://i.ytimg.com/vi/iLnG8AQvjLM/maxresdefault.jpg" alt="Assista Rob Grzesik construir e operar com LumiBot ao vivo" width="560">
  </a>
</p>

<p align="center">
  <a href="https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=video_preview"><strong>Garantir vaga gratuita</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp"><strong>Conectar BotSpot MCP grátis</strong></a>
  &nbsp;&middot;&nbsp;
  <a href="https://www.youtube.com/watch?v=iLnG8AQvjLM">Assistir à gravação de 53 minutos no YouTube</a>
</p>

| Caminho | O que você recebe | Comece aqui |
| --- | --- | --- |
| **Construção semanal ao vivo gratuita (AI Trading Challenge)** | Assista Rob Grzesik (criador do LumiBot) construir, testar e revisar uma estratégia de trading com IA ao vivo no Zoom toda semana. Gratuito, sem cartão de crédito. | [Garantir vaga gratuita](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_challenge) |
| **BotSpot Cloud & MCP** | Backtests hospedados, dados da SEC e de mercado, execução agendada na nuvem e MCP para Claude, ChatGPT, Codex e Cursor. | [Conectar BotSpot MCP grátis](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=split_table_mcp) |

## Por que LumiBot

- **Trading nativo com IA:** agentes pesquisam, raciocinam e enviam ordens com base nos seus prompts.
- **Backtest antes de operar:** avalie decisões da IA e regras Python com dados históricos, gráficos, operações e registros.
- **A mesma estratégia para backtest e trading:** mantenha a classe da estratégia; troque a fonte de dados e a configuração de execução da corretora.
- **Várias classes de ativos:** ações, opções, futuros, câmbio, cripto e mercados de previsão, conforme as [corretoras compatíveis](https://lumibot.lumiwealth.com/brokers.all.html).
- **Dados fundamentalistas grátis:** demonstrações de resultados, balanços e fluxo de caixa dos relatórios da SEC, e indicadores prontos (P/L, margens, crescimento) como eram conhecidos em cada data. Os backtests não veem o futuro. [Dados fundamentalistas](https://lumibot.lumiwealth.com/fundamentals.html).
- **A decisão chega a uma corretora.** Consulte ordens, execuções e registros de decisão. [Como a execução funciona](https://lumibot.lumiwealth.com/execution_gap.html).

## Conecte seu assistente de IA

**Desenvolva mais rápido com BotSpot MCP**

Use Claude, ChatGPT, Codex, Cursor, VS Code ou outro assistente compatível com MCP. O assistente de programação ajuda a escrever e testar o código; os agentes dentro da estratégia tomam as decisões durante a execução.

O BotSpot MCP oferece habilidades de criação, dados de pesquisa gratuitos, backtests com gráficos, hospedagem agendada, comunidade, marketplace e conexão de contas de corretora. A conexão é gratuita; o uso hospedado depende do plano.

**[Conecte seu assistente de IA](https://botspot.trade/agents)**

Para ajuda local de programação, instale as [habilidades gratuitas de trading LumiBot](https://github.com/Lumiwealth/lumibot-trading-skills). Para ferramentas de pesquisa dentro da estratégia, consulte o [guia BotSpot MCP](https://lumibot.lumiwealth.com/botspot_mcp.html).

## Três maneiras de criar uma estratégia

1. **[Estratégias nativas de IA](README.md#run-your-first-ai-backtest):** edite os prompts do agente de trading.
2. **[Estratégias Python](README.md#backtest-a-strategy):** escreva as regras em Python.
3. **[Estratégias híbridas](README.md#build-a-hybrid-strategy):** combine regras Python e decisões da IA.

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

## Explore o framework

[Exemplos Python](https://lumibot.lumiwealth.com/examples.html) · [Exemplos de IA](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [Corretoras](https://lumibot.lumiwealth.com/brokers.all.html) · [Dados fundamentalistas](https://lumibot.lumiwealth.com/fundamentals.html)

Operar envolve risco de perda. Uma simulação histórica não garante rentabilidade.
