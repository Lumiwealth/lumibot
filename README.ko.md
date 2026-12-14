<!-- entry-source-sha256: ef60bad3d687314497207b40f0f4381991b97c7fd15d6e82a169d1e4047bd0b2 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · **한국어** · [Português](README.pt.md) · [Русский](README.ru.md)

**AI 트레이딩 에이전트를 만들고 백테스트한 뒤, 같은 전략으로 거래하세요.**

LumiBot은 트레이딩 봇을 만드는 무료 오픈소스 Python 프레임워크입니다. Python 규칙, AI 에이전트의 판단 또는 둘을 결합해 전략을 만들 수 있습니다. 과거 데이터로 테스트하고 판단과 거래를 확인한 뒤 모의 또는 실거래 브로커에 연결합니다.

**전체 문서:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **관리형 클라우드:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [AI 코딩 에이전트용 BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link) · **매주 무료 대회 ($50 상금):** [무료 참가](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)

이 페이지는 영어 README와 문서 홈페이지의 요약입니다. 전체 코드는 [영어 README](README.md)와 [문서](https://lumibot.lumiwealth.com/)에서 확인하세요.

## LumiBot을 사용하는 이유

- **네이티브 AI 트레이딩:** 프롬프트에 따라 에이전트가 조사하고 추론하며 주문합니다.
- **거래 전에 백테스트:** 과거 데이터로 AI 판단과 Python 규칙을 평가하고 차트, 거래, 로그를 확인합니다.
- **백테스트와 거래에 같은 전략 사용:** 전략 클래스를 유지하고 데이터 소스와 브로커 실행 설정을 바꿉니다.
- **여러 자산군 지원:** [지원 브로커](https://lumibot.lumiwealth.com/brokers.all.html)에 따라 주식, 옵션, 선물, 외환, 암호화폐 및 예측 시장을 다룹니다.
- **무료 펀더멘털 데이터:** SEC 보고서의 손익계산서, 재무상태표, 현금흐름과 바로 쓰는 지표(PER, 마진, 성장률)를 각 날짜에 공개된 값 그대로 제공합니다. 백테스트에 미래 정보가 섞이지 않습니다. [펀더멘털 데이터](https://lumibot.lumiwealth.com/fundamentals.html).
- **의사결정이 브로커에게 전달됩니다.** 주문, 체결 및 의사결정 기록을 확인하세요. [실행 방식](https://lumibot.lumiwealth.com/execution_gap.html).

## 전략을 만드는 세 가지 방법

1. **[AI 네이티브 전략](README.md#run-your-first-ai-backtest):** 트레이딩 에이전트의 프롬프트를 수정합니다.
2. **[Python 전략](README.md#backtest-a-strategy):** Python으로 규칙을 작성합니다.
3. **[하이브리드 전략](README.md#build-a-hybrid-strategy):** Python 규칙과 AI 판단을 결합합니다.

## AI 어시스턴트 연결

**BotSpot MCP로 더 빠르게 구축.** Claude, ChatGPT, Codex, Cursor, VS Code 또는 다른 MCP 호환 어시스턴트를 연결해 LumiBot 전략 스킬, 무료 뉴스·경제·SEC 조사 데이터, 차트 포함 클라우드 백테스트, 예약 클라우드 호스팅, 커뮤니티, 마켓플레이스, 브로커 계좌 연결을 활용하세요. 코딩 어시스턴트는 코드 작성을 돕고, 전략 내부 에이전트가 실행 중 거래 판단을 수행합니다.

**[Claude, ChatGPT 또는 Codex 연결 →](https://botspot.trade/agents)** · 무료 연결 (호스팅 사용량은 요금제에 따라 다름) · 로컬 지원: [무료 LumiBot 트레이딩 스킬](https://github.com/Lumiwealth/lumibot-trading-skills) · 전략 내 조사 도구: [BotSpot MCP 가이드](https://lumibot.lumiwealth.com/botspot_mcp.html).

## 매주 무료 AI 트레이딩 대회 ($50 상금)

> **$50 상금 · LumiBot 창시자 Rob Grzesik에게 도전하세요**
>
> 보유한 브로커 계좌 또는 무료 모의 계좌로 매주 무료 AI 트레이딩 대회에 참가할 수 있습니다. 1위로 Rob의 주간 수익률을 넘기면 $50 상금 기회가 주어지며, 아무도 Rob을 이기지 못하면 상금이 이월됩니다.
>
> | 형식 | 참가 계좌 | 상금 | 참가비 |
> | :--- | :--- | :--- | :--- |
> | Rob Grzesik과의 주간 수익률 리더보드 | 본인 브로커 또는 무료 모의 계좌 | Rob을 이긴 1위에게 **$50** (이월 상금) | **$0** (무료, 카드 불필요) |
>
> **[무료 대회 참가하기 →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition)**

## 시작하기

Python 3.10 이상이 필요합니다. 무료 일봉 데이터를 사용하는 예제 백테스트를 실행하세요.

```bash
pip install lumibot
lumibot demo
```

AI 예제에는 모델 인증 정보가 필요하며 호출 비용이 발생할 수 있습니다. 모의 또는 실거래에는 브로커 계정과 인증 정보가 필요합니다. [AI 예제](README.md#run-your-first-ai-backtest), [CLI 설정](https://lumibot.lumiwealth.com/cli.html), [실행 모드](https://lumibot.lumiwealth.com/strategy_run_modes.html)를 확인하세요. 백테스트는 미래 성과를 보장하지 않습니다.

## 에이전트에 슈퍼파워를 더하세요, 무료 연결

LumiBot 전략에 BotSpot MCP를 연결하면 경제 데이터, 뉴스, SEC 문서, Marketplace 전략과 Community 지식을 활용할 수 있습니다.

![에이전트에 슈퍼파워를 더하세요, 무료 연결](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/readme/botspot_mcp_superpowers.png)

이미 도우미를 BotSpot에 연결했나요? “이 LumiBot 프로젝트를 BotSpot MCP에 연결해 줘”라고 요청하세요. 도우미가 API 키를 만들고 설정을 저장할 수 있습니다.

**[에이전트 연결하기](https://lumibot.lumiwealth.com/botspot_mcp.html)**

전략 폴더에서 아래 명령을 실행하고 로그인해 연결을 승인한 뒤 전략을 다시 실행하세요. 설정은 프로젝트의 `.env`에 저장되며, 에이전트를 만들 때 LumiBot이 조사 도구를 자동으로 연결합니다. `system_prompt`에 조사할 내용을 적고 출처, 날짜, 과거 데이터의 한계를 명시하도록 요청하세요.

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## 프레임워크 살펴보기

[Python 예제](https://lumibot.lumiwealth.com/examples.html) · [AI 예제](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [브로커](https://lumibot.lumiwealth.com/brokers.all.html) · [펀더멘털 데이터](https://lumibot.lumiwealth.com/fundamentals.html)

거래에는 손실 위험이 있습니다. 과거 시뮬레이션은 수익을 보장하지 않습니다.
