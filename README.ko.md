<!-- entry-source-sha256: a90ac4a788117470ee432a8163c75c4055e21d842920e4e6d3d56b9b6e610335 -->

# LumiBot AI Trading

[English](README.md) · [中文](README.zh-CN.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [日本語](README.ja.md) · **한국어** · [Português](README.pt.md) · [Русский](README.ru.md)

**AI 트레이딩 에이전트를 만들고 백테스트한 뒤, 같은 전략으로 거래하세요.**

LumiBot은 트레이딩 봇을 만드는 무료 오픈소스 Python 프레임워크입니다. Python 규칙, AI 에이전트의 판단 또는 둘을 결합해 전략을 만들 수 있습니다. 과거 데이터로 테스트하고 판단과 거래를 확인한 뒤 모의 또는 실거래 브로커에 연결합니다.

**매주 무료 대회 ($50 상금):** [무료 참가](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_top_competition) · **전체 문서:** [lumibot.lumiwealth.com](https://lumibot.lumiwealth.com/?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_docs_link) · **관리형 클라우드:** [BotSpot.trade](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_text_link) · **MCP:** [AI 코딩 에이전트용 BotSpot](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_link)

> **강력 추천: 무료 [BotSpot MCP](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_free)를 연결하세요.** Claude, Codex, Antigravity, Cursor, VS Code 또는 ChatGPT에 LumiBot 전략 구축 스킬, 무료 뉴스·경제·SEC 공시 데이터, 차트 포함 클라우드 백테스트, 24/7 예약 클라우드 배포, 커뮤니티 및 마켓플레이스, 원클릭 브로커 연동을 제공합니다. LumiBot 자체 AI 에이전트에도 실시간 리서치 도구를 연결합니다(`lumibot connect botspot`). [연결 이유 보기](https://lumibot.lumiwealth.com/botspot_mcp.html?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=top_mcp_why#why-botspot-mcp)

이 페이지는 영어 README와 문서 홈페이지의 요약입니다. 전체 코드는 [영어 README](README.md)와 [문서](https://lumibot.lumiwealth.com/)에서 확인하세요.

## LumiBot을 사용하는 이유

- **네이티브 AI 트레이딩:** 프롬프트에 따라 에이전트가 조사하고 추론하며 주문합니다.
- **거래 전에 백테스트:** 과거 데이터로 AI 판단과 Python 규칙을 평가하고 차트, 거래, 로그를 확인합니다.
- **백테스트와 거래에 같은 전략 사용:** 전략 클래스를 유지하고 데이터 소스와 브로커 실행 설정을 바꿉니다.
- **여러 자산군 지원:** [지원 브로커](https://lumibot.lumiwealth.com/brokers.all.html)에 따라 주식, 옵션, 선물, 외환, 암호화폐 및 예측 시장을 다룹니다.
- **무료 펀더멘털 데이터:** SEC 보고서의 손익계산서, 재무상태표, 현금흐름과 바로 쓰는 지표(PER, 마진, 성장률)를 각 날짜에 공개된 값 그대로 제공합니다. 백테스트에 미래 정보가 섞이지 않습니다. [펀더멘털 데이터](https://lumibot.lumiwealth.com/fundamentals.html).
- **의사결정이 브로커에게 전달됩니다.** 주문, 체결 및 의사결정 기록을 확인하세요. [실행 방식](https://lumibot.lumiwealth.com/execution_gap.html).

## 전략을 만드는 세 가지 방법

1. **[AI 네이티브 전략](README.md#run-your-first-ai-backtest):** 시장을 조사하고 주문을 실행하는 트레이딩 에이전트의 프롬프트를 작성합니다.
2. **[Python 전략](README.md#backtest-a-strategy):** 결정적 규칙, 기술 지표, SEC 펀더멘털 스크리닝을 Python으로 작성합니다.
3. **[하이브리드 전략](README.md#build-a-hybrid-strategy):** Python 신호 및 리스크 관리와 읽기 전용 AI 검토를 결합합니다.

## 시작하기

Python 3.10 이상이 필요합니다. 무료 일봉 데이터를 사용하는 예제 백테스트를 실행하세요.

```bash
pip install lumibot
lumibot demo
```

AI 예제에는 모델 인증 정보가 필요하며 호출 비용이 발생할 수 있습니다. 모의 또는 실거래에는 브로커 계정과 인증 정보가 필요합니다. [AI 예제](README.md#run-your-first-ai-backtest), [CLI 설정](https://lumibot.lumiwealth.com/cli.html), [실행 모드](https://lumibot.lumiwealth.com/strategy_run_modes.html)를 확인하세요. 백테스트는 미래 성과를 보장하지 않습니다.

## 매주 무료 AI 트레이딩 대회 ($50 상금)

> **매주 $50 상금 · 이번 주 AI 트레이딩에서 저를 이길 수 있을까요?**
>
> 보유한 브로커 계좌 또는 무료 모의 계좌로 LumiBot 창시자 Rob Grzesik과 실시간으로 경쟁하세요. 주간 수익률을 넘기면 $50 현금 상금을 받으며, 아무도 Rob을 이기지 못하면 다음 주 상금이 $50 늘어납니다.
>
> | 형식 | 참가 계좌 | 상금 | 참가비 |
> | :--- | :--- | :--- | :--- |
> | Rob Grzesik과의 주간 수익률 리더보드 | 본인 브로커 또는 무료 모의 계좌 | Rob을 이긴 1위에게 **$50** (승자 없으면 +$50 증액) | **$0** (무료, 카드 불필요) |
>
> **[무료 대회 참가하기 →](https://botspot.trade/challenges?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_card_cta)**
>
> *구매 불필요. 만 18+ 세 이상 적격 참가자 대상이며 금지 지역에서는 무효입니다. 주최: Lumiwealth, Inc. 공식 규칙, 이용약관 및 위험 고지: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=weekly_competition&utm_content=readme_competition_terms).*

## AI 어시스턴트 연결 및 에이전트 슈퍼파워

**BotSpot MCP로 LumiBot 에이전트에 슈퍼파워를 더하세요.** 무료 BotSpot MCP를 Claude, Codex, Antigravity(및 Cursor, VS Code, ChatGPT 웹·모바일, 로컬 설치 불필요)에 한 번 연결하면 무료 시장·SEC 데이터, Spot Charts 클라우드 백테스트, 실시간 주문 추적, 원클릭 브로커 연결과 24/7 클라우드 배포를 바로 사용할 수 있습니다.

![Claude, Codex, Antigravity 및 LumiBot 에이전트용 BotSpot MCP](https://raw.githubusercontent.com/Lumiwealth/lumibot/dev/docs/assets/docs-cards/banner-botspot-mcp.png)

**[무료 MCP 연결 →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot&utm_content=readme_mcp_card_cta)** · 무료 연결 (호스팅 사용량은 요금제에 따라 다름) · 로컬 지원: [무료 LumiBot 트레이딩 스킬](https://github.com/Lumiwealth/lumibot-trading-skills) · 전략 내 조사 도구: [BotSpot MCP 가이드](https://lumibot.lumiwealth.com/botspot_mcp.html)

Python 전략 안에 직접 리서치 도구를 붙이려면 전략 폴더에서 아래 명령을 실행하세요(또는 Claude Code, Codex, Antigravity, Cursor에 “이 LumiBot 프로젝트를 BotSpot MCP에 연결해 줘”라고 요청하세요).

```bash
lumibot connect botspot
```

[BotSpot MCP → LumiBot](README.md#strategy-botspot-research)

## 전략을 24/7 호스팅하고 실행하기

**전용 VPS보다 저렴하게, 몇 초 만에 LumiBot을 24/7 배포하세요.** 로컬에서 작성한 동일한 LumiBot 전략을 올려 빠르게 가동하고 내장 시장 데이터, 브로커 토큰 자동 갱신, 실시간 주문 추적, 알림, 즉시 중단 스위치를 한곳에서 관리하세요. Render·Replit 셀프 호스팅도 가능합니다([호스팅 가이드](https://lumibot.lumiwealth.com/deployment.html)).

**[내 봇 배포하기 →](https://botspot.trade/agents?utm_source=github&utm_medium=readme&utm_campaign=lumibot_cloud&utm_content=readme_hosting)** · [호스팅 및 배포 가이드](https://lumibot.lumiwealth.com/deployment.html)

## 프레임워크 살펴보기

[Python 예제](https://lumibot.lumiwealth.com/examples.html) · [AI 예제](https://lumibot.lumiwealth.com/agents_examples.html) · [Strategy API](https://lumibot.lumiwealth.com/strategy_api_overview.html) · [브로커](https://lumibot.lumiwealth.com/brokers.all.html) · [펀더멘털 데이터](https://lumibot.lumiwealth.com/fundamentals.html) · [24/7 호스팅](https://lumibot.lumiwealth.com/deployment.html)

본 오픈소스 소프트웨어는 GNU GPL v3 라이선스에 따라 있는 그대로(AS IS, 무보증) 제공되며 교육 및 소프트웨어 도구 목적 전용으로 투자 자문이 아닙니다. Lumiwealth, Inc.는 등록 투자자문사, 브로커-딜러 또는 상품거래자문사(CTA)가 아닙니다. 거래에는 상당한 손실 위험이 따르며 백테스트 및 과거 성과는 가상 결과(17 CFR 4.41)로서 미래 수익을 보장하지 않습니다. 전체 약관 및 위험 고지: [https://botspot.trade/terms](https://botspot.trade/terms?utm_source=github&utm_medium=readme&utm_campaign=lumibot_ai_trading&utm_content=readme_disclaimer_terms).
