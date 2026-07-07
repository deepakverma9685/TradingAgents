# 🔥 TradingAgents — Devil's Platform Overview

> *"Think like a pro trader who makes 1Cr daily. A platform that delivers reports with 99.95% accuracy."*

---

## What TradingAgents Actually Does

**TradingAgents** is an **AI-powered multi-agent trading framework** that simulates a real trading firm using multiple LLM-powered agents that collaborate to analyze stocks and produce a **Buy/Hold/Sell decision** with detailed reasoning.

---

## The Core Pipeline (13 Agents in 4 Teams)

### 1️⃣ Analyst Team — *Data Collection & Analysis*

| Agent | What It Does |
|-------|-------------|
| **📊 Market Analyst** | Pulls price data, calculates technical indicators (MACD, RSI, SMA, Bollinger Bands), analyzes trends & momentum |
| **💬 Sentiment Analyst** | Scrapes StockTwits, Reddit (`r/IndianStockMarket`, `r/DalalStreetTalks`, etc.) to gauge market mood |
| **📰 News Analyst** | Fetches news headlines, macro indicators (GDP, inflation, interest rates), insider transactions, prediction markets |
| **📈 Fundamentals Analyst** | Evaluates financial statements — balance sheet, income statement, cash flow, P/E ratio, revenue growth |

### 2️⃣ Research Team — *Debate & Challenge*

| Agent | What It Does |
|-------|-------------|
| **🐂 Bull Researcher** | Argues FOR the stock — finds reasons to be bullish |
| **🐻 Bear Researcher** | Argues AGAINST the stock — finds risks & red flags |
| **👨‍💼 Research Manager** | Moderates the debate, weighs arguments, produces a balanced investment plan |

They engage in **structured debate rounds** (configurable, default 1-2 rounds) where each side critiques the other's arguments.

### 3️⃣ Trader Agent — *Execution Planning*

| Agent | What It Does |
|-------|-------------|
| **💰 Trader** | Takes the research report and decides: **entry price, position size, stop-loss, take-profit, holding period** |

### 4️⃣ Risk Management Team — *Risk Assessment & Final Decision*

| Agent | What It Does |
|-------|-------------|
| **🔥 Aggressive Analyst** | Evaluates upside potential — how much can we gain? |
| **⚖️ Neutral Analyst** | Balanced risk assessment |
| **🛡️ Conservative Analyst** | Focuses on downside protection — what could go wrong? |
| **🏦 Portfolio Manager** | **Makes the final call** — Buy / Overweight / Hold / Underweight / Sell with conviction level & reasoning |

---

## Data Sources Used

| Source | Purpose |
|--------|---------|
| **Yahoo Finance (yfinance)** | Stock prices, historical data, indices, crypto |
| **NSE (`.NS`) / BSE (`.BO`)** | Indian market data via Yahoo Finance |
| **StockTwits** | Social sentiment from traders |
| **Reddit** | `r/IndianStockMarket`, `r/DalalStreetTalks`, `r/IndianStreetBets` |
| **FRED (Federal Reserve)** | Macro indicators — GDP, inflation, interest rates |
| **Polymarket** | Prediction markets for global events |
| **Alpha Vantage** | Alternative market data |
| **NSE India (Direct APIs)** | FII/DII data, India VIX, market breadth, sectoral indices |

---

## Output — The Final Decision

A **final trade decision** with:

| Field | Description |
|-------|-------------|
| **Rating** | Buy / Overweight / Hold / Underweight / Sell |
| **Conviction** | Confidence percentage |
| **Entry Price** | Recommended buy range |
| **Stop-Loss** | Downside protection level |
| **Take-Profit** | Target price |
| **Position Size** | % of portfolio to allocate |
| **Holding Period** | Recommended duration |
| **Full Reasoning** | Every agent's analysis along the way |

---

## Key Features

- **Multi-LLM Support**: DeepSeek, OpenAI (GPT), Anthropic (Claude), Google (Gemini), Grok, Ollama (local), OpenRouter, Azure
- **Indian Market Optimized**: NSE/BSE tickers, Indian news queries, Indian subreddits, NSE FII/DII data
- **Memory System**: Learns from past trades — reflects on what worked/wrong
- **Checkpoint Resume**: If analysis crashes, resumes from last step
- **Web UI**: Real-time progress with SSE streaming, cancel button, saved reports
- **Docker**: Containerized deployment
- **13 Agents**: Full multi-agent pipeline from data collection to final decision

---

## What It's NOT

| ❌ | Not a live trading bot (no real order execution) |
| ❌ | Not financial advice (research tool only) |
| ❌ | Not guaranteed profitable (LLM-based, non-deterministic) |

---

## Quick Start

```bash
# Clone
git clone https://github.com/TauricResearch/TradingAgents.git
cd TradingAgents

# Set up API keys
cp .env.example .env
# Edit .env with your DEEPSEEK_API_KEY (or other provider)

# Run with Docker (Web UI)
docker compose up tradingagents-web

# Open browser → http://localhost:8080
# Enter ticker (e.g. RELIANCE.NS, TCS.NS, AAPL) and click Start
```

---

## Web UI Features

| Feature | Description |
|---------|-------------|
| **Real-time Progress** | SSE streaming shows agent status as they complete |
| **12-Agent Grid** | Visual progress of all 13 agents |
| **Live Feed** | See every tool call and agent message in real-time |
| **Cancel Button** | Hard stop analysis at any time |
| **Saved Reports** | Every analysis is saved as JSON with full details |
| **Reports Browser** | Browse, view, and download past reports |
| **Indian Market Ready** | Use `.NS` for NSE, `.BO` for BSE stocks |

---

*Built for Indian & Global Markets — Tauric Research*
