
import os
import time
import json
import requests

BASE_URLS = [
    "https://open-api.bingx.com",
    "https://open-api.bingx.pro"
]

CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]

STATE_FILE = "alert_state.json"
RSI_LENGTH = 6

def api_get(path, params=None):
    for base in BASE_URLS:
        try:
            response = requests.get(
                base + path,
                params=params or {},
                timeout=20
            )
            response.raise_for_status()
            result = response.json()

            if result.get("code") != 0:
                raise Exception(result.get("msg", "BingX API error"))

            return result["data"]
        except Exception:
            if base == BASE_URLS[-1]:
                raise
    return None

def get_rsi(closes, period=6):
    if len(closes) < period + 2:
        return None

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period
        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

def send_telegram(message):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    response = requests.post(
        url,
        json={"chat_id": CHAT_ID, "text": message},
        timeout=20
    )
    response.raise_for_status()

def load_state():
    try:
        with open(STATE_FILE, "r") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}

def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)

def scan():
    print("Getting BingX USDT perpetual contracts...")

    contracts = api_get("/openApi/swap/v2/quote/contracts")

    symbols = sorted({
        item["symbol"]
        for item in contracts
        if item.get("symbol", "").endswith("-USDT")
    })

    print(f"Found {len(symbols)} contracts.")

    state = load_state()

    for index, symbol in enumerate(symbols, 1):
        print(f"[{index}/{len(symbols)}] Checking {symbol}")

        for interval in ["1h", "1d"]:
            try:
                candles = api_get(
                    "/openApi/swap/v3/quote/klines",
                    {
                        "symbol": symbol,
                        "interval": interval,
                        "limit": 100
                    }
                )

                if not candles or len(candles) < 10:
                    continue

                # Use closed candles only
                closed = candles[:-1]
                closes = [float(c["close"]) for c in closed]
                rsi = get_rsi(closes, RSI_LENGTH)

                if rsi is None:
                    continue

                candle_time = str(closed[-1]["time"])

                conditions = []

                if interval == "1h":
                    if rsi <= 5:
                        conditions.append("Oversold (RSI <= 5)")
                    if rsi >= 98:
                        conditions.append("Overbought (RSI >= 98)")

                if interval == "1d":
                    if rsi <= 5:
                        conditions.append("Oversold (RSI <= 5)")
                    if rsi >= 97:
                        conditions.append("Overbought (RSI >= 97)")

                for condition in conditions:
                    key = f"{symbol}_{interval}_{condition}"

                    if state.get(key) == candle_time:
                        continue

                    message = (
                        "BingX RSI 6 Alert\n\n"
                        f"Coin: {symbol}\n"
                        f"Timeframe: {interval}\n"
                        f"RSI: {rsi:.2f}\n"
                        f"Signal: {condition}\n"
                        f"Candle time: {candle_time}"
                    )

                    send_telegram(message)
                    state[key] = candle_time
                    save_state(state)

                    print(f"Alert sent: {symbol} {interval} RSI {rsi:.2f}")

            except Exception as error:
                print(f"Error with {symbol} {interval}: {error}")

            time.sleep(0.06)

    save_state(state)
    print("Scan completed.")

if __name__ == "__main__":
    scan()
