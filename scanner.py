
import os
import time
import json
import requests

BASE = "https://open-api.bingx.com"
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]

STATE_FILE = "alert_state.json"
RSI_LENGTH = 6
session = requests.Session()

def api_get(path, params=None):
    response = session.get(
        BASE + path, params=params or {}, timeout=30
    )
    response.raise_for_status()
    result = response.json()
    if result.get("code") != 0:
        raise RuntimeError(result.get("msg", "BingX API error"))
    return result["data"]

def get_rsi(closes):
    if len(closes) < RSI_LENGTH + 1:
        return None

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]
    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:RSI_LENGTH]) / RSI_LENGTH
    avg_loss = sum(losses[:RSI_LENGTH]) / RSI_LENGTH

    for i in range(RSI_LENGTH, len(gains)):
        avg_gain = (
            avg_gain * (RSI_LENGTH - 1) + gains[i]
        ) / RSI_LENGTH
        avg_loss = (
            avg_loss * (RSI_LENGTH - 1) + losses[i]
        ) / RSI_LENGTH

    if avg_gain == 0 and avg_loss == 0:
        return 50.0
    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

def send_telegram(message):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    response = session.post(
        url,
        json={"chat_id": CHAT_ID, "text": message},
        timeout=30
    )
    response.raise_for_status()
    if not response.json().get("ok"):
        raise RuntimeError("Telegram rejected the message")

def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}

def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)

def scan():
    server = api_get("/openApi/swap/v2/server/time")
    now = int(server["serverTime"])

    contracts = api_get("/openApi/swap/v2/quote/contracts")

    symbols = sorted({
        item["symbol"]
        for item in contracts
        if item.get("status") == 1
        and item.get("currency") == "USDT"
        and item.get("symbol", "").endswith("-USDT")
    })

    print(f"Active USDT contracts: {len(symbols)}")
    state = load_state()

    for index, symbol in enumerate(symbols, 1):
        print(f"{index}/{len(symbols)}: {symbol}")

        for interval, duration in [
            ("1h", 3600000),
            ("1d", 86400000)
        ]:
            try:
                candles = api_get(
                    "/openApi/swap/v3/quote/klines",
                    {
                        "symbol": symbol,
                        "interval": interval,
                        "limit": 100
                    }
                )

                candles = sorted(
                    candles, key=lambda c: int(c["time"])
                )

                # Keep only fully closed candles
                closed = [
                    c for c in candles
                    if int(c["time"]) + duration <= now
                ]

                closes = [float(c["close"]) for c in closed]
                rsi = get_rsi(closes)

                if rsi is None:
                    continue

                candle_time = str(closed[-1]["time"])
                conditions = []

                if rsi <= 5:
                    conditions.append("Oversold <= 5")

                upper_limit = 98 if interval == "1h" else 97
                if rsi >= upper_limit:
                    conditions.append(
                        f"Overbought >= {upper_limit}"
                    )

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
                    print(f"Alert sent: {symbol} {interval}")

            except Exception as error:
                print(f"Error {symbol} {interval}: {error}")

            # BingX documents a 1 request/second limit for klines
            time.sleep(1.1)

    save_state(state)
    print("Scan completed.")

if __name__ == "__main__":
    scan()
