import os
import json
import time
from datetime import datetime, timezone, timedelta

import requests

BASE = "https://open-api.bingx.com"
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]

STATE_FILE = "alert_state.json"
RSI_LENGTH = 6
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "80"))
REQUEST_GAP_SECONDS = 0.25

# Sana'a / Yemen: UTC+3
YEMEN_TZ = timezone(timedelta(hours=3))

# Independent thresholds for each timeframe
TIMEFRAMES = {
    "1h": {"long": 5.0, "short": 98.0},
    "1d": {"long": 8.0, "short": 96.0},
}

session = requests.Session()
session.headers.update({"User-Agent": "BingX-RSI6-Telegram-Scanner/1.0"})
last_market_request = 0.0


def api_get(path, params=None, retries=4):
    """Public BingX market-data request with simple pacing and retries."""
    global last_market_request
    url = BASE + path

    for attempt in range(retries):
        try:
            elapsed = time.monotonic() - last_market_request
            if elapsed < REQUEST_GAP_SECONDS:
                time.sleep(REQUEST_GAP_SECONDS - elapsed)

            response = session.get(url, params=params or {}, timeout=25)
            last_market_request = time.monotonic()
            response.raise_for_status()
            payload = response.json()

            if payload.get("code") != 0:
                raise RuntimeError(
                    f"BingX API error {payload.get('code')}: "
                    f"{payload.get('msg', 'unknown error')}"
                )
            return payload.get("data")

        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(2 ** attempt)

    raise RuntimeError("BingX request failed")


def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)
        data.setdefault("cursor", 0)
        data.setdefault("alerts", {})
        return data
    except (FileNotFoundError, json.JSONDecodeError):
        return {"cursor": 0, "alerts": {}}


def save_state(state):
    temporary_file = STATE_FILE + ".tmp"
    with open(temporary_file, "w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, separators=(",", ":"))
    os.replace(temporary_file, STATE_FILE)


def get_rsi(closes):
    """Wilder RSI, calculated using the latest available candle close."""
    if len(closes) < RSI_LENGTH + 1:
        return None

    changes = [
        closes[index] - closes[index - 1]
        for index in range(1, len(closes))
    ]

    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]

    avg_gain = sum(gains[:RSI_LENGTH]) / RSI_LENGTH
    avg_loss = sum(losses[:RSI_LENGTH]) / RSI_LENGTH

    for index in range(RSI_LENGTH, len(gains)):
        avg_gain = (
            avg_gain * (RSI_LENGTH - 1) + gains[index]
        ) / RSI_LENGTH
        avg_loss = (
            avg_loss * (RSI_LENGTH - 1) + losses[index]
        ) / RSI_LENGTH

    if avg_gain == 0 and avg_loss == 0:
        return 50.0
    if avg_loss == 0:
        return 100.0
    if avg_gain == 0:
        return 0.0

    relative_strength = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + relative_strength))


def format_local_time(timestamp_ms, include_ms=False):
    moment = datetime.fromtimestamp(
        int(timestamp_ms) / 1000,
        tz=timezone.utc
    ).astimezone(YEMEN_TZ)

    if include_ms:
        return moment.strftime("%I:%M:%S.%f")[:-3]
    return moment.strftime("%I:%M %p")


def get_contracts():
    data = api_get("/openApi/swap/v2/quote/contracts")
    symbols = []

    for contract in data or []:
        symbol = contract.get("symbol", "")
        status = contract.get("status")
        currency = contract.get("currency", "")

        if (
            symbol.endswith("-USDT")
            and str(status) == "1"
            and currency.upper() == "USDT"
        ):
            symbols.append(symbol)

    return sorted(set(symbols))


def get_all_tickers():
    data = api_get("/openApi/swap/v2/quote/ticker")
    if isinstance(data, dict):
        data = [data]

    tickers = {}
    for ticker in data or []:
        symbol = ticker.get("symbol")
        if symbol:
            tickers[symbol] = ticker
    return tickers


def get_latest_price(symbol):
    # Fetch the latest price immediately before composing the Telegram alert.
    data = api_get(
        "/openApi/swap/v2/quote/price",
        {"symbol": symbol}
    )

    if isinstance(data, list):
        data = data[0] if data else {}

    if not isinstance(data, dict) or data.get("price") is None:
        raise RuntimeError(f"Latest price unavailable for {symbol}")

    return float(data["price"])


def get_latest_candles(symbol, interval):
    data = api_get(
        "/openApi/swap/v3/quote/klines",
        {
            "symbol": symbol,
            "interval": interval,
            "limit": 100
        }
    )

    if not data:
        return None

    candles = sorted(data, key=lambda candle: int(candle["time"]))
    # Intentionally include the newest returned candle. It may still be
    # forming, allowing REST polling to observe its latest available close.
    return candles


def send_telegram(message):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    response = session.post(
        url,
        json={"chat_id": CHAT_ID, "text": message},
        timeout=25
    )
    response.raise_for_status()

    result = response.json()
    if not result.get("ok"):
        raise RuntimeError(f"Telegram rejected the message: {result}")


def send_signal(symbol, interval, direction, threshold, candle_time,
                ticker_data, detected_ms):
    price = get_latest_price(symbol)

    volume = ticker_data.get("quoteVolume")
    if volume is None:
        volume = ticker_data.get("volume", "N/A")

    if direction == "Long":
        condition = f"Oversold <= {threshold:g}"
    else:
        condition = f"Overbought >= {threshold:g}"

    # Captured immediately before the Telegram API request.
    telegram_sent_ms = int(time.time() * 1000)
    delay_minutes = max(
        0.0, (telegram_sent_ms - detected_ms) / 60000.0
    )

    message = (
        "BingX (VIP trading coins)\n\n"
        f"Coin: {symbol}\n"
        f"Timeframe: {interval}\n"
        f"Signal: {condition}\n"
        f"{direction}\n\n"
        f"Price: {price:.10f}".rstrip("0").rstrip(".") + " USDT\n"
        f"Signal detected: {format_local_time(detected_ms, True)}\n"
        f"Telegram sent: {format_local_time(telegram_sent_ms, True)}\n"
        f"Delay: {delay_minutes:.6f} minutes\n\n"
        f"Volume: 24h Volume {volume}\n"
        f"Alert Delay: {delay_minutes:.6f} minutes\n"
        f"Candle time: {format_local_time(candle_time)}\n\n"
        "Developer: AlHakimi"
    )

    send_telegram(message)
    print(f"Alert sent: {symbol} {interval} {direction}")


def scan_one_symbol(symbol, tickers, state):
    ticker_data = tickers.get(symbol)
    if not ticker_data:
        print(f"No 24h ticker data for {symbol}")
        return

    for interval, thresholds in TIMEFRAMES.items():
        try:
            candles = get_latest_candles(symbol, interval)
            if not candles:
                continue

            closes = [float(candle["close"]) for candle in candles]
            rsi = get_rsi(closes)
            if rsi is None:
                continue

            candle_time = int(candles[-1]["time"])
            detected_ms = int(time.time() * 1000)

            state_key = f"{symbol}|{interval}"
            alert_state = state["alerts"].setdefault(
                state_key,
                {"long_armed": True, "short_armed": True}
            )

            long_condition = rsi <= thresholds["long"]
            short_condition = rsi >= thresholds["short"]

            # Re-arm a direction only after RSI exits that direction's zone.
            if not long_condition:
                alert_state["long_armed"] = True
            if not short_condition:
                alert_state["short_armed"] = True

            if long_condition and alert_state["long_armed"]:
                send_signal(
                    symbol, interval, "Long", thresholds["long"],
                    candle_time, ticker_data, detected_ms
                )
                alert_state["long_armed"] = False

            elif short_condition and alert_state["short_armed"]:
                send_signal(
                    symbol, interval, "Short", thresholds["short"],
                    candle_time, ticker_data, detected_ms
                )
                alert_state["short_armed"] = False

            state["alerts"][state_key] = alert_state

        except Exception as error:
            print(f"Error {symbol} {interval}: {error}")


def scan():
    state = load_state()

    print("Loading active BingX USDT perpetual contracts...")
    symbols = get_contracts()
    if not symbols:
        raise RuntimeError("BingX returned no active USDT perpetual contracts.")

    print(f"Active USDT contracts: {len(symbols)}")
    tickers = get_all_tickers()

    # Rotate through contracts in batches to stay within a short Actions run.
    start = int(state.get("cursor", 0)) % len(symbols)
    count = min(BATCH_SIZE, len(symbols))
    batch = [
        symbols[(start + offset) % len(symbols)]
        for offset in range(count)
    ]

    print(
        f"Scanning batch of {count} contracts "
        f"(cursor {start}); checking 1h and 1d."
    )

    for index, symbol in enumerate(batch, start=1):
        print(f"{index}/{count}: {symbol}")
        scan_one_symbol(symbol, tickers, state)

        # Persist progress and signal arming state during the run.
        state["cursor"] = (start + index) % len(symbols)
        save_state(state)

    print(f"Scan completed. Next cursor: {state['cursor']}")


if __name__ == "__main__":
    scan()
