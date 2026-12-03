import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ============================================================
# BingX RSI 6 Telegram Scanner - REST API continuous loop / GitHub Actions
# Runs for a bounded session, then GitHub Actions stops the job.
# Kline REST calls are conservatively paced at about one request per second.
# ============================================================

BASE_URL = "https://open-api.bingx.com"
STATE_FILE = Path("alert_state.json")
LOCAL_TZ = ZoneInfo("Asia/Aden")

RSI_LENGTH = 6
TIMEFRAMES = {
    "1h": {"interval": "1h", "long": 5.0, "short": 98.0},
    "1d": {"interval": "1d", "long": 8.0, "short": 96.0},
}

KLINE_LIMIT = 100
MAX_WORKERS = 20

# General market-data pacing; kline calls have a stricter separate limiter.
GLOBAL_REQUEST_INTERVAL = 0.025
KLINE_REQUEST_INTERVAL = 1.05

TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

_thread_local = threading.local()
_global_rate_lock = threading.Lock()
_last_global_request = 0.0
_kline_rate_lock = threading.Lock()
_last_kline_request = 0.0
_price_rate_lock = threading.Lock()
_last_price_request = 0.0


def get_session():
    """One reusable HTTP session per worker thread."""
    if not hasattr(_thread_local, "session"):
        session = requests.Session()
        retry = Retry(
            total=3,
            connect=3,
            read=3,
            backoff_factor=0.4,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(["GET"]),
            respect_retry_after_header=True,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=30, pool_maxsize=30)
        session.mount("https://", adapter)
        _thread_local.session = session
    return _thread_local.session


def pace_bingx_requests(path):
    global _last_global_request, _last_kline_request

    # Conservative pacing for klines: no more than one request per second
    # across all symbols from this runner/IP.
    if path.endswith('/klines'):
        with _kline_rate_lock:
            now = time.monotonic()
            wait = KLINE_REQUEST_INTERVAL - (now - _last_kline_request)
            if wait > 0:
                time.sleep(wait)
            _last_kline_request = time.monotonic()
        return

    with _global_rate_lock:
        now = time.monotonic()
        wait = GLOBAL_REQUEST_INTERVAL - (now - _last_global_request)
        if wait > 0:
            time.sleep(wait)
        _last_global_request = time.monotonic()


def bingx_get(path, params=None):
    pace_bingx_requests(path)
    response = get_session().get(
        BASE_URL + path,
        params=params or {},
        timeout=25,
    )
    response.raise_for_status()
    payload = response.json()

    if not isinstance(payload, dict):
        raise RuntimeError(f"Unexpected BingX response for {path}")

    code = payload.get("code", 0)
    if str(code) not in ("0", "None"):
        raise RuntimeError(
            f"BingX error {code}: {payload.get('msg', 'Unknown error')}"
        )

    return payload.get("data")


def load_state():
    if not STATE_FILE.exists():
        return {"zones": {}}

    try:
        with STATE_FILE.open("r", encoding="utf-8") as file:
            data = json.load(file)
        if not isinstance(data, dict):
            return {"zones": {}}
        zones = data.get("zones", {})
        return {"zones": zones if isinstance(zones, dict) else {}}
    except Exception as exc:
        logging.warning("Could not read saved state; starting fresh: %s", exc)
        return {"zones": {}}


def save_state(state):
    temporary = STATE_FILE.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, indent=2)
    temporary.replace(STATE_FILE)


def get_active_usdt_contracts():
    data = bingx_get("/openApi/swap/v2/quote/contracts")
    if not isinstance(data, list):
        raise RuntimeError("BingX contracts response was not a list")

    symbols = []
    for contract in data:
        symbol = str(contract.get("symbol", "")).upper()
        status = str(contract.get("status", ""))
        currency = str(contract.get("currency", "")).upper()

        if (
            symbol.endswith("-USDT")
            and currency == "USDT"
            and status == "1"
        ):
            symbols.append(symbol)

    return sorted(set(symbols))


def get_24h_ticker_map():
    data = bingx_get("/openApi/swap/v2/quote/ticker")
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list):
        return {}

    result = {}
    for item in data:
        symbol = str(item.get("symbol", "")).upper()
        if symbol:
            result[symbol] = item
    return result


def get_klines(symbol, interval):
    data = bingx_get(
        "/openApi/swap/v3/quote/klines",
        {
            "symbol": symbol,
            "interval": interval,
            "limit": KLINE_LIMIT,
        },
    )

    if not isinstance(data, list):
        raise RuntimeError(f"No kline list for {symbol} {interval}")

    candles = []
    for candle in data:
        try:
            candles.append({
                "time": int(candle["time"]),
                "close": float(candle["close"]),
            })
        except (KeyError, TypeError, ValueError):
            continue

    candles.sort(key=lambda item: item["time"])
    if len(candles) < RSI_LENGTH + 1:
        raise RuntimeError(f"Not enough candles for {symbol} {interval}")

    return candles


def calculate_rsi(closes, length=RSI_LENGTH):
    """Wilder RSI, using the latest close returned by BingX."""
    if len(closes) < length + 1:
        return None

    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]

    avg_gain = sum(gains[:length]) / length
    avg_loss = sum(losses[:length]) / length

    for index in range(length, len(gains)):
        avg_gain = ((avg_gain * (length - 1)) + gains[index]) / length
        avg_loss = ((avg_loss * (length - 1)) + losses[index]) / length

    if avg_gain == 0 and avg_loss == 0:
        return 50.0
    if avg_loss == 0:
        return 100.0
    if avg_gain == 0:
        return 0.0

    relative_strength = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + relative_strength))


def scan_one_symbol(symbol):
    """Fetch both timeframes; global kline limiter paces all symbols."""
    output = []
    for index, timeframe in enumerate(("1h", "1d")):
        try:
            candles = get_klines(symbol, TIMEFRAMES[timeframe]["interval"])
            rsi = calculate_rsi([candle["close"] for candle in candles])
            output.append({
                "symbol": symbol,
                "timeframe": timeframe,
                "rsi": rsi,
                "candle_time": candles[-1]["time"],
            })
        except Exception as exc:
            logging.warning("Skip %s %s: %s", symbol, timeframe, exc)


    return output


def get_latest_price(symbol):
    """Fetch the latest traded price immediately before sending an alert."""
    global _last_price_request

    with _price_rate_lock:
        now = time.monotonic()
        wait = 1.05 - (now - _last_price_request)
        if wait > 0:
            time.sleep(wait)
        _last_price_request = time.monotonic()

    data = bingx_get(
        "/openApi/swap/v1/ticker/price",
        {"symbol": symbol},
    )

    if isinstance(data, list):
        data = next(
            (item for item in data if item.get("symbol") == symbol),
            None,
        )

    if not isinstance(data, dict) or data.get("price") is None:
        raise RuntimeError(f"Could not get latest price for {symbol}")

    return float(data["price"])


def format_number(value):
    return f"{value:,.10f}".rstrip("0").rstrip(".")


def format_clock(milliseconds):
    dt = datetime.fromtimestamp(milliseconds / 1000, tz=LOCAL_TZ)
    return dt.strftime("%I:%M %p")


def format_timestamp(dt):
    return dt.astimezone(LOCAL_TZ).strftime("%H:%M:%S.%f")[:-3]


def get_signal(timeframe, rsi):
    settings = TIMEFRAMES[timeframe]

    if rsi <= settings["long"]:
        return "long", f"Oversold <= {settings['long']:g}"

    if rsi >= settings["short"]:
        return "short", f"Overbought >= {settings['short']:g}"

    return None, None


def build_message(
    symbol,
    timeframe,
    signal_label,
    direction,
    price,
    detected_at,
    sent_at,
    delay_minutes,
    volume_text,
    alert_delay_minutes,
    candle_time,
):
    return (
        "BingX (VIP trading coins)\n\n"
        f"Coin: {symbol}\n"
        f"Timeframe: {timeframe}\n"
        f"Signal: {signal_label}\n"
        f"{direction}\n\n"
        f"Price: {format_number(price)} USDT\n"
        f"Signal detected: {format_timestamp(detected_at)}\n"
        f"Telegram sent: {format_timestamp(sent_at)}\n"
        f"Delay: {delay_minutes:.5f} minutes\n\n"
        f"Volume: 24h Volume {volume_text}\n"
        f"Alert Delay: {alert_delay_minutes:.5f} minutes\n"
        f"Candle time: {format_clock(candle_time)}\n\n"
        "Developer: AlHakimi"
    )


def send_telegram_alert(
    symbol,
    timeframe,
    signal_label,
    direction,
    price,
    detected_at,
    volume_text,
    candle_time,
):
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    # The Telegram API response time is measured, then the sent message is
    # edited once so both timing fields show measured values.
    request_started = datetime.now(LOCAL_TZ)
    initial_text = build_message(
        symbol=symbol,
        timeframe=timeframe,
        signal_label=signal_label,
        direction=direction,
        price=price,
        detected_at=detected_at,
        sent_at=request_started,
        delay_minutes=max(0.0, (request_started - detected_at).total_seconds() / 60),
        volume_text=volume_text,
        alert_delay_minutes=0.0,
        candle_time=candle_time,
    )

    started_monotonic = time.monotonic()
    response = requests.post(
        url,
        json={
            "chat_id": TELEGRAM_CHAT_ID,
            "text": initial_text,
        },
        timeout=25,
    )
    response.raise_for_status()
    telegram_result = response.json()

    if not telegram_result.get("ok"):
        raise RuntimeError(f"Telegram send failed: {telegram_result}")

    response_finished = datetime.now(LOCAL_TZ)
    alert_delay_minutes = (
        time.monotonic() - started_monotonic
    ) / 60.0
    total_delay_minutes = (
        response_finished - detected_at
    ).total_seconds() / 60.0

    message_id = telegram_result["result"]["message_id"]
    final_text = build_message(
        symbol=symbol,
        timeframe=timeframe,
        signal_label=signal_label,
        direction=direction,
        price=price,
        detected_at=detected_at,
        sent_at=response_finished,
        delay_minutes=max(0.0, total_delay_minutes),
        volume_text=volume_text,
        alert_delay_minutes=max(0.0, alert_delay_minutes),
        candle_time=candle_time,
    )

    edit_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    edit_response = requests.post(
        edit_url,
        json={
            "chat_id": TELEGRAM_CHAT_ID,
            "message_id": message_id,
            "text": final_text,
        },
        timeout=25,
    )
    edit_response.raise_for_status()
    edit_result = edit_response.json()

    if not edit_result.get("ok"):
        logging.warning(
            "Message sent, but timing update failed for %s %s",
            symbol,
            timeframe,
        )

    logging.info("Telegram alert sent: %s %s %s", symbol, timeframe, direction)


def scan_cycle(state):
    """Scan every active USDT contract once, then persist alert state."""
    zones = state["zones"]

    logging.info("Loading active BingX USDT perpetual contracts...")
    symbols = get_active_usdt_contracts()
    logging.info("Found %s active USDT contracts", len(symbols))

    logging.info("Loading 24h ticker information...")
    ticker_map = get_24h_ticker_map()

    scan_results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(scan_one_symbol, symbol): symbol
            for symbol in symbols
        }

        for future in as_completed(futures):
            symbol = futures[future]
            try:
                scan_results.extend(future.result())
            except Exception as exc:
                logging.warning("Worker failed for %s: %s", symbol, exc)

    scan_results.sort(key=lambda item: (item["symbol"], item["timeframe"]))

    for item in scan_results:
        symbol = item["symbol"]
        timeframe = item["timeframe"]
        rsi = item["rsi"]

        if rsi is None:
            continue

        state_key = f"{symbol}|{timeframe}"
        direction, signal_label = get_signal(timeframe, rsi)

        # Leaving both threshold zones rearms this symbol/timeframe.
        if direction is None:
            if state_key in zones:
                del zones[state_key]
                save_state(state)
            continue

        # Still inside the same zone: do not send a duplicate.
        if zones.get(state_key) == direction:
            continue

        detected_at = datetime.now(LOCAL_TZ)

        try:
            price = get_latest_price(symbol)

            ticker = ticker_map.get(symbol, {})
            quote_volume = ticker.get("quoteVolume")
            if quote_volume is None:
                volume_text = "N/A"
            else:
                volume_text = f"{format_number(float(quote_volume))} USDT"

            send_telegram_alert(
                symbol=symbol,
                timeframe=timeframe,
                signal_label=signal_label,
                direction=direction.capitalize(),
                price=price,
                detected_at=detected_at,
                volume_text=volume_text,
                candle_time=item["candle_time"],
            )

            zones[state_key] = direction
            save_state(state)

        except Exception as exc:
            logging.error(
                "Could not send alert for %s %s: %s",
                symbol,
                timeframe,
                exc,
            )

    save_state(state)
    logging.info("One full scan cycle completed. State saved.")


def main():
    # GitHub-hosted runners have a hard six-hour job execution ceiling.
    # Stop before that ceiling so setup and cleanup have room to finish.
    run_minutes = int(os.getenv("RUN_MINUTES", "345"))
    pause_seconds = float(os.getenv("CYCLE_PAUSE_SECONDS", "1"))
    run_seconds = max(60, run_minutes * 60)
    stop_at = time.monotonic() + run_seconds

    state = load_state()
    logging.info(
        "Starting continuous REST polling for up to %s minutes. "
        "Pause between full scans: %s second(s).",
        run_minutes,
        pause_seconds,
    )

    cycle_number = 0
    while time.monotonic() < stop_at:
        cycle_number += 1
        cycle_started = time.monotonic()
        logging.info("========== SCAN CYCLE %s ==========", cycle_number)

        try:
            scan_cycle(state)
        except Exception:
            logging.exception("Scan cycle %s failed; scanner will retry.", cycle_number)

        elapsed = time.monotonic() - cycle_started
        remaining = stop_at - time.monotonic()
        if remaining <= 0:
            break

        # This pause is between complete market-wide passes, not between
        # individual coins. A full pass itself may take much longer than 1 sec.
        sleep_for = min(max(0.0, pause_seconds), remaining)
        logging.info(
            "Cycle %s took %.1f seconds. Next full pass starts after %.1f second(s).",
            cycle_number,
            elapsed,
            sleep_for,
        )
        if sleep_for:
            time.sleep(sleep_for)

    save_state(state)
    logging.info(
        "Session finished after the configured run window. "
        "GitHub Actions will stop this job; start/scheduled next session is separate."
    )


if __name__ == "__main__":
    main()
