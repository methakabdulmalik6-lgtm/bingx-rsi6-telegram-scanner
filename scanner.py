
import html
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
# BingX RSI 6 Telegram Scanner
# REST API + Telegram Private Message Forwarding
# GitHub Actions - Bounded Continuous Session
# ============================================================

BASE_URL = "https://open-api.bingx.com"
TELEGRAM_API = "https://api.telegram.org/bot"

STATE_FILE = Path("alert_state.json")
LOCAL_TZ = ZoneInfo("Asia/Aden")


# ============================================================
# ORIGINAL RSI SETTINGS - PRESERVED
# ============================================================

RSI_LENGTH = 6

TIMEFRAMES = {
    "1h": {
        "interval": "1h",
        "long": 5.0,
        "short": 98.0,
    },
    "1d": {
        "interval": "1d",
        "long": 8.0,
        "short": 96.0,
    },
}

KLINE_LIMIT = 100
MAX_WORKERS = 20

GLOBAL_REQUEST_INTERVAL = 0.025
KLINE_REQUEST_INTERVAL = 1.05


# ============================================================
# TELEGRAM CONFIGURATION
# ============================================================

TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
TELEGRAM_CHANNEL_ID = os.environ["TELEGRAM_CHANNEL_ID"]

TELEGRAM_ALLOWED_USER_ID = int(
    os.environ["TELEGRAM_ALLOWED_USER_ID"]
)


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)


# ============================================================
# THREADING AND RATE LIMITERS
# ============================================================

_thread_local = threading.local()

_global_rate_lock = threading.Lock()
_last_global_request = 0.0

_kline_rate_lock = threading.Lock()
_last_kline_request = 0.0

_price_rate_lock = threading.Lock()
_last_price_request = 0.0

_telegram_stop_event = threading.Event()
_telegram_update_offset = None


# ============================================================
# HTTP SESSION
# ============================================================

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

        adapter = HTTPAdapter(
            max_retries=retry,
            pool_connections=30,
            pool_maxsize=30,
        )

        session.mount("https://", adapter)

        _thread_local.session = session

    return _thread_local.session


# ============================================================
# BINGX REQUEST PACING
# ============================================================

def pace_bingx_requests(path):

    global _last_global_request
    global _last_kline_request

    if path.endswith("/klines"):

        with _kline_rate_lock:

            now = time.monotonic()

            wait = KLINE_REQUEST_INTERVAL - (
                now - _last_kline_request
            )

            if wait > 0:
                time.sleep(wait)

            _last_kline_request = time.monotonic()

        return

    with _global_rate_lock:

        now = time.monotonic()

        wait = GLOBAL_REQUEST_INTERVAL - (
            now - _last_global_request
        )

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
        raise RuntimeError(
            f"Unexpected BingX response for {path}"
        )

    code = payload.get("code", 0)

    if str(code) not in ("0", "None"):

        raise RuntimeError(
            f"BingX error {code}: "
            f"{payload.get('msg', 'Unknown error')}"
        )

    return payload.get("data")


# ============================================================
# STATE MANAGEMENT
# ============================================================

def load_state():

    if not STATE_FILE.exists():
        return {"zones": {}}

    try:

        with STATE_FILE.open("r", encoding="utf-8") as file:
            data = json.load(file)

        if not isinstance(data, dict):
            return {"zones": {}}

        zones = data.get("zones", {})

        return {
            "zones": zones if isinstance(zones, dict) else {}
        }

    except Exception as exc:

        logging.warning(
            "Could not read saved state; starting fresh: %s",
            exc,
        )

        return {"zones": {}}


def save_state(state):

    temporary = STATE_FILE.with_suffix(".tmp")

    with temporary.open("w", encoding="utf-8") as file:

        json.dump(
            state,
            file,
            ensure_ascii=False,
            indent=2,
        )

    temporary.replace(STATE_FILE)


# ============================================================
# BINGX CONTRACTS
# ============================================================

def get_active_usdt_contracts():

    data = bingx_get(
        "/openApi/swap/v2/quote/contracts"
    )

    if not isinstance(data, list):
        raise RuntimeError(
            "BingX contracts response was not a list"
        )

    symbols = []

    for contract in data:

        symbol = str(
            contract.get("symbol", "")
        ).upper()

        status = str(
            contract.get("status", "")
        )

        currency = str(
            contract.get("currency", "")
        ).upper()

        if (
            symbol.endswith("-USDT")
            and currency == "USDT"
            and status == "1"
        ):

            symbols.append(symbol)

    return sorted(set(symbols))


def get_24h_ticker_map():

    data = bingx_get(
        "/openApi/swap/v2/quote/ticker"
    )

    if isinstance(data, dict):
        data = [data]

    if not isinstance(data, list):
        return {}

    result = {}

    for item in data:

        symbol = str(
            item.get("symbol", "")
        ).upper()

        if symbol:
            result[symbol] = item

    return result


# ============================================================
# KLINES
# ============================================================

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

        raise RuntimeError(
            f"No kline list for {symbol} {interval}"
        )

    candles = []

    for candle in data:

        try:

            candles.append({
                "time": int(candle["time"]),
                "close": float(candle["close"]),
            })

        except (KeyError, TypeError, ValueError):

            continue

    candles.sort(
        key=lambda item: item["time"]
    )

    if len(candles) < RSI_LENGTH + 1:

        raise RuntimeError(
            f"Not enough candles for {symbol} {interval}"
        )

    return candles


# ============================================================
# RSI CALCULATION - ORIGINAL WILDER METHOD
# ============================================================

def calculate_rsi(closes, length=RSI_LENGTH):

    if len(closes) < length + 1:
        return None

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    gains = [
        max(change, 0.0)
        for change in changes
    ]

    losses = [
        max(-change, 0.0)
        for change in changes
    ]

    avg_gain = sum(gains[:length]) / length
    avg_loss = sum(losses[:length]) / length

    for index in range(length, len(gains)):

        avg_gain = (
            (avg_gain * (length - 1))
            + gains[index]
        ) / length

        avg_loss = (
            (avg_loss * (length - 1))
            + losses[index]
        ) / length

    if avg_gain == 0 and avg_loss == 0:
        return 50.0

    if avg_loss == 0:
        return 100.0

    if avg_gain == 0:
        return 0.0

    relative_strength = avg_gain / avg_loss

    return 100.0 - (
        100.0 / (1.0 + relative_strength)
    )


# ============================================================
# SCAN ONE SYMBOL
# ============================================================

def scan_one_symbol(symbol):

    output = []

    for timeframe in ("1h", "1d"):

        try:

            candles = get_klines(
                symbol,
                TIMEFRAMES[timeframe]["interval"],
            )

            rsi = calculate_rsi(
                [candle["close"] for candle in candles]
            )

            output.append({

                "symbol": symbol,
                "timeframe": timeframe,
                "rsi": rsi,
                "candle_time": candles[-1]["time"],

            })

        except Exception as exc:

            logging.warning(
                "Skip %s %s: %s",
                symbol,
                timeframe,
                exc,
            )

    return output


# ============================================================
# LATEST PRICE
# ============================================================

def get_latest_price(symbol):

    global _last_price_request

    with _price_rate_lock:

        now = time.monotonic()

        wait = 1.05 - (
            now - _last_price_request
        )

        if wait > 0:
            time.sleep(wait)

        _last_price_request = time.monotonic()

    data = bingx_get(
        "/openApi/swap/v1/ticker/price",
        {"symbol": symbol},
    )

    if isinstance(data, list):

        data = next(
            (
                item for item in data
                if item.get("symbol") == symbol
            ),
            None,
        )

    if (
        not isinstance(data, dict)
        or data.get("price") is None
    ):

        raise RuntimeError(
            f"Could not get latest price for {symbol}"
        )

    return float(data["price"])


# ============================================================
# MESSAGE FORMATTING
# ============================================================

def format_number(value):

    return (
        f"{value:,.10f}"
        .rstrip("0")
        .rstrip(".")
    )


def format_clock(milliseconds):

    dt = datetime.fromtimestamp(
        milliseconds / 1000,
        tz=LOCAL_TZ,
    )

    return dt.strftime("%I:%M %p")


def format_timestamp(dt):

    return dt.astimezone(
        LOCAL_TZ
    ).strftime("%H:%M:%S.%f")[:-3]


# ============================================================
# SIGNAL SETTINGS - ORIGINAL THRESHOLDS PRESERVED
# ============================================================

def get_signal(timeframe, rsi):

    settings = TIMEFRAMES[timeframe]

    if rsi <= settings["long"]:

        return (
            "long",
            "LONG <= 🟢",
        )

    if rsi >= settings["short"]:

        return (
            "short",
            "SHORT >= 🔴",
        )

    return None, None


# ============================================================
# UNIFIED MESSAGE DESIGN - LONG AND SHORT
# BOTH SIGNALS USE THE SAME TEMPLATE
# ============================================================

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

    safe_symbol = html.escape(str(symbol))
    safe_timeframe = html.escape(str(timeframe))
    safe_signal = html.escape(str(signal_label))
    safe_volume = html.escape(str(volume_text))

    direction_upper = str(direction).upper()

    if direction_upper == "LONG":

        signal_display = "LONG <= 🟢"

    elif direction_upper == "SHORT":

        signal_display = "SHORT >= 🔴"

    else:

        signal_display = signal_label

    safe_signal = html.escape(str(signal_display))

    message = (

        "<b>BingX (VIP trading coins)</b>\n\n"

        f"<b>Coin: {safe_symbol}</b>\n"
        f"<b>Timeframe: {safe_timeframe}</b>\n"
        f"<b>Signal: {safe_signal}</b>\n\n"

        f"<b>Price: {format_number(price)} USDT</b>\n"

        f"<b>Signal detected: "
        f"{format_timestamp(detected_at)}</b>\n"

        f"<b>Telegram sent: "
        f"{format_timestamp(sent_at)}</b>\n"

        f"<b>Delay: {delay_minutes:.5f} minutes</b>\n\n"

        f"<b>Volume: 24h Volume {safe_volume}</b>\n"

        f"<b>Alert Delay: "
        f"{alert_delay_minutes:.5f} minutes</b>\n"

        f"<b>Candle time: "
        f"{format_clock(candle_time)}</b>\n\n"

        "<b>Developer: AlHakimi</b>"

    )

    return message


# ============================================================
# TELEGRAM API HELPER
# ============================================================

def telegram_api_request(method, payload=None, timeout=25):

    url = (
        f"{TELEGRAM_API}"
        f"{TELEGRAM_BOT_TOKEN}/{method}"
    )

    response = requests.post(
        url,
        json=payload or {},
        timeout=timeout,
    )

    response.raise_for_status()

    result = response.json()

    if not result.get("ok"):

        error_code = result.get("error_code")

        description = result.get(
            "description",
            "Unknown Telegram error",
        )

        raise RuntimeError(
            f"Telegram API error {error_code}: {description}"
        )

    return result["result"]


# ============================================================
# TELEGRAM RSI ALERTS
# PRIVATE CHAT + VIP CHANNEL
# ============================================================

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

    destinations = list(dict.fromkeys([
        str(TELEGRAM_CHAT_ID),
        str(TELEGRAM_CHANNEL_ID),
    ]))

    request_started = datetime.now(LOCAL_TZ)
    started_monotonic = time.monotonic()

    initial_text = build_message(
        symbol=symbol,
        timeframe=timeframe,
        signal_label=signal_label,
        direction=direction,
        price=price,
        detected_at=detected_at,
        sent_at=request_started,
        delay_minutes=max(
            0.0,
            (
                request_started - detected_at
            ).total_seconds() / 60,
        ),
        volume_text=volume_text,
        alert_delay_minutes=0.0,
        candle_time=candle_time,
    )

    sent_messages = []
    send_errors = []

    # Send the same complete message to both destinations.
    for destination in destinations:

        try:

            result = telegram_api_request(
                "sendMessage",
                {
                    "chat_id": destination,
                    "text": initial_text,
                    "parse_mode": "HTML",
                },
            )

            sent_messages.append({
                "chat_id": destination,
                "message_id": result["message_id"],
            })

            logging.info(
                "Initial RSI alert sent to destination %s. "
                "Message ID: %s",
                destination,
                result["message_id"],
            )

        except Exception as exc:

            send_errors.append(
                f"{destination}: {exc}"
            )

            logging.exception(
                "Initial RSI alert failed for destination %s",
                destination,
            )

    if not sent_messages:

        raise RuntimeError(
            "RSI alert could not be sent to any Telegram destination."
        )

    response_finished = datetime.now(LOCAL_TZ)

    alert_delay_minutes = (
        time.monotonic() - started_monotonic
    ) / 60.0

    total_delay_minutes = (
        response_finished - detected_at
    ).total_seconds() / 60.0

    final_text = build_message(
        symbol=symbol,
        timeframe=timeframe,
        signal_label=signal_label,
        direction=direction,
        price=price,
        detected_at=detected_at,
        sent_at=response_finished,
        delay_minutes=max(
            0.0,
            total_delay_minutes,
        ),
        volume_text=volume_text,
        alert_delay_minutes=max(
            0.0,
            alert_delay_minutes,
        ),
        candle_time=candle_time,
    )

    # Update timing information in every successfully
    # delivered destination.
    for sent_message in sent_messages:

        try:

            telegram_api_request(
                "editMessageText",
                {
                    "chat_id": sent_message["chat_id"],
                    "message_id": sent_message["message_id"],
                    "text": final_text,
                    "parse_mode": "HTML",
                },
            )

            logging.info(
                "Final RSI alert updated successfully. "
                "Destination: %s Message ID: %s",
                sent_message["chat_id"],
                sent_message["message_id"],
            )

        except Exception:

            logging.exception(
                "Message sent, but timing update failed. "
                "Destination: %s Message ID: %s",
                sent_message["chat_id"],
                sent_message["message_id"],
            )

    if send_errors:

        raise RuntimeError(
            "RSI alert was not delivered to every destination. "
            + " | ".join(send_errors)
        )

    logging.info(
        "RSI alert sent successfully to private chat "
        "and VIP channel: %s %s %s",
        symbol,
        timeframe,
        direction,
    )


# ============================================================
# TELEGRAM WEBHOOK CHECK
# ============================================================

def check_telegram_webhook():

    result = telegram_api_request(
        "getWebhookInfo"
    )

    webhook_url = result.get("url", "")

    if webhook_url:

        logging.error(
            "Telegram Webhook is active. "
            "getUpdates cannot run simultaneously. "
            "Webhook was NOT deleted or modified."
        )

        return False

    logging.info(
        "Telegram Webhook check passed. "
        "Long polling can be used."
    )

    return True


# ============================================================
# TELEGRAM PRIVATE MESSAGE FORWARDING
# ============================================================

def copy_private_message(message):

    sender = message.get("from", {})
    sender_id = sender.get("id")

    if sender_id != TELEGRAM_ALLOWED_USER_ID:

        logging.warning(
            "Unauthorized Telegram message ignored. "
            "Sender ID: %s",
            sender_id,
        )

        return True

    chat = message.get("chat", {})

    if chat.get("type") != "private":

        logging.info(
            "Non-private Telegram message ignored."
        )

        return True

    source_chat_id = chat.get("id")
    message_id = message.get("message_id")

    if source_chat_id is None or message_id is None:

        logging.warning(
            "Telegram message has missing identifiers."
        )

        return True

    telegram_api_request(
        "copyMessage",
        {
            "chat_id": TELEGRAM_CHANNEL_ID,
            "from_chat_id": source_chat_id,
            "message_id": message_id,
        },
    )

    logging.info(
        "Private message copied to VIP channel. "
        "Message ID: %s",
        message_id,
    )

    return True


def process_telegram_updates(updates):

    global _telegram_update_offset

    for update in updates:

        if _telegram_stop_event.is_set():
            return

        update_id = update.get("update_id")

        if update_id is None:
            continue

        message = update.get("message")

        try:

            if isinstance(message, dict):

                copy_private_message(message)

            _telegram_update_offset = update_id + 1

        except Exception:

            logging.exception(
                "Telegram update processing failed. "
                "Update ID: %s. It will be retried.",
                update_id,
            )

            return


def telegram_receiver():

    global _telegram_update_offset

    logging.info(
        "Starting Telegram private message receiver."
    )

    try:

        if not check_telegram_webhook():

            logging.error(
                "Telegram message receiver stopped. "
                "BingX scanner will continue normally."
            )

            return

    except Exception:

        logging.exception(
            "Could not verify Telegram Webhook. "
            "Receiver will not start."
        )

        return

    logging.info(
        "Authorized Telegram User ID: %s",
        TELEGRAM_ALLOWED_USER_ID,
    )

    logging.info(
        "Manual message destination: %s",
        TELEGRAM_CHANNEL_ID,
    )

    while not _telegram_stop_event.is_set():

        try:

            payload = {
                "timeout": 20,
                "allowed_updates": ["message"],
            }

            if _telegram_update_offset is not None:

                payload["offset"] = (
                    _telegram_update_offset
                )

            updates = telegram_api_request(
                "getUpdates",
                payload,
                timeout=35,
            )

            if updates:

                process_telegram_updates(updates)

        except requests.exceptions.HTTPError as exc:

            logging.error(
                "Telegram polling HTTP error: %s",
                exc,
            )

            time.sleep(5)

        except requests.exceptions.RequestException as exc:

            logging.warning(
                "Telegram polling connection error: %s",
                exc,
            )

            time.sleep(5)

        except Exception:

            logging.exception(
                "Unexpected Telegram receiver error."
            )

            time.sleep(5)

    logging.info(
        "Telegram private message receiver stopped."
    )


def start_telegram_receiver():

    receiver_thread = threading.Thread(
        target=telegram_receiver,
        name="TelegramPrivateReceiver",
        daemon=True,
    )

    receiver_thread.start()

    logging.info(
        "Telegram receiver thread started."
    )

    return receiver_thread


# ============================================================
# BINGX SCAN CYCLE
# ============================================================

def scan_cycle(state):

    zones = state["zones"]

    logging.info(
        "Loading active BingX USDT perpetual contracts..."
    )

    symbols = get_active_usdt_contracts()

    logging.info(
        "Found %s active USDT contracts",
        len(symbols),
    )

    logging.info(
        "Loading 24h ticker information..."
    )

    ticker_map = get_24h_ticker_map()

    scan_results = []

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                scan_one_symbol,
                symbol,
            ): symbol
            for symbol in symbols
        }

        for future in as_completed(futures):

            symbol = futures[future]

            try:

                scan_results.extend(
                    future.result()
                )

            except Exception as exc:

                logging.warning(
                    "Worker failed for %s: %s",
                    symbol,
                    exc,
                )

    scan_results.sort(
        key=lambda item: (
            item["symbol"],
            item["timeframe"],
        )
    )

    for item in scan_results:

        symbol = item["symbol"]
        timeframe = item["timeframe"]
        rsi = item["rsi"]

        if rsi is None:
            continue

        state_key = f"{symbol}|{timeframe}"

        direction, signal_label = get_signal(
            timeframe,
            rsi,
        )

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

                volume_text = (
                    f"{format_number(float(quote_volume))} USDT"
                )

            send_telegram_alert(
                symbol=symbol,
                timeframe=timeframe,
                signal_label=signal_label,
                direction=direction.upper(),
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

    logging.info(
        "One full scan cycle completed. State saved."
    )


# ============================================================
# MAIN
# ============================================================

def main():

    run_minutes = int(
        os.getenv("RUN_MINUTES", "345")
    )

    pause_seconds = float(
        os.getenv("CYCLE_PAUSE_SECONDS", "1")
    )

    run_seconds = max(
        60,
        run_minutes * 60,
    )

    stop_at = (
        time.monotonic() + run_seconds
    )

    state = load_state()

    logging.info(
        "Starting BingX scanner and Telegram receiver. "
        "Run duration: %s minutes. "
        "Pause between scans: %s seconds.",
        run_minutes,
        pause_seconds,
    )

    start_telegram_receiver()

    cycle_number = 0

    while time.monotonic() < stop_at:

        cycle_number += 1
        cycle_started = time.monotonic()

        logging.info(
            "========== SCAN CYCLE %s ==========",
            cycle_number,
        )

        try:

            scan_cycle(state)

        except Exception:

            logging.exception(
                "Scan cycle %s failed; scanner will retry.",
                cycle_number,
            )

        elapsed = (
            time.monotonic() - cycle_started
        )

        remaining = (
            stop_at - time.monotonic()
        )

        if remaining <= 0:
            break

        sleep_for = min(
            max(0.0, pause_seconds),
            remaining,
        )

        logging.info(
            "Cycle %s took %.1f seconds. "
            "Next full pass starts after %.1f second(s).",
            cycle_number,
            elapsed,
            sleep_for,
        )

        if sleep_for:
            time.sleep(sleep_for)

    _telegram_stop_event.set()

    save_state(state)

    logging.info(
        "Scanner session finished. "
        "Telegram receiver stop requested. "
        "GitHub Actions will stop this job."
    )


if __name__ == "__main__":

    main()
