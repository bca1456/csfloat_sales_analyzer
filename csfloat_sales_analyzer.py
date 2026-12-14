from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import aiohttp
from aiosteampy import SteamClient
from aiosteampy.constants import (
    Currency,
    MarketHistoryEventType,
    STEAM_URL,
    TRADABLE_AFTER_DATE_FORMAT,
)
from aiosteampy.exceptions import SessionExpired, SteamError
from aiosteampy.helpers import restore_from_cookies
from aiosteampy.models import EconItem, ItemDescription
from aiosteampy.utils import get_jsonable_cookies


BASE_DIR = Path(__file__).resolve().parent
CSFLOAT_API_URL = "https://csfloat.com/api/v1"
CS2_APP_ID = 730
DEFAULT_LOOKBACK_DAYS = 365
STEAM_PAGE_SIZE = 50
STEAM_FOLLOWUP_PAGE_SIZE = 50
STEAM_HISTORY_INITIAL_MAX_PAGES = 30
STEAM_HISTORY_INCREMENTAL_MAX_PAGES = 5
STEAM_HISTORY_OVERLAP_DAYS = 1
STEAM_SYNC_STATE_VERSION = 2
STEAM_MIN_REQUEST_INTERVAL_SEC = 3.0
STEAM_REQUEST_JITTER_SEC = 1.5
STEAM_RATE_LIMIT_BACKOFF_SEC = 15 * 60
MAX_STEAM_PROXY_ATTEMPTS = 5
CSFLOAT_PAGE_SIZE = 500
MAX_CSFLOAT_PAGES = 1_000
TELEGRAM_MAX_MESSAGE_LENGTH = 4096
ZERO = Decimal("0")
HUNDRED = Decimal("100")
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/126.0.0.0 Safari/537.36 Edg/126.0.0.0"
)

FLOW_CSFLOAT_STEAM = "CSFloat -> Steam"
FLOW_STEAM_CSFLOAT = "Steam -> CSFloat"
FLOW_CSFLOAT_CSFLOAT = "CSFloat -> CSFloat"
FLOW_UNKNOWN_CSFLOAT = "Unknown -> CSFloat"
FLOW_ORDER = (
    FLOW_CSFLOAT_STEAM,
    FLOW_STEAM_CSFLOAT,
    FLOW_CSFLOAT_CSFLOAT,
    FLOW_UNKNOWN_CSFLOAT,
)
FLOW_EMOJI = {
    FLOW_CSFLOAT_STEAM: "💰",
    FLOW_STEAM_CSFLOAT: "💸",
    FLOW_CSFLOAT_CSFLOAT: "💰",
    FLOW_UNKNOWN_CSFLOAT: "❔",
}

logger = logging.getLogger("csfloat_sales_analyzer")


# Патчи соответствуют уже используемым в CSFloat-Auto-Trade и нужны для
# устойчивого разбора некоторых описаний предметов aiosteampy.
def _patched_set_d_id(self):
    try:
        action = next(
            filter(lambda item: "Inspect" in item.name, self.actions or ()), None
        )
        if action is not None:
            link = action.link
            if "%D" in link:
                object.__setattr__(self, "d_id", int(link.split("%D")[1]))
            else:
                object.__setattr__(self, "d_id", 0)
    except (IndexError, ValueError):
        object.__setattr__(self, "d_id", 0)


def _parse_tradable_after_date(value: str) -> datetime:
    value = value.strip().rstrip(".")
    try:
        return datetime.strptime(value, TRADABLE_AFTER_DATE_FORMAT)
    except ValueError:
        pass
    now = datetime.now()
    parsed = datetime.strptime(f"{value} {now.year}", "%d %b @ %I:%M%p %Y")
    if parsed < now:
        parsed = parsed.replace(year=now.year + 1)
    return parsed


def _patched_set_tradable_after(self):
    description = self.description
    if description is None or not description.market_tradable_restriction:
        return
    for separator in (
        "Tradable/Marketable After ",
        "This item is trade-protected and cannot be consumed, modified, or transferred until ",
    ):
        entry = next(
            filter(
                lambda item: separator in item.value,
                description.owner_descriptions or (),
            ),
            None,
        )
        if entry is not None:
            value = entry.value.split(separator, 1)[1]
            try:
                self.tradable_after = _parse_tradable_after_date(value)
            except ValueError:
                pass
            return


def apply_aiosteampy_patches() -> None:
    if hasattr(ItemDescription, "_set_d_id"):
        ItemDescription._set_d_id = _patched_set_d_id
    if hasattr(EconItem, "_set_tradable_after"):
        EconItem._set_tradable_after = _patched_set_tradable_after


@dataclass(frozen=True)
class Config:
    months: int
    steam_id: int
    steam_login: str
    steam_password: str
    shared_secret: str
    csfloat_api_key: str
    output_dir: Path
    cookie_file: Path
    cache_dir: Path
    proxy_file: Path
    purchase_lookback_days: int
    cache_overlap_days: int
    csfloat_seller_fee_percent: Decimal
    request_delay_seconds: float
    telegram_bot_token: str
    telegram_chat_id: str
    send_telegram: bool


@dataclass
class Operation:
    operation_id: str
    source: str
    kind: str
    timestamp: datetime
    item_name: str
    asset_id: str | None
    amount: Decimal
    currency: str
    gross_amount: Decimal | None = None
    gross_currency: str | None = None


@dataclass
class SaleMatch:
    sale: Operation
    purchase: Operation | None
    flow: str
    status: str
    match_method: str | None = None


class SteamRateLimited(RuntimeError):
    pass


class ProxyRotator:
    def __init__(self, proxies: list[str]):
        self.proxies = proxies
        self.position = -1

    @property
    def current(self) -> str | None:
        if self.position < 0:
            return None
        return self.proxies[self.position]

    @property
    def current_label(self) -> str:
        if self.current is None:
            return "direct"
        return proxy_label(self.current)

    def rotate(self, max_attempts: int | None = None) -> str | None:
        next_position = self.position + 1
        if next_position >= len(self.proxies):
            return None
        if max_attempts is not None and next_position >= max_attempts:
            return None
        self.position = next_position
        return self.current


class AnalyzerSteamClient(SteamClient):
    @property
    def two_factor_code(self) -> str:
        if self._shared_secret:
            return super().two_factor_code
        code = input("Введите текущий код Steam Guard: ").strip()
        if not code:
            raise RuntimeError("Код Steam Guard не может быть пустым.")
        return code


def _resolve_path(config_path: Path, value: str) -> Path:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = config_path.parent / path
    return path.resolve()


def _required_string(data: dict, key: str) -> str:
    value = str(data.get(key) or "").strip()
    if not value or value.startswith(("ВАШ_", "YOUR_")):
        raise ValueError(f"Заполните параметр '{key}' в конфигурации.")
    return value


def normalize_proxy(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("Пустая строка прокси.")
    if "://" not in value:
        parts = value.split(":")
        if len(parts) == 4:
            host, port, username, password = parts
            value = (
                f"http://{quote(username, safe='')}:{quote(password, safe='')}"
                f"@{host}:{port}"
            )
        elif "@" in value:
            value = f"http://{value}"
        else:
            value = f"http://{value}"
    parsed = urlsplit(value)
    if parsed.scheme.lower() not in ("http", "https"):
        raise ValueError("Поддерживаются только HTTP/HTTPS прокси.")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError("Некорректный порт прокси.") from exc
    if not parsed.hostname or port is None:
        raise ValueError("Прокси должен содержать host и port.")
    return urlunsplit(parsed)


def proxy_label(proxy: str) -> str:
    parsed = urlsplit(proxy)
    host = parsed.hostname or "unknown"
    if ":" in host:
        host = f"[{host}]"
    return f"{parsed.scheme}://{host}:{parsed.port}"


def load_proxies(path: Path) -> list[str]:
    if not path.is_file():
        return []
    proxies = []
    with path.open("r", encoding="utf-8") as file:
        for line_number, raw_line in enumerate(file, start=1):
            value = raw_line.strip()
            if not value or value.startswith("#"):
                continue
            try:
                proxy = normalize_proxy(value)
            except ValueError as exc:
                raise ValueError(
                    f"Ошибка в {path.name}, строка {line_number}: {exc}"
                ) from exc
            if proxy not in proxies:
                proxies.append(proxy)
    return proxies


def load_config(path: Path) -> Config:
    try:
        with path.open("r", encoding="utf-8") as file:
            data = json.load(file)
    except FileNotFoundError as exc:
        raise ValueError(
            f"Файл конфигурации не найден: {path}. "
            "Скопируйте config.example.json в config.json и заполните его."
        ) from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"Некорректный JSON в {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("Корень конфигурации должен быть JSON-объектом.")

    try:
        months = int(data.get("months", 3))
        steam_id = int(_required_string(data, "steam_id64"))
        lookback = int(data.get("purchase_lookback_days", DEFAULT_LOOKBACK_DAYS))
        cache_overlap = int(data.get("cache_overlap_days", 30))
        fee = Decimal(str(data.get("csfloat_seller_fee_percent", "2.0")))
        delay = float(data.get("request_delay_seconds", 2.0))
    except (TypeError, ValueError, InvalidOperation) as exc:
        raise ValueError(f"Некорректное числовое значение в конфигурации: {exc}") from exc

    if isinstance(data.get("months"), bool) or not 1 <= months <= 120:
        raise ValueError("Параметр 'months' должен быть целым числом от 1 до 120.")
    if steam_id <= 0:
        raise ValueError("Параметр 'steam_id64' должен быть положительным числом.")
    if not 0 <= lookback <= 3650:
        raise ValueError("'purchase_lookback_days' должен быть от 0 до 3650.")
    if not 0 <= cache_overlap <= 365:
        raise ValueError("'cache_overlap_days' должен быть от 0 до 365.")
    if not ZERO <= fee < HUNDRED:
        raise ValueError("'csfloat_seller_fee_percent' должен быть от 0 до 100.")
    if not 0 <= delay <= 60:
        raise ValueError("'request_delay_seconds' должен быть от 0 до 60.")

    send_telegram = data.get("send_telegram", True)
    if not isinstance(send_telegram, bool):
        raise ValueError("'send_telegram' должен быть true или false.")
    telegram_bot_token = str(data.get("telegram_bot_token") or "").strip()
    telegram_chat_id = str(data.get("telegram_chat_id") or "").strip()
    if send_telegram and bool(telegram_bot_token) != bool(telegram_chat_id):
        raise ValueError(
            "Для Telegram нужно заполнить оба параметра: "
            "'telegram_bot_token' и 'telegram_chat_id'."
        )

    return Config(
        months=months,
        steam_id=steam_id,
        steam_login=_required_string(data, "steam_login"),
        steam_password=_required_string(data, "steam_password"),
        shared_secret=str(data.get("shared_secret") or "").strip(),
        csfloat_api_key=_required_string(data, "csfloat_api_key"),
        output_dir=_resolve_path(path, str(data.get("output_dir") or "reports")),
        cookie_file=_resolve_path(path, str(data.get("cookie_file") or "cookies.json")),
        cache_dir=_resolve_path(path, str(data.get("cache_dir") or "cache")),
        proxy_file=_resolve_path(path, str(data.get("proxy_file") or "proxies.txt")),
        purchase_lookback_days=lookback,
        cache_overlap_days=cache_overlap,
        csfloat_seller_fee_percent=fee,
        request_delay_seconds=delay,
        telegram_bot_token=telegram_bot_token,
        telegram_chat_id=telegram_chat_id,
        send_telegram=send_telegram,
    )


def local_timezone():
    return datetime.now().astimezone().tzinfo or timezone.utc


def as_local_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=local_timezone())
    return value.astimezone(local_timezone())


def parse_iso_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return as_local_datetime(parsed)


def month_start(value: datetime) -> datetime:
    return value.replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def add_months(value: datetime, count: int) -> datetime:
    index = value.year * 12 + value.month - 1 + count
    year, month_index = divmod(index, 12)
    return value.replace(year=year, month=month_index + 1, day=1)


def build_periods(months: int, now: datetime | None = None) -> list[tuple[datetime, datetime, bool]]:
    now = as_local_datetime(now or datetime.now().astimezone())
    current_start = month_start(now)
    first_start = add_months(current_start, 1 - months)
    periods = []
    for index in range(months):
        start = add_months(first_start, index)
        next_start = add_months(start, 1)
        complete = next_start <= now
        end = next_start if complete else now
        periods.append((start, end, complete))
    return periods


def money_from_cents(value: Any) -> Decimal:
    try:
        return Decimal(str(value or 0)) / HUNDRED
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"Некорректная денежная сумма: {value!r}") from exc


def currency_name(value: Any, fallback: str = "USD") -> str:
    if value is None:
        return fallback.upper()
    name = getattr(value, "name", None)
    if name:
        return str(name).upper()
    text = str(value).strip()
    return (text or fallback).upper()


def operation_from_steam_event(
    event: Any,
    fallback_currency: str,
) -> Operation | None:
    if event.type not in (
        MarketHistoryEventType.LISTING_PURCHASED,
        MarketHistoryEventType.LISTING_SOLD,
    ):
        return None

    listing = event.listing
    item = listing.item
    description = getattr(item, "description", None)
    app = getattr(description, "app", None)
    if app is not None and int(app) != CS2_APP_ID:
        return None

    timestamp = as_local_datetime(event.time_event)
    item_name = (
        getattr(description, "market_hash_name", None)
        or getattr(description, "name", None)
        or "unknown item"
    )
    paid = int(listing.paid_amount or 0) + int(listing.paid_fee or 0)
    buyer_currency = currency_name(listing.currency, fallback_currency)

    if event.type == MarketHistoryEventType.LISTING_PURCHASED:
        asset_id = getattr(item, "new_asset_id", None) or getattr(item, "asset_id", None)
        if paid <= 0:
            paid = int(listing.original_price or listing.price or 0)
        amount = money_from_cents(paid)
        timestamp_seconds = int(timestamp.timestamp())
        operation_id = f"steam:purchase:{asset_id}:{timestamp_seconds}"
        return Operation(
            operation_id=operation_id,
            source="steam",
            kind="purchase",
            timestamp=timestamp,
            item_name=item_name,
            asset_id=str(asset_id) if asset_id is not None else None,
            amount=amount,
            currency=buyer_currency,
            gross_amount=amount,
            gross_currency=buyer_currency,
        )

    asset_id = getattr(item, "asset_id", None)
    if listing.received_amount is not None:
        net_cents = int(listing.received_amount)
        net_currency = currency_name(listing.received_currency, buyer_currency)
    else:
        net_cents = int(listing.original_price or 0)
        net_currency = buyer_currency
    if paid <= 0:
        paid = net_cents
    listing_id = getattr(listing, "id", None) or getattr(listing, "purchase_id", None)
    timestamp_seconds = int(timestamp.timestamp())
    return Operation(
        operation_id=f"steam:sale:{listing_id}:{timestamp_seconds}",
        source="steam",
        kind="sale",
        timestamp=timestamp,
        item_name=item_name,
        asset_id=str(asset_id) if asset_id is not None else None,
        amount=money_from_cents(net_cents),
        currency=net_currency,
        gross_amount=money_from_cents(paid),
        gross_currency=buyer_currency,
    )


def csfloat_trade_timestamp(trade: dict) -> datetime | None:
    contract = trade.get("contract") or {}
    return parse_iso_datetime(
        contract.get("sold_at")
        or trade.get("created_at")
        or trade.get("accepted_at")
        or trade.get("verified_at")
    )


def operations_from_csfloat_trade(
    trade: dict,
    steam_id: int,
    seller_fee_percent: Decimal,
) -> list[Operation]:
    if not isinstance(trade, dict) or trade.get("state") != "verified":
        return []
    trade_id = str(trade.get("id") or "")
    if not trade_id:
        return []
    try:
        buyer_id = int(trade.get("buyer_id"))
        seller_id = int(trade.get("seller_id"))
    except (TypeError, ValueError):
        return []
    is_purchase = buyer_id == steam_id and seller_id != steam_id
    is_sale = seller_id == steam_id and buyer_id != steam_id
    if not is_purchase and not is_sale:
        return []

    timestamp = csfloat_trade_timestamp(trade)
    contract = trade.get("contract") or {}
    item = contract.get("item") or {}
    raw_price = contract.get("price")
    if raw_price is None:
        raw_price = trade.get("price")
    if timestamp is None or raw_price is None:
        return []
    gross = money_from_cents(raw_price)
    currency = str(
        trade.get("currency") or contract.get("currency") or "USD"
    ).upper()
    asset_id = item.get("asset_id")
    item_name = (
        item.get("market_hash_name")
        or item.get("item_name")
        or item.get("name")
        or "unknown item"
    )
    common = {
        "timestamp": timestamp,
        "item_name": item_name,
        "asset_id": str(asset_id) if asset_id is not None else None,
        "currency": currency,
        "gross_amount": gross,
        "gross_currency": currency,
    }
    if is_purchase:
        return [
            Operation(
                operation_id=f"csfloat:purchase:{trade_id}",
                source="csfloat",
                kind="purchase",
                amount=gross,
                **common,
            )
        ]
    net = gross * (HUNDRED - seller_fee_percent) / HUNDRED
    return [
        Operation(
            operation_id=f"csfloat:sale:{trade_id}",
            source="csfloat",
            kind="sale",
            amount=net,
            **common,
        )
    ]


def match_operations(operations: list[Operation]) -> list[SaleMatch]:
    purchases = [operation for operation in operations if operation.kind == "purchase"]
    sales = sorted(
        (operation for operation in operations if operation.kind == "sale"),
        key=lambda operation: (operation.timestamp, operation.operation_id),
    )
    used_purchases: set[str] = set()
    matches = []

    def available(operation: Operation, sale: Operation) -> bool:
        return (
            operation.operation_id not in used_purchases
            and operation.timestamp <= sale.timestamp
        )

    def oldest(candidates: list[Operation]) -> Operation | None:
        return min(candidates, key=lambda item: (item.timestamp, item.operation_id)) if candidates else None

    for sale in sales:
        purchase = None
        flow = FLOW_UNKNOWN_CSFLOAT
        method = None
        if sale.source == "steam":
            flow = FLOW_CSFLOAT_STEAM
            purchase = oldest([
                candidate
                for candidate in purchases
                if candidate.source == "csfloat"
                and candidate.item_name == sale.item_name
                and available(candidate, sale)
            ])
            method = "item_name_fifo" if purchase else None
        else:
            if sale.asset_id is not None:
                purchase = oldest([
                    candidate
                    for candidate in purchases
                    if candidate.source == "steam"
                    and candidate.asset_id == sale.asset_id
                    and available(candidate, sale)
                ])
                if purchase:
                    flow = FLOW_STEAM_CSFLOAT
                    method = "asset_id"
                else:
                    purchase = oldest([
                        candidate
                        for candidate in purchases
                        if candidate.source == "csfloat"
                        and candidate.asset_id == sale.asset_id
                        and available(candidate, sale)
                    ])
                    if purchase:
                        flow = FLOW_CSFLOAT_CSFLOAT
                        method = "asset_id"
            if not purchase:
                purchase = oldest([
                    candidate
                    for candidate in purchases
                    if candidate.source == "csfloat"
                    and candidate.item_name == sale.item_name
                    and available(candidate, sale)
                ])
                if purchase:
                    flow = FLOW_CSFLOAT_CSFLOAT
                    method = "item_name_fifo"
            if not purchase:
                purchase = oldest([
                    candidate
                    for candidate in purchases
                    if candidate.source == "steam"
                    and candidate.item_name == sale.item_name
                    and available(candidate, sale)
                ])
                if purchase:
                    flow = FLOW_STEAM_CSFLOAT
                    method = "item_name_fifo"

        if purchase:
            used_purchases.add(purchase.operation_id)
            status = (
                "matched"
                if purchase.currency == sale.currency
                else "currency_mismatch"
            )
        else:
            status = "unmatched"
        matches.append(SaleMatch(sale, purchase, flow, status, method))
    return matches


def _new_amount_bucket() -> dict:
    return {"count": 0, "amount": ZERO}


def _new_flow_bucket() -> dict:
    return {
        "sales_count": 0,
        "matched_count": 0,
        "unmatched_count": 0,
        "currency_mismatch_count": 0,
        "sales_net": ZERO,
        "matched_sales_net": ZERO,
        "cost": ZERO,
        "profit": None,
        "roi_percent": None,
    }


def _finalize_flow_bucket(bucket: dict) -> None:
    if bucket["matched_count"]:
        bucket["profit"] = bucket["matched_sales_net"] - bucket["cost"]
    if bucket["cost"] > 0:
        bucket["roi_percent"] = (
            bucket["matched_sales_net"] / bucket["cost"] - 1
        ) * HUNDRED


def _sale_json(match: SaleMatch) -> dict:
    sale = match.sale
    purchase = match.purchase
    profit = None
    roi = None
    if purchase and match.status == "matched":
        profit = sale.amount - purchase.amount
        if purchase.amount > 0:
            roi = (sale.amount / purchase.amount - 1) * HUNDRED
    return {
        "id": sale.operation_id,
        "time": sale.timestamp.isoformat(),
        "source": sale.source,
        "item_name": sale.item_name,
        "asset_id": sale.asset_id,
        "gross_amount": sale.gross_amount,
        "gross_currency": sale.gross_currency,
        "net_amount": sale.amount,
        "currency": sale.currency,
        "flow": match.flow,
        "status": match.status,
        "match_method": match.match_method,
        "purchase": (
            {
                "id": purchase.operation_id,
                "time": purchase.timestamp.isoformat(),
                "source": purchase.source,
                "amount": purchase.amount,
                "currency": purchase.currency,
            }
            if purchase else None
        ),
        "profit": profit,
        "roi_percent": roi,
    }


def build_month_report(
    start: datetime,
    end: datetime,
    complete: bool,
    operations: list[Operation],
    matches: list[SaleMatch],
    warnings: list[str] | None = None,
) -> dict:
    period_matches = [
        match for match in matches if start <= match.sale.timestamp < end
    ]
    period_purchases = [
        operation
        for operation in operations
        if operation.kind == "purchase" and start <= operation.timestamp < end
    ]
    currencies = sorted(
        {match.sale.currency for match in period_matches}
        | {operation.currency for operation in period_purchases}
    )
    currency_reports = {}

    for currency in currencies:
        purchases = {"steam": _new_amount_bucket(), "csfloat": _new_amount_bucket()}
        sales = {"steam": _new_amount_bucket(), "csfloat": _new_amount_bucket()}
        flows = {flow: _new_flow_bucket() for flow in FLOW_ORDER}

        for operation in period_purchases:
            if operation.currency == currency:
                bucket = purchases[operation.source]
                bucket["count"] += 1
                bucket["amount"] += operation.amount

        relevant = [match for match in period_matches if match.sale.currency == currency]
        for match in relevant:
            sale = match.sale
            sale_bucket = sales[sale.source]
            sale_bucket["count"] += 1
            sale_bucket["amount"] += sale.amount
            bucket = flows[match.flow]
            bucket["sales_count"] += 1
            bucket["sales_net"] += sale.amount
            if match.status == "matched":
                bucket["matched_count"] += 1
                bucket["matched_sales_net"] += sale.amount
                bucket["cost"] += match.purchase.amount
            elif match.status == "currency_mismatch":
                bucket["currency_mismatch_count"] += 1
            else:
                bucket["unmatched_count"] += 1

        overall = _new_flow_bucket()
        for bucket in flows.values():
            _finalize_flow_bucket(bucket)
            for key in (
                "sales_count",
                "matched_count",
                "unmatched_count",
                "currency_mismatch_count",
                "sales_net",
                "matched_sales_net",
                "cost",
            ):
                overall[key] += bucket[key]
        _finalize_flow_bucket(overall)
        currency_reports[currency] = {
            "purchases": purchases,
            "sales": sales,
            "flows": flows,
            "overall": overall,
        }

    return {
        "period": {
            "start": start.isoformat(),
            "end": end.isoformat(),
            "complete": complete,
        },
        "currencies": currency_reports,
        "sales": [_sale_json(match) for match in period_matches],
        "warnings": list(warnings or []),
    }


def format_decimal(value: Decimal | None, signed: bool = False) -> str:
    if value is None:
        return "n/a"
    quantized = value.quantize(Decimal("0.01"))
    return f"{quantized:+.2f}" if signed else f"{quantized:.2f}"


def _format_flow(lines: list[str], title: str, bucket: dict, currency: str) -> None:
    if not bucket["sales_count"]:
        return
    lines.extend([
        f"  {title}:",
        f"    Продаж: {bucket['sales_count']}; сопоставлено: {bucket['matched_count']}; "
        f"без расчёта прибыли: {bucket['sales_count'] - bucket['matched_count']}",
        f"    Все продажи (net): {format_decimal(bucket['sales_net'])} {currency}",
    ])
    if bucket["matched_count"]:
        lines.extend([
            f"    Сопоставленные продажи (net): {format_decimal(bucket['matched_sales_net'])} {currency}",
            f"    Себестоимость: {format_decimal(bucket['cost'])} {currency}",
            f"    Прибыль: {format_decimal(bucket['profit'], signed=True)} {currency}",
            f"    ROI: {format_decimal(bucket['roi_percent'], signed=True)}%",
        ])
    if bucket["unmatched_count"]:
        lines.append(f"    Закупка не найдена: {bucket['unmatched_count']}")
    if bucket["currency_mismatch_count"]:
        lines.append(f"    Валюта закупки не совпадает: {bucket['currency_mismatch_count']}")


def format_text_report(report: dict, include_unmatched_details: bool = False) -> str:
    start = datetime.fromisoformat(report["period"]["start"])
    end = datetime.fromisoformat(report["period"]["end"])
    completeness = "полный" if report["period"]["complete"] else "неполный, до момента запуска"
    lines = [
        "=" * 78,
        f"Отчёт за {start:%Y-%m} ({completeness})",
        f"Период: {start:%d.%m.%Y %H:%M} - {end:%d.%m.%Y %H:%M}",
    ]
    if not report["currencies"]:
        lines.append("Операции за период не найдены.")
    for currency, data in report["currencies"].items():
        lines.extend(["", f"Валюта: {currency}"])
        for source in ("csfloat", "steam"):
            purchase = data["purchases"][source]
            sale = data["sales"][source]
            label = "CSFloat" if source == "csfloat" else "Steam"
            lines.append(
                f"  {label}: покупок {purchase['count']} на "
                f"{format_decimal(purchase['amount'])} {currency}; "
                f"продаж {sale['count']} на {format_decimal(sale['amount'])} {currency} net"
            )
        for flow in FLOW_ORDER:
            _format_flow(lines, flow, data["flows"][flow], currency)
        overall = data["overall"]
        lines.extend([
            "  ИТОГО:",
            f"    Продаж: {overall['sales_count']}; сопоставлено: {overall['matched_count']}",
            f"    Все продажи (net): {format_decimal(overall['sales_net'])} {currency}",
        ])
        if overall["matched_count"]:
            lines.extend([
                f"    Сопоставленные продажи (net): {format_decimal(overall['matched_sales_net'])} {currency}",
                f"    Себестоимость: {format_decimal(overall['cost'])} {currency}",
                f"    Прибыль: {format_decimal(overall['profit'], signed=True)} {currency}",
                f"    ROI: {format_decimal(overall['roi_percent'], signed=True)}%",
            ])

    unmatched = [sale for sale in report["sales"] if sale["status"] != "matched"]
    if include_unmatched_details and unmatched:
        lines.extend(["", "Продажи без рассчитанной прибыли:"])
        for sale in unmatched:
            reason = (
                "разные валюты"
                if sale["status"] == "currency_mismatch"
                else "закупка не найдена"
            )
            lines.append(
                f"  - {sale['time']} | {sale['item_name']} | "
                f"{format_decimal(sale['net_amount'])} {sale['currency']} | {reason}"
            )
    if report["warnings"]:
        lines.extend(["", "Предупреждения:"])
        lines.extend(f"  - {warning}" for warning in report["warnings"])
    return "\n".join(lines) + "\n"


def _tg_escape(value: Any) -> str:
    return (
        str(value)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def _format_flow_section(emoji: str, label: str, bucket: dict, currency: str) -> str:
    lines = [f"{emoji} <b>{_tg_escape(label)}</b>"]
    cost = bucket["cost"]
    if cost > 0:
        lines.append(f"Bought: {format_decimal(cost)} {currency}")
    else:
        lines.append("Bought: n/a")
    lines.append(f"Sold: {format_decimal(bucket['sales_net'])} {currency}")
    if cost > 0:
        if bucket["matched_count"] < bucket["sales_count"]:
            lines.append(
                f"Matched sold: {format_decimal(bucket['matched_sales_net'])} {currency}"
            )
        lines.append(
            f"Profit: {format_decimal(bucket['matched_sales_net'] - cost, signed=True)} "
            f"{currency}"
        )
    if bucket["roi_percent"] is not None:
        lines.append(f"Percent: {bucket['roi_percent']:+.1f}%")
    else:
        lines.append("Percent: n/a")
    lines.append(f"Transactions : {bucket['sales_count']}")
    if bucket["sales_count"] > bucket["matched_count"]:
        lines.append(f"Unmatched : {bucket['sales_count'] - bucket['matched_count']}")
    return "\n".join(lines)


def _format_overall_section(overall: dict, currency: str) -> str:
    lines = ["📈 <b>Overall ROI</b>"]
    if overall["cost"] > 0:
        lines.extend([
            f"Bought: {format_decimal(overall['cost'])} {currency}",
            f"Matched sold: {format_decimal(overall['matched_sales_net'])} {currency}",
            f"Profit: {format_decimal(overall['profit'], signed=True)} {currency}",
            f"ROI: {overall['roi_percent']:+.1f}%",
            f"Matched transactions : {overall['matched_count']}",
        ])
    else:
        lines.append("ROI: n/a")
    return "\n".join(lines)


def format_telegram_report(report: dict) -> str:
    start = datetime.fromisoformat(report["period"]["start"])
    end = datetime.fromisoformat(report["period"]["end"])
    header = (
        "📊 <b>Monthly report</b>\n"
        f"📅 {start:%d.%m.%Y %H:%M} — {end:%d.%m.%Y %H:%M}"
    )
    currencies = report["currencies"]
    multiple = len(currencies) > 1
    blocks = [header]
    for currency, data in currencies.items():
        section_blocks = []
        if multiple:
            section_blocks.append(f"💱 <b>{_tg_escape(currency)}</b>")
        for flow in FLOW_ORDER:
            bucket = data["flows"].get(flow)
            if bucket is None:
                continue
            if flow == FLOW_UNKNOWN_CSFLOAT and not bucket["sales_count"]:
                continue
            section_blocks.append(
                _format_flow_section(FLOW_EMOJI[flow], flow, bucket, currency)
            )
        section_blocks.append(_format_overall_section(data["overall"], currency))
        blocks.append("\n\n\n".join(section_blocks))

    text = "\n\n\n".join(blocks)
    if len(text) <= TELEGRAM_MAX_MESSAGE_LENGTH:
        return text

    footer = "...\n📄 Full details saved in TXT/JSON."
    kept = [blocks[0]]
    for block in blocks[1:]:
        candidate = "\n\n\n".join(kept + [block])
        if len(candidate) + len(footer) + 2 > TELEGRAM_MAX_MESSAGE_LENGTH:
            break
        kept.append(block)
    return "\n\n\n".join(kept) + "\n\n" + footer


def json_ready(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return {key: json_ready(item) for key, item in value.items()}
    if isinstance(value, list):
        return [json_ready(item) for item in value]
    return value


def atomic_write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(json_ready(data), file, ensure_ascii=False, indent=2)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, path)


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as file:
        file.write(text)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, path)


def operation_to_cache(operation: Operation) -> dict:
    return {
        "operation_id": operation.operation_id,
        "source": operation.source,
        "kind": operation.kind,
        "timestamp": operation.timestamp.isoformat(),
        "item_name": operation.item_name,
        "asset_id": operation.asset_id,
        "amount": operation.amount,
        "currency": operation.currency,
        "gross_amount": operation.gross_amount,
        "gross_currency": operation.gross_currency,
    }


def operation_from_cache(data: dict) -> Operation:
    if not isinstance(data, dict):
        raise ValueError("Операция в кэше должна быть объектом.")
    source = str(data.get("source") or "")
    kind = str(data.get("kind") or "")
    if source not in ("steam", "csfloat") or kind not in ("purchase", "sale"):
        raise ValueError("Неизвестный тип операции в кэше.")
    timestamp = parse_iso_datetime(data.get("timestamp"))
    if timestamp is None:
        raise ValueError("Некорректная дата операции в кэше.")
    gross_amount = data.get("gross_amount")
    asset_id = data.get("asset_id")
    return Operation(
        operation_id=str(data["operation_id"]),
        source=source,
        kind=kind,
        timestamp=timestamp,
        item_name=str(data.get("item_name") or "unknown item"),
        asset_id=str(asset_id) if asset_id is not None else None,
        amount=Decimal(str(data["amount"])),
        currency=str(data.get("currency") or "USD").upper(),
        gross_amount=(
            Decimal(str(gross_amount)) if gross_amount is not None else None
        ),
        gross_currency=(
            str(data.get("gross_currency")).upper()
            if data.get("gross_currency") else None
        ),
    )


def empty_account_cache(steam_id: int) -> dict:
    return {
        "version": 1,
        "steam_id64": str(steam_id),
        "sources": {},
        "purchases": [],
        "sales": [],
    }


def account_cache_path(config: Config) -> Path:
    return config.cache_dir / f"{config.steam_id}.json"


def cache_operations(cache: dict, source: str | None = None) -> list[Operation]:
    operations = list(cache.get("purchases", [])) + list(cache.get("sales", []))
    if source is not None:
        operations = [operation for operation in operations if operation.source == source]
    return operations


def load_account_cache(config: Config, warnings: list[str]) -> tuple[dict, bool]:
    path = account_cache_path(config)
    cache = empty_account_cache(config.steam_id)
    if not path.is_file():
        return cache, False
    try:
        with path.open("r", encoding="utf-8") as file:
            data = json.load(file)
        if not isinstance(data, dict) or data.get("version") != 1:
            raise ValueError("Неподдерживаемая версия кэша.")
        if str(data.get("steam_id64")) != str(config.steam_id):
            raise ValueError("SteamID64 в кэше не совпадает с конфигурацией.")
        purchases = [operation_from_cache(item) for item in data.get("purchases", [])]
        sales = [operation_from_cache(item) for item in data.get("sales", [])]
        if any(operation.kind != "purchase" for operation in purchases):
            raise ValueError("Продажа обнаружена в списке покупок кэша.")
        if any(operation.kind != "sale" for operation in sales):
            raise ValueError("Покупка обнаружена в списке продаж кэша.")
        sources = data.get("sources") if isinstance(data.get("sources"), dict) else {}
        cache.update({"sources": sources, "purchases": purchases, "sales": sales})
    except (OSError, ValueError, TypeError, KeyError, InvalidOperation, json.JSONDecodeError) as exc:
        warnings.append(f"Кэш аккаунта не загружен ({path.name}): {exc}")
        return empty_account_cache(config.steam_id), False
    logger.info(
        "Кэш %s: покупок %d, продаж %d",
        path,
        len(cache["purchases"]),
        len(cache["sales"]),
    )
    return cache, True


def save_account_cache(config: Config, cache: dict) -> None:
    purchases = sorted(
        cache["purchases"], key=lambda operation: (operation.timestamp, operation.operation_id)
    )
    sales = sorted(
        cache["sales"], key=lambda operation: (operation.timestamp, operation.operation_id)
    )
    payload = {
        "version": 1,
        "steam_id64": str(config.steam_id),
        "updated_at": datetime.now().astimezone().isoformat(),
        "sources": cache.get("sources", {}),
        "purchases": [operation_to_cache(operation) for operation in purchases],
        "sales": [operation_to_cache(operation) for operation in sales],
    }
    atomic_write_json(account_cache_path(config), payload)


def merge_source_operations(cache: dict, source: str, fetched: list[Operation]) -> None:
    merged = {
        operation.operation_id: operation
        for operation in cache_operations(cache, source)
    }
    merged.update({operation.operation_id: operation for operation in fetched})
    for kind, cache_key in (("purchase", "purchases"), ("sale", "sales")):
        other_operations = [
            operation
            for operation in cache.get(cache_key, [])
            if operation.source != source
        ]
        source_operations = [
            operation for operation in merged.values() if operation.kind == kind
        ]
        cache[cache_key] = other_operations + source_operations


def source_fetch_start(
    cache: dict,
    source: str,
    desired_history_start: datetime,
    overlap_days: int,
    now: datetime,
) -> datetime:
    metadata = cache.get("sources", {}).get(source)
    if not isinstance(metadata, dict):
        return desired_history_start
    synced_until = parse_iso_datetime(metadata.get("synced_until"))
    covered_from = parse_iso_datetime(metadata.get("history_start"))
    if synced_until is None or covered_from is None:
        return desired_history_start
    if desired_history_start < covered_from:
        return desired_history_start
    incremental_start = min(synced_until, now) - timedelta(days=overlap_days)
    return max(desired_history_start, incremental_start)


def mark_source_synced(
    cache: dict,
    source: str,
    fetched_from: datetime,
    synced_at: datetime,
) -> None:
    sources = cache.setdefault("sources", {})
    metadata = sources.get(source) if isinstance(sources.get(source), dict) else {}
    old_history_start = parse_iso_datetime(metadata.get("history_start"))
    history_start = (
        min(old_history_start, fetched_from)
        if old_history_start is not None else fetched_from
    )
    sources[source] = {
        "history_start": history_start.isoformat(),
        "synced_until": synced_at.isoformat(),
    }


def retry_delay(response: Any, default: float) -> float:
    value = response.headers.get("Retry-After")
    if value:
        try:
            return max(0.0, float(value))
        except ValueError:
            pass
    reset = response.headers.get("X-RateLimit-Reset")
    if reset:
        try:
            return max(0.0, float(reset) - datetime.now(timezone.utc).timestamp())
        except ValueError:
            pass
    return default


def steam_rate_limit_path(config: Config) -> Path:
    return config.cache_dir / f"{config.steam_id}.steam_rate_limit.json"


def set_steam_rate_limit(config: Config, response: Any) -> datetime:
    delay = retry_delay(response, float(STEAM_RATE_LIMIT_BACKOFF_SEC))
    until = datetime.now().astimezone() + timedelta(seconds=delay)
    atomic_write_json(
        steam_rate_limit_path(config),
        {"until": until.isoformat()},
    )
    return until


def ensure_steam_rate_limit_expired(config: Config) -> None:
    path = steam_rate_limit_path(config)
    if not path.is_file():
        return
    try:
        with path.open("r", encoding="utf-8") as file:
            payload = json.load(file)
        until = parse_iso_datetime(payload.get("until"))
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return
    if until is None:
        return
    remaining = (until - datetime.now().astimezone()).total_seconds()
    if remaining > 0:
        raise SteamRateLimited(
            f"Steam 429 cooldown активен ещё {int(remaining / 60) + 1} мин. "
            f"Следующий запрос после {until:%d.%m.%Y %H:%M:%S}."
        )


def steam_request_pause(config: Config) -> float:
    base = max(STEAM_MIN_REQUEST_INTERVAL_SEC, config.request_delay_seconds)
    return base + random.uniform(0.0, STEAM_REQUEST_JITTER_SEC)


async def send_telegram_message(
    session: aiohttp.ClientSession,
    config: Config,
    text: str,
    parse_mode: str | None = None,
) -> None:
    url = f"https://api.telegram.org/bot{config.telegram_bot_token}/sendMessage"
    payload = {
        "chat_id": config.telegram_chat_id,
        "text": text,
        "disable_web_page_preview": True,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    for attempt in range(3):
        try:
            async with session.post(url, json=payload) as response:
                try:
                    result = await response.json(content_type=None)
                except (ValueError, aiohttp.ContentTypeError):
                    result = {}
                if response.status == 200 and result.get("ok") is True:
                    return
                description = str(
                    result.get("description") or f"HTTP {response.status}"
                )
                retryable = response.status == 429 or response.status >= 500
                if retryable and attempt < 2:
                    parameters = result.get("parameters") or {}
                    try:
                        delay = float(parameters.get("retry_after"))
                    except (TypeError, ValueError):
                        delay = retry_delay(response, 2.0 ** attempt)
                    await asyncio.sleep(max(0.0, delay))
                    continue
                raise RuntimeError(f"Telegram: {description[:500]}")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            if attempt == 2:
                message = str(exc).replace(config.telegram_bot_token, "<скрыт>")
                raise RuntimeError(f"Telegram: ошибка соединения: {message}") from exc
            await asyncio.sleep(2.0 ** attempt)
    raise RuntimeError("Telegram: не удалось отправить сообщение.")


async def send_telegram_reports(
    config: Config,
    reports: list[tuple[datetime, dict]],
) -> list[str]:
    if not config.send_telegram:
        logger.info("Отправка в Telegram отключена конфигурацией.")
        return []
    if not config.telegram_bot_token or not config.telegram_chat_id:
        logger.info("Telegram не настроен; сообщения не отправляются.")
        return []

    errors = []
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(
        timeout=timeout, headers={"User-Agent": USER_AGENT}
    ) as session:
        for index, (start, report) in enumerate(reports):
            try:
                await send_telegram_message(
                    session, config, format_telegram_report(report), parse_mode="HTML"
                )
            except Exception as exc:
                message = str(exc).replace(config.telegram_bot_token, "<скрыт>")
                errors.append(f"{start:%Y-%m}: {message}")
                logger.error("Telegram, отчёт %s: %s", start.strftime("%Y-%m"), message)
            else:
                logger.info("Telegram: отчёт %s отправлен.", start.strftime("%Y-%m"))
            if index + 1 < len(reports):
                await asyncio.sleep(max(1.05, config.request_delay_seconds))
    return errors


async def csfloat_get(
    session: aiohttp.ClientSession,
    path: str,
    api_key: str,
    params: dict | None = None,
) -> Any:
    url = f"{CSFLOAT_API_URL}{path}"
    for attempt in range(3):
        try:
            async with session.get(
                url,
                params=params,
                headers={"Authorization": api_key},
            ) as response:
                if response.status == 429 or response.status >= 500:
                    if attempt < 2:
                        await asyncio.sleep(retry_delay(response, 2.0 ** attempt))
                        continue
                if response.status != 200:
                    body = (await response.text())[:500]
                    raise RuntimeError(f"CSFloat HTTP {response.status}: {body}")
                return await response.json()
        except (aiohttp.ClientError, asyncio.TimeoutError):
            if attempt == 2:
                raise
            await asyncio.sleep(2.0 ** attempt)
    raise RuntimeError("Не удалось выполнить запрос к CSFloat.")


def extract_csfloat_steam_id(profile: Any) -> int | None:
    if not isinstance(profile, dict):
        return None
    user = profile.get("user") if isinstance(profile.get("user"), dict) else profile
    value = user.get("steam_id") or user.get("steam_id64")
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


async def fetch_csfloat_operations(
    config: Config,
    history_start: datetime,
    warnings: list[str],
) -> list[Operation]:
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(
        timeout=timeout, headers={"User-Agent": USER_AGENT}
    ) as session:
        profile = await csfloat_get(session, "/me", config.csfloat_api_key)
        profile_steam_id = extract_csfloat_steam_id(profile)
        if profile_steam_id is not None and profile_steam_id != config.steam_id:
            raise RuntimeError(
                "CSFloat API key принадлежит другому аккаунту: "
                f"ожидался SteamID64 {config.steam_id}, получен {profile_steam_id}."
            )
        if profile_steam_id is None:
            warnings.append(
                "CSFloat /me не вернул SteamID64; принадлежность API key проверить не удалось."
            )

        operations_by_id: dict[str, Operation] = {}
        seen_pages: set[frozenset[str]] = set()
        fetched_count = 0
        for page in range(MAX_CSFLOAT_PAGES):
            payload = await csfloat_get(
                session,
                "/me/trades",
                config.csfloat_api_key,
                params={"state": "verified", "page": page, "limit": CSFLOAT_PAGE_SIZE},
            )
            trades = payload.get("trades") if isinstance(payload, dict) else payload
            if not isinstance(trades, list):
                raise RuntimeError("CSFloat /me/trades вернул неожиданный формат данных.")
            if not trades:
                break
            page_ids = frozenset(str(trade.get("id")) for trade in trades if isinstance(trade, dict))
            if page_ids in seen_pages:
                raise RuntimeError("CSFloat повторил страницу истории; пагинация остановлена.")
            seen_pages.add(page_ids)
            fetched_count += len(trades)

            page_times = []
            for trade in trades:
                if not isinstance(trade, dict):
                    continue
                trade_time = csfloat_trade_timestamp(trade)
                if trade_time is not None:
                    page_times.append(trade_time)
                if trade_time is not None and trade_time < history_start:
                    continue
                for operation in operations_from_csfloat_trade(
                    trade, config.steam_id, config.csfloat_seller_fee_percent
                ):
                    operations_by_id[operation.operation_id] = operation
            logger.info(
                "CSFloat: страница %d — трейдов %d, операций всего %d",
                page + 1,
                len(trades),
                len(operations_by_id),
            )

            total_count = payload.get("count") if isinstance(payload, dict) else None
            if page_times and min(page_times) < history_start:
                break
            if total_count is not None:
                try:
                    if fetched_count >= int(total_count):
                        break
                except (TypeError, ValueError):
                    pass
            elif len(trades) < CSFLOAT_PAGE_SIZE:
                break
            await asyncio.sleep(config.request_delay_seconds)
        else:
            raise RuntimeError("Достигнут лимит страниц истории CSFloat; отчёт неполный.")

    logger.info("CSFloat: получено операций: %d", len(operations_by_id))
    return list(operations_by_id.values())


async def login_steam(client: AnalyzerSteamClient, config: Config) -> None:
    if config.cookie_file.is_file():
        try:
            with config.cookie_file.open("r", encoding="utf-8") as file:
                cookies = json.load(file)
        except (OSError, json.JSONDecodeError):
            logger.warning("Cookies повреждены; выполняется новый вход в Steam.")
            await client.login()
        else:
            await restore_from_cookies(cookies, client)
    else:
        await client.login()
    atomic_write_json(config.cookie_file, get_jsonable_cookies(client.session))
    logger.info("Вход в Steam выполнен.")


async def fetch_raw_market_history_page(
    client: AnalyzerSteamClient,
    start: int,
    count: int,
    proxy: str | None = None,
) -> dict:
    try:
        response = await client.session.get(
            STEAM_URL.MARKET / "actions",
            params={
                "q": "QueryMyHistory",
                "qp": json.dumps([start, count], separators=(",", ":")),
            },
            headers={
                "x-valve-request-type": "queryAction",
                "Referer": str(STEAM_URL.MARKET / "history"),
                "Accept": "application/json, text/javascript, */*; q=0.01",
                "Accept-Language": "en-US,en;q=0.9",
                "X-Requested-With": "XMLHttpRequest",
                "Sec-Fetch-Dest": "empty",
                "Sec-Fetch-Mode": "cors",
                "Sec-Fetch-Site": "same-origin",
            },
            proxy=proxy,
        )
    except aiohttp.ClientResponseError as exc:
        if exc.status == 400:
            raise SessionExpired("Steam session expired") from exc
        raise
    payload = (await response.json()).get("data") or {}
    if payload.get("eResult") != 1:
        raise RuntimeError(
            f"Steam QueryMyHistory failed (eResult={payload.get('eResult')})"
        )
    return payload


def history_time(value: Any) -> datetime | None:
    try:
        timestamp = int(value)
    except (TypeError, ValueError):
        return None
    if timestamp > 10_000_000_000:
        timestamp //= 1000
    return datetime.fromtimestamp(timestamp, tz=timezone.utc).astimezone()


def currency_from_id(value: Any) -> Currency | None:
    try:
        return Currency(int(value) - 2000)
    except (TypeError, ValueError):
        return None


def parse_raw_history_events(raw_events: list[dict]) -> list[SimpleNamespace]:
    events = []
    for raw_event in raw_events or ():
        try:
            event_type = MarketHistoryEventType(int(raw_event.get("event_type")))
        except (TypeError, ValueError):
            continue
        time_event = history_time(raw_event.get("time_event"))
        if time_event is None:
            continue

        listing_data = raw_event.get("listing") or {}
        asset = listing_data.get("asset") or {}
        description = raw_event.get("description") or {}
        purchase = raw_event.get("purchase") or {}
        purchase_asset = purchase.get("asset") or {}
        name = (
            description.get("market_hash_name")
            or description.get("name")
            or "unknown item"
        )
        raw_app_id = (
            description.get("appid")
            or asset.get("appid")
            or purchase_asset.get("appid")
        )
        try:
            app = int(raw_app_id) if raw_app_id is not None else None
        except (TypeError, ValueError):
            app = None

        asset_id = int(asset["id"]) if asset.get("id") is not None else None
        new_asset_id = None
        if event_type == MarketHistoryEventType.LISTING_PURCHASED:
            new_asset_id = asset_id
            if asset.get("unowned_id") is not None:
                asset_id = int(asset["unowned_id"])

        item = SimpleNamespace(
            description=SimpleNamespace(
                market_hash_name=name,
                name=name,
                app=app,
            ),
            new_asset_id=new_asset_id,
            asset_id=asset_id,
        )
        paid_amount = (
            int(purchase["paid_amount"])
            if purchase.get("paid_amount") is not None else None
        )
        paid_fee = (
            int(purchase["paid_fee"])
            if purchase.get("paid_fee") is not None else None
        )
        if paid_fee is not None:
            paid_fee += int(purchase.get("added_tax") or 0)
        received_amount = (
            int(purchase["received_amount"])
            if purchase.get("received_amount") is not None else None
        )
        listing = SimpleNamespace(
            id=(
                int(listing_data["listingid"])
                if listing_data.get("listingid") else None
            ),
            purchase_id=(
                int(purchase["purchaseid"])
                if purchase.get("purchaseid") else None
            ),
            item=item,
            currency=currency_from_id(purchase.get("currencyid")),
            received_currency=currency_from_id(purchase.get("received_currencyid")),
            paid_amount=paid_amount,
            paid_fee=paid_fee,
            received_amount=received_amount,
            time_sold=time_event,
            price=int(listing_data.get("price") or 0),
            fee=int(listing_data.get("fee") or 0),
            original_price=int(listing_data.get("original_price") or 0),
        )
        events.append(
            SimpleNamespace(type=event_type, time_event=time_event, listing=listing)
        )
    return events


def _legacy_market_asset(assets: Any, appid: Any, contextid: Any, assetid: Any) -> dict:
    try:
        return assets[str(appid)][str(contextid)][str(assetid)] or {}
    except (KeyError, TypeError):
        return {}


def convert_legacy_market_history(payload: dict, start: int) -> dict:
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise RuntimeError("Steam legacy market history returned unsuccessful response.")
    assets = payload.get("assets") or {}
    listings = payload.get("listings") or {}
    purchases = payload.get("purchases") or {}
    raw_events = []
    for event in payload.get("events") or ():
        if not isinstance(event, dict):
            continue
        try:
            event_type = int(event.get("event_type") or 0)
            time_event = int(event.get("time_event") or 0)
        except (TypeError, ValueError):
            continue
        listing_id = str(event.get("listingid") or "")
        purchase_id = str(event.get("purchaseid") or "")
        listing = listings.get(listing_id) or {}
        purchase = (
            purchases.get(f"{listing_id}_{purchase_id}")
            or purchases.get(purchase_id)
            or {}
        )
        listing_asset = listing.get("asset") or {}
        purchase_asset = purchase.get("asset") or {}
        appid = listing_asset.get("appid") or purchase_asset.get("appid")
        contextid = (
            listing_asset.get("contextid")
            or purchase_asset.get("contextid")
            or "2"
        )
        asset_id = listing_asset.get("id")
        new_asset_id = purchase_asset.get("new_id") or purchase_asset.get("id")
        description = _legacy_market_asset(assets, appid, contextid, asset_id)
        if not description.get("market_hash_name"):
            description = _legacy_market_asset(
                assets, appid, contextid, new_asset_id
            )
        name = (
            description.get("market_hash_name")
            or description.get("market_name")
            or "unknown item"
        )
        asset = {"appid": appid, "contextid": contextid}
        if event_type == MarketHistoryEventType.LISTING_PURCHASED.value:
            asset["id"] = new_asset_id if new_asset_id is not None else asset_id
            if asset_id is not None:
                asset["unowned_id"] = asset_id
        else:
            asset["id"] = asset_id
        raw_events.append({
            "event_type": event_type,
            "time_event": time_event,
            "listing": {
                "listingid": listing_id,
                "asset": asset,
                "original_price": listing.get("original_price"),
                "price": listing.get("price"),
                "currencyid": listing.get("currencyid"),
            },
            "description": {
                "appid": appid,
                "market_hash_name": name,
            },
            "purchase": {
                "purchaseid": purchase.get("purchaseid") or purchase_id or None,
                "paid_amount": purchase.get("paid_amount"),
                "paid_fee": purchase.get("paid_fee"),
                "added_tax": purchase.get("added_tax"),
                "received_amount": purchase.get("received_amount"),
                "currencyid": purchase.get("currencyid"),
                "received_currencyid": purchase.get("received_currencyid"),
            },
        })
    try:
        total = int(payload.get("total_count") or 0)
    except (TypeError, ValueError):
        total = 0
    return {
        "rgEvents": raw_events,
        "bMore": bool(total and start + len(raw_events) < total),
    }


async def fetch_legacy_market_history_page(
    client: AnalyzerSteamClient,
    start: int,
    count: int,
) -> dict:
    response = await client.session.get(
        STEAM_URL.MARKET / "myhistory",
        params={"norender": "1", "start": str(start), "count": str(count)},
        headers={
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Accept-Language": "en-US,en;q=0.9",
            "X-Requested-With": "XMLHttpRequest",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
            "Referer": str(STEAM_URL.MARKET / "history"),
        },
    )
    payload = await response.json(content_type=None)
    return convert_legacy_market_history(payload, start)


async def steam_history_page(
    client: AnalyzerSteamClient,
    start: int,
    config: Config,
    proxy_rotator: ProxyRotator | None = None,
    count: int = STEAM_PAGE_SIZE,
):
    transient_attempt = 0
    reauthenticated = False
    legacy_tried = False
    while True:
        if proxy_rotator is None and getattr(client, "_use_legacy_history", False):
            try:
                return await fetch_legacy_market_history_page(client, start, count)
            except Exception as legacy_exc:
                logger.warning(
                    "Steam legacy /market/myhistory не сработал: %s", legacy_exc
                )
                client._use_legacy_history = False
        proxy = proxy_rotator.current if proxy_rotator else None
        try:
            return await fetch_raw_market_history_page(
                client, start, count, proxy=proxy
            )
        except SessionExpired:
            if reauthenticated:
                if proxy_rotator is None and not legacy_tried:
                    legacy_tried = True
                    try:
                        payload = await fetch_legacy_market_history_page(
                            client, start, count
                        )
                    except Exception as legacy_exc:
                        logger.warning(
                            "Steam session expired; legacy /market/myhistory "
                            "тоже не сработал: %s",
                            legacy_exc,
                        )
                    else:
                        client._use_legacy_history = True
                        return payload
                raise
            reauthenticated = True
            await client.login(init_session=False)
            atomic_write_json(config.cookie_file, get_jsonable_cookies(client.session))
            await asyncio.sleep(steam_request_pause(config))
        except aiohttp.ClientResponseError as exc:
            if exc.status == 429:
                if proxy_rotator is None and not legacy_tried:
                    legacy_tried = True
                    try:
                        payload = await fetch_legacy_market_history_page(
                            client, start, count
                        )
                    except Exception as legacy_exc:
                        logger.warning(
                            "Steam 429 на /market/actions; legacy /market/myhistory "
                            "тоже не сработал: %s",
                            legacy_exc,
                        )
                    else:
                        client._use_legacy_history = True
                        return payload
                next_proxy = (
                    proxy_rotator.rotate(MAX_STEAM_PROXY_ATTEMPTS)
                    if proxy_rotator else None
                )
                if next_proxy is not None:
                    transient_attempt = 0
                    logger.warning(
                        "Steam 429; переключение на proxy %d/%d: %s",
                        proxy_rotator.position + 1,
                        len(proxy_rotator.proxies),
                        proxy_rotator.current_label,
                    )
                    await asyncio.sleep(steam_request_pause(config))
                    continue
                until = set_steam_rate_limit(config, exc)
                raise SteamRateLimited(
                    f"Steam 429: лимит соединений исчерпан; запросы приостановлены "
                    f"до {until:%d.%m.%Y %H:%M:%S}."
                ) from exc
            retryable = exc.status >= 500
            if not retryable or transient_attempt >= 2:
                raise
            transient_attempt += 1
            delay = retry_delay(exc, 5.0 * transient_attempt)
            await asyncio.sleep(delay)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            next_proxy = None
            if proxy is not None and proxy_rotator is not None:
                next_proxy = proxy_rotator.rotate(MAX_STEAM_PROXY_ATTEMPTS)
            if next_proxy is not None:
                transient_attempt = 0
                logger.warning(
                    "Ошибка соединения через proxy; переключение на %d/%d: %s",
                    proxy_rotator.position + 1,
                    len(proxy_rotator.proxies),
                    proxy_rotator.current_label,
                )
                continue
            if transient_attempt >= 2:
                raise
            transient_attempt += 1
            await asyncio.sleep(2.0 ** (transient_attempt - 1))


def unpack_history_page(payload: dict, start: int) -> tuple[list[dict], bool]:
    if "rgItems" in payload:
        entries = payload.get("rgItems") or []
        total = int(payload.get("cTotal") or 0)
        more = start + len(entries) < total
    else:
        entries = payload.get("rgEvents") or []
        more = bool(payload.get("bMore"))
    entries = [entry for entry in entries if isinstance(entry, dict)]
    return entries, more and bool(entries)


def _update_steam_sync_state(
    steam_state: dict,
    fetched_from: datetime,
    synced_at: datetime,
    history_ok: bool,
    *,
    balance: int | None,
    delayed_balance: int | None,
    currency: str | None,
) -> None:
    if history_ok:
        old_history_start = parse_iso_datetime(steam_state.get("history_start"))
        history_start = (
            min(old_history_start, fetched_from)
            if old_history_start is not None else fetched_from
        )
        steam_state["history_start"] = history_start.isoformat()
        steam_state["synced_until"] = synced_at.isoformat()
        steam_state.pop("history_pending", None)
    else:
        steam_state["history_pending"] = True
    if balance is not None:
        steam_state["wallet_balance"] = balance
    if delayed_balance is not None:
        steam_state["wallet_delayed_balance"] = delayed_balance
    if currency:
        steam_state["wallet_currency"] = currency


async def fetch_steam_operations(
    client: AnalyzerSteamClient,
    config: Config,
    history_start: datetime,
    warnings: list[str],
    steam_state: dict | None = None,
) -> list[Operation]:
    ensure_steam_rate_limit_expired(config)
    state = steam_state if isinstance(steam_state, dict) else {}

    fallback_currency = "USD"
    balance: int | None = None
    delayed_balance: int | None = None
    wallet_currency: str | None = None
    wallet_ok = False
    try:
        wallet = await client.get_wallet_info()
    except aiohttp.ClientResponseError as exc:
        if exc.status == 429:
            until = set_steam_rate_limit(config, exc)
            raise SteamRateLimited(
                f"Steam wallet 429: запросы приостановлены до {until:%d.%m.%Y %H:%M:%S}."
            ) from exc
        warnings.append(f"Валюта кошелька Steam не получена, fallback USD: {exc}")
    except Exception as exc:
        warnings.append(f"Валюта кошелька Steam не получена, fallback USD: {exc}")
    else:
        wallet_ok = True
        try:
            fallback_currency = Currency(int(wallet["wallet_currency"])).name
            wallet_currency = fallback_currency
        except (TypeError, ValueError, KeyError):
            pass
        try:
            balance = int(wallet.get("wallet_balance"))
            delayed_balance = int(wallet.get("wallet_delayed_balance") or 0)
        except (TypeError, ValueError):
            balance = None
            delayed_balance = None

    if not wallet_ok:
        logger.warning("Steam Market: баланс кошелька недоступен, история не запрошена.")
        return []

    now = datetime.now().astimezone()
    last_sync = parse_iso_datetime(state.get("synced_until"))
    old_balance = state.get("wallet_balance")
    old_delayed = state.get("wallet_delayed_balance")
    try:
        total_balance = (balance or 0) + (delayed_balance or 0)
        balance_changed = (
            old_balance is not None
            and balance is not None
            and total_balance != int(old_balance) + int(old_delayed or 0)
        )
    except (TypeError, ValueError):
        balance_changed = False

    stored_start = parse_iso_datetime(state.get("history_start"))
    first_sync = last_sync is None
    need_backfill = stored_start is not None and history_start < stored_start
    pending_history = bool(state.get("history_pending"))
    need_history = (
        first_sync
        or balance_changed
        or pending_history
        or need_backfill
        or old_balance is None
    )
    reasons = []
    if first_sync:
        reasons.append("первый синк")
    if balance_changed:
        reasons.append("изменение баланса")
    if pending_history:
        reasons.append("незавершённая загрузка")
    if need_backfill:
        reasons.append("расширение глубины")
    if old_balance is None:
        reasons.append("нет сохранённого баланса")

    if not need_history:
        _update_steam_sync_state(
            state, history_start, now, True,
            balance=balance, delayed_balance=delayed_balance,
            currency=wallet_currency,
        )
        logger.info("Steam Market: баланс не менялся, история не запрашивается.")
        return []

    if balance is not None:
        logger.info(
            "Steam: баланс %.2f %s; причина запроса истории: %s",
            balance / 100,
            wallet_currency or fallback_currency,
            ", ".join(reasons) or "обновление",
        )
    else:
        logger.info(
            "Steam: причина запроса истории: %s",
            ", ".join(reasons) or "обновление",
        )

    if first_sync or need_backfill:
        max_pages = STEAM_HISTORY_INITIAL_MAX_PAGES
        stop_before = history_start
    else:
        max_pages = STEAM_HISTORY_INCREMENTAL_MAX_PAGES
        stop_before = max(
            history_start,
            last_sync - timedelta(days=STEAM_HISTORY_OVERLAP_DAYS),
        )

    logger.info(
        "Steam Market: запрос истории с %s (не более %d страниц)",
        stop_before.isoformat(),
        max_pages,
    )

    # Как в CSFloat_Auto_Trade.steam_api_call: wallet и history не идут подряд.
    await asyncio.sleep(steam_request_pause(config))
    operations_by_id: dict[str, Operation] = {}
    history_complete = False
    start = 0
    count = STEAM_PAGE_SIZE
    for page_index in range(max_pages):
        try:
            payload = await steam_history_page(client, start, config, count=count)
        except SteamRateLimited as exc:
            warnings.append(str(exc))
            logger.warning("Steam Market: %s", exc)
            break
        except Exception as exc:
            message = f"История Steam: страница не загружена: {exc}"
            warnings.append(message)
            logger.warning("%s", message)
            break
        raw_events, has_more = unpack_history_page(payload, start)
        if not raw_events:
            history_complete = True
            break

        before_count = len(operations_by_id)
        events = parse_raw_history_events(raw_events)
        for event in events:
            event_time = as_local_datetime(event.time_event)
            if event_time < stop_before:
                continue
            operation = operation_from_steam_event(event, fallback_currency)
            if operation is not None:
                operations_by_id[operation.operation_id] = operation
        logger.info(
            "Steam: страница %d/%d — событий %d, +%d операций (всего %d)",
            page_index + 1,
            max_pages,
            len(raw_events),
            len(operations_by_id) - before_count,
            len(operations_by_id),
        )

        page_times = [
            event_time
            for event_time in (history_time(event.get("time_event")) for event in raw_events)
            if event_time is not None
        ]
        start += count
        if not has_more or len(raw_events) < count:
            history_complete = True
            break
        if page_times and min(page_times) < stop_before:
            history_complete = True
            break
        count = STEAM_FOLLOWUP_PAGE_SIZE
        await asyncio.sleep(steam_request_pause(config))
    else:
        history_complete = True

    if not history_complete:
        logger.warning(
            "Steam Market: история загружена частично; повтор при следующем запуске."
        )
    _update_steam_sync_state(
        state, history_start, now, history_complete,
        balance=balance, delayed_balance=delayed_balance,
        currency=wallet_currency,
    )
    logger.info("Steam Market: получено операций CS2: %d", len(operations_by_id))
    return list(operations_by_id.values())


async def run(config: Config) -> list[Path]:
    apply_aiosteampy_patches()
    now = datetime.now().astimezone()
    periods = build_periods(config.months, now)
    history_start = periods[0][0] - timedelta(days=config.purchase_lookback_days)
    warnings: list[str] = []
    cache, had_cache = load_account_cache(config, warnings)
    logger.info(
        "Период отчётов: %s - %s; история закупок с %s",
        periods[0][0].isoformat(),
        periods[-1][1].isoformat(),
        history_start.isoformat(),
    )

    csfloat_fetch_from = source_fetch_start(
        cache, "csfloat", history_start, config.cache_overlap_days, now
    )
    logger.info("CSFloat: запрос истории с %s", csfloat_fetch_from.isoformat())
    try:
        csfloat_operations = await fetch_csfloat_operations(
            config, csfloat_fetch_from, warnings
        )
    except Exception as exc:
        if not had_cache:
            raise
        message = f"Данные CSFloat не обновлены, использован кэш: {exc}"
        warnings.append(message)
        logger.warning("%s", message)
    else:
        merge_source_operations(cache, "csfloat", csfloat_operations)
        mark_source_synced(cache, "csfloat", csfloat_fetch_from, now)
        save_account_cache(config, cache)

    sources = cache.setdefault("sources", {})
    steam_state = sources.get("steam")
    if not isinstance(steam_state, dict):
        steam_state = {}
        sources["steam"] = steam_state
    if steam_state.get("sync_version") != STEAM_SYNC_STATE_VERSION:
        steam_state.pop("synced_until", None)
        steam_state["history_pending"] = True
        steam_state["sync_version"] = STEAM_SYNC_STATE_VERSION
    client = AnalyzerSteamClient(
        steam_id=config.steam_id,
        username=config.steam_login,
        password=config.steam_password,
        shared_secret=config.shared_secret,
        user_agent=USER_AGENT,
    )
    try:
        await login_steam(client, config)
        steam_operations = await fetch_steam_operations(
            client, config, history_start, warnings, steam_state
        )
    except Exception as exc:
        if not had_cache:
            raise
        message = f"Данные Steam не обновлены, использован кэш: {exc}"
        warnings.append(message)
        logger.warning("%s", message)
    else:
        merge_source_operations(cache, "steam", steam_operations)
        save_account_cache(config, cache)
    finally:
        await client.session.close()

    operations = cache_operations(cache)
    matches = match_operations(operations)
    matched = sum(1 for match in matches if match.status == "matched")
    unmatched = sum(1 for match in matches if match.status == "unmatched")
    mismatch = sum(1 for match in matches if match.status == "currency_mismatch")
    logger.info(
        "Сопоставление: продаж %d, matched %d, unmatched %d, currency mismatch %d",
        len(matches),
        matched,
        unmatched,
        mismatch,
    )
    output_paths = []
    telegram_reports = []
    logger.info("Формирование отчётов за %d мес.", len(periods))
    for start, end, complete in periods:
        report = build_month_report(
            start, end, complete, operations, matches, warnings
        )
        text = format_text_report(report)
        stem = f"{start:%Y-%m}"
        text_path = config.output_dir / f"{stem}.txt"
        json_path = config.output_dir / f"{stem}.json"
        atomic_write_text(text_path, text)
        atomic_write_json(json_path, report)
        output_paths.extend((text_path, json_path))
        telegram_reports.append((start, report))
        if not report["currencies"]:
            logger.info("Отчёт %s: операций нет", stem)
            continue
        for currency, data in report["currencies"].items():
            overall = data["overall"]
            profit = overall["profit"]
            profit_text = (
                "n/a" if profit is None
                else f"{format_decimal(profit, signed=True)} {currency}"
            )
            logger.info(
                "Отчёт %s [%s]: продаж %d, сопоставлено %d, прибыль %s",
                stem,
                currency,
                overall["sales_count"],
                overall["matched_count"],
                profit_text,
            )

    logger.info("Локальные отчёты сохранены: %d файлов", len(output_paths))
    telegram_errors = await send_telegram_reports(config, telegram_reports)
    if telegram_errors:
        raise RuntimeError(
            "Локальные отчёты и кэш сохранены, но Telegram не принял часть сообщений: "
            + "; ".join(telegram_errors)
        )
    return output_paths


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Помесячный read-only анализ покупок и продаж CS2 "
            "на Steam Market и CSFloat."
        )
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=BASE_DIR / "config.json",
        help="Путь к config.json (по умолчанию рядом со скриптом).",
    )
    return parser.parse_args(argv)


async def async_main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        config = load_config(args.config.resolve())
        paths = await run(config)
    except (ValueError, RuntimeError, OSError, aiohttp.ClientError, SteamError) as exc:
        logger.error("%s", exc)
        return 1
    logger.info("Готово. Сохранено файлов: %d", len(paths))
    return 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, ValueError):
        pass
    try:
        return asyncio.run(async_main())
    except KeyboardInterrupt:
        logger.error("Выполнение прервано пользователем.")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
