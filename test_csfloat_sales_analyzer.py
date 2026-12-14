import asyncio
import json
import tempfile
import unittest
from unittest.mock import AsyncMock, patch
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import aiohttp
from aiosteampy.constants import App, Currency, MarketHistoryEventType

from csfloat_sales_analyzer import (
    CS2_APP_ID,
    MAX_STEAM_PROXY_ATTEMPTS,
    FLOW_CSFLOAT_CSFLOAT,
    FLOW_CSFLOAT_STEAM,
    FLOW_STEAM_CSFLOAT,
    Operation,
    ProxyRotator,
    STEAM_FOLLOWUP_PAGE_SIZE,
    STEAM_HISTORY_INCREMENTAL_MAX_PAGES,
    STEAM_HISTORY_INITIAL_MAX_PAGES,
    STEAM_PAGE_SIZE,
    SteamRateLimited,
    account_cache_path,
    build_month_report,
    build_periods,
    cache_operations,
    convert_legacy_market_history,
    empty_account_cache,
    ensure_steam_rate_limit_expired,
    extract_csfloat_steam_id,
    fetch_raw_market_history_page,
    fetch_steam_operations,
    format_telegram_report,
    format_text_report,
    json_ready,
    load_account_cache,
    load_config,
    load_proxies,
    local_timezone,
    mark_source_synced,
    match_operations,
    merge_source_operations,
    operation_from_steam_event,
    operations_from_csfloat_trade,
    normalize_proxy,
    parse_raw_history_events,
    proxy_label,
    run,
    save_account_cache,
    send_telegram_reports,
    set_steam_rate_limit,
    source_fetch_start,
    steam_history_page,
    unpack_history_page,
)


TZ = timezone.utc
LOCAL_TZ = local_timezone()
STEAM_ID = 76561198000000000


def dt(month, day=1, hour=12):
    return datetime(2026, month, day, hour, tzinfo=TZ)


def operation(
    operation_id,
    source,
    kind,
    timestamp,
    amount,
    asset_id=None,
    item_name="Item",
    currency="USD",
):
    amount = Decimal(str(amount))
    return Operation(
        operation_id=operation_id,
        source=source,
        kind=kind,
        timestamp=timestamp,
        item_name=item_name,
        asset_id=asset_id,
        amount=amount,
        currency=currency,
        gross_amount=amount,
        gross_currency=currency,
    )


def make_config(directory, **overrides):
    data = {
        "months": 3,
        "steam_id64": str(STEAM_ID),
        "steam_login": "login",
        "steam_password": "password",
        "shared_secret": "",
        "csfloat_api_key": "key",
        "request_delay_seconds": 0,
    }
    data.update(overrides)
    path = Path(directory) / "config.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return load_config(path)


def steam_http_error(status=429):
    return aiohttp.ClientResponseError(
        request_info=SimpleNamespace(real_url="https://steamcommunity.com"),
        history=(),
        status=status,
        message="Too Many Requests" if status == 429 else "Error",
        headers={"Retry-After": "60"},
    )


class PeriodTests(unittest.TestCase):
    def test_periods_include_current_partial_month(self):
        periods = build_periods(3, datetime(2026, 12, 13, 18, tzinfo=LOCAL_TZ))
        self.assertEqual(len(periods), 3)
        self.assertEqual(periods[0][0], datetime(2026, 10, 1, tzinfo=LOCAL_TZ))
        self.assertEqual(periods[0][1], datetime(2026, 11, 1, tzinfo=LOCAL_TZ))
        self.assertTrue(periods[0][2])
        self.assertEqual(periods[-1][0], datetime(2026, 12, 1, tzinfo=LOCAL_TZ))
        self.assertEqual(periods[-1][1], datetime(2026, 12, 13, 18, tzinfo=LOCAL_TZ))
        self.assertFalse(periods[-1][2])

    def test_periods_handle_year_boundary(self):
        periods = build_periods(2, datetime(2027, 1, 10, tzinfo=LOCAL_TZ))
        self.assertEqual(periods[0][0], datetime(2026, 12, 1, tzinfo=LOCAL_TZ))
        self.assertEqual(periods[1][0], datetime(2027, 1, 1, tzinfo=LOCAL_TZ))

    def test_six_months_and_200_day_purchase_lookback(self):
        now = datetime(2026, 12, 13, 18, tzinfo=LOCAL_TZ)
        periods = build_periods(6, now)
        self.assertEqual(periods[0][0], datetime(2026, 7, 1, tzinfo=LOCAL_TZ))
        history_start = periods[0][0] - timedelta(days=200)
        self.assertEqual(
            history_start,
            datetime(2025, 12, 13, tzinfo=LOCAL_TZ),
        )


class MatchingTests(unittest.TestCase):
    def test_three_flows_and_monthly_profit(self):
        operations = [
            operation("cp1", "csfloat", "purchase", dt(9, 1), 100, item_name="A"),
            operation("ss1", "steam", "sale", dt(10, 2), 120, item_name="A"),
            operation("sp1", "steam", "purchase", dt(9, 3), 50, "s1", "B"),
            operation("cs1", "csfloat", "sale", dt(10, 4), 98, "s1", "B"),
            operation("cp2", "csfloat", "purchase", dt(9, 5), 40, "c2", "C"),
            operation("cs2", "csfloat", "sale", dt(11, 2), Decimal("58.8"), "c2", "C"),
        ]
        matches = match_operations(operations)
        by_id = {match.sale.operation_id: match for match in matches}
        self.assertEqual(by_id["ss1"].flow, FLOW_CSFLOAT_STEAM)
        self.assertEqual(by_id["cs1"].flow, FLOW_STEAM_CSFLOAT)
        self.assertEqual(by_id["cs2"].flow, FLOW_CSFLOAT_CSFLOAT)

        october = build_month_report(dt(10), dt(11), True, operations, matches)
        overall = october["currencies"]["USD"]["overall"]
        self.assertEqual(overall["sales_count"], 2)
        self.assertEqual(overall["matched_count"], 2)
        self.assertEqual(overall["cost"], Decimal("150"))
        self.assertEqual(overall["matched_sales_net"], Decimal("218"))
        self.assertEqual(overall["profit"], Decimal("68"))

        november = build_month_report(dt(11), dt(12), True, operations, matches)
        overall = november["currencies"]["USD"]["overall"]
        self.assertEqual(overall["profit"], Decimal("18.8"))
        self.assertEqual(overall["roi_percent"], Decimal("47.0"))

    def test_text_and_json_reports_are_serializable(self):
        operations = [
            operation("p", "csfloat", "purchase", dt(9), 100, item_name="A"),
            operation("s", "steam", "sale", dt(10), 120, item_name="A"),
        ]
        report = build_month_report(
            dt(10), dt(11), True, operations, match_operations(operations)
        )
        text = format_text_report(report)
        self.assertIn("Отчёт за 2026-10", text)
        self.assertIn("Прибыль: +20.00 USD", text)
        serialized = json.dumps(json_ready(report), ensure_ascii=False)
        self.assertIn('"profit": "20"', serialized)
        self.assertIn('"item_name": "A"', serialized)

    def test_csfloat_sale_matches_same_name_when_asset_id_changes(self):
        operations = [
            operation("p", "csfloat", "purchase", dt(9), 10, "old-asset", "A"),
            operation("s", "csfloat", "sale", dt(10), 15, "new-asset", "A"),
        ]
        match = match_operations(operations)[0]
        self.assertEqual(match.status, "matched")
        self.assertEqual(match.flow, FLOW_CSFLOAT_CSFLOAT)
        self.assertEqual(match.match_method, "item_name_fifo")
        self.assertEqual(match.purchase.operation_id, "p")

    def test_csfloat_sale_matches_steam_purchase_by_name(self):
        operations = [
            operation("sp", "steam", "purchase", dt(9), 10, "steam-asset", "A"),
            operation("s", "csfloat", "sale", dt(10), 15, "csfloat-asset", "A"),
        ]
        match = match_operations(operations)[0]
        self.assertEqual(match.status, "matched")
        self.assertEqual(match.flow, FLOW_STEAM_CSFLOAT)
        self.assertEqual(match.match_method, "item_name_fifo")
        self.assertEqual(match.purchase.operation_id, "sp")

    def test_text_report_contains_only_summary_not_skin_list(self):
        sale = operation(
            "s", "csfloat", "sale", dt(10), 15, "asset", "Unique skin name"
        )
        report = build_month_report(
            dt(10), dt(11), True, [sale], match_operations([sale])
        )
        text = format_text_report(report)
        self.assertNotIn("Unique skin name", text)
        self.assertIn("Закупка не найдена: 1", text)

    def test_purchase_is_not_reused_and_early_sale_consumes_it(self):
        operations = [
            operation("p", "csfloat", "purchase", dt(9), 10, item_name="A"),
            operation("s1", "steam", "sale", dt(10), 12, item_name="A"),
            operation("s2", "steam", "sale", dt(11), 15, item_name="A"),
        ]
        matches = match_operations(operations)
        by_id = {match.sale.operation_id: match for match in matches}
        self.assertEqual(by_id["s1"].status, "matched")
        self.assertEqual(by_id["s2"].status, "unmatched")

    def test_future_purchase_does_not_match(self):
        operations = [
            operation("s", "steam", "sale", dt(10), 12, item_name="A"),
            operation("p", "csfloat", "purchase", dt(11), 10, item_name="A"),
        ]
        self.assertEqual(match_operations(operations)[0].status, "unmatched")

    def test_currency_mismatch_is_not_counted_as_profit(self):
        operations = [
            operation("p", "csfloat", "purchase", dt(9), 10, item_name="A"),
            operation("s", "steam", "sale", dt(10), 900, item_name="A", currency="RUB"),
        ]
        matches = match_operations(operations)
        self.assertEqual(matches[0].status, "currency_mismatch")
        report = build_month_report(dt(10), dt(11), True, operations, matches)
        overall = report["currencies"]["RUB"]["overall"]
        self.assertEqual(overall["matched_count"], 0)
        self.assertIsNone(overall["profit"])
        self.assertEqual(overall["currency_mismatch_count"], 1)


class ParsingTests(unittest.TestCase):
    def test_csfloat_purchase_and_net_sale(self):
        base_trade = {
            "id": "1",
            "state": "verified",
            "created_at": "2026-10-02T12:00:00Z",
            "buyer_id": str(STEAM_ID),
            "seller_id": "76561198000000001",
            "contract": {
                "price": 10000,
                "item": {"asset_id": "a1", "market_hash_name": "AK-47 | Redline (FT)"},
            },
        }
        purchase = operations_from_csfloat_trade(base_trade, STEAM_ID, Decimal("2"))[0]
        self.assertEqual(purchase.kind, "purchase")
        self.assertEqual(purchase.amount, Decimal("100"))

        sale_trade = {
            **base_trade,
            "buyer_id": "76561198000000001",
            "seller_id": str(STEAM_ID),
        }
        sale = operations_from_csfloat_trade(sale_trade, STEAM_ID, Decimal("2"))[0]
        self.assertEqual(sale.kind, "sale")
        self.assertEqual(sale.gross_amount, Decimal("100"))
        self.assertEqual(sale.amount, Decimal("98.00"))

    def test_pending_csfloat_trade_is_ignored(self):
        trade = {"id": "1", "state": "pending"}
        self.assertEqual(operations_from_csfloat_trade(trade, STEAM_ID, Decimal("2")), [])

    def test_steam_event_uses_net_sale_and_full_purchase_cost(self):
        description = SimpleNamespace(app=App.CS2, market_hash_name="Item", name="Item")
        item = SimpleNamespace(description=description, asset_id=10, new_asset_id=11)
        listing = SimpleNamespace(
            item=item,
            id=100,
            purchase_id=101,
            paid_amount=100,
            paid_fee=15,
            received_amount=90,
            currency=Currency.USD,
            received_currency=Currency.USD,
            original_price=90,
            price=0,
        )
        purchase_event = SimpleNamespace(
            type=MarketHistoryEventType.LISTING_PURCHASED,
            time_event=dt(10),
            listing=listing,
        )
        purchase = operation_from_steam_event(purchase_event, "USD")
        self.assertEqual(purchase.amount, Decimal("1.15"))
        self.assertEqual(purchase.asset_id, "11")

        sale_event = SimpleNamespace(
            type=MarketHistoryEventType.LISTING_SOLD,
            time_event=dt(11),
            listing=listing,
        )
        sale = operation_from_steam_event(sale_event, "USD")
        self.assertEqual(sale.amount, Decimal("0.90"))
        self.assertEqual(sale.gross_amount, Decimal("1.15"))
        self.assertEqual(sale.asset_id, "10")

    def test_query_my_history_raw_events_preserve_money_and_asset_ids(self):
        common = {
            "time_event": int(dt(10).timestamp()),
            "listing": {
                "listingid": "100",
                "original_price": 90,
                "asset": {"id": "11", "appid": 730},
            },
            "description": {"appid": 730, "market_hash_name": "Item"},
            "purchase": {
                "purchaseid": "101",
                "paid_amount": 100,
                "paid_fee": 15,
                "added_tax": 3,
                "received_amount": 90,
                "currencyid": "2001",
                "received_currencyid": "2001",
            },
        }
        purchase_event, sale_event = parse_raw_history_events([
            {**common, "event_type": 4},
            {**common, "event_type": 3},
        ])
        purchase = operation_from_steam_event(purchase_event, "USD")
        sale = operation_from_steam_event(sale_event, "USD")
        self.assertEqual(purchase.amount, Decimal("1.18"))
        self.assertEqual(purchase.asset_id, "11")
        self.assertEqual(purchase.currency, "USD")
        self.assertEqual(sale.amount, Decimal("0.90"))
        self.assertEqual(sale.gross_amount, Decimal("1.18"))
        self.assertEqual(sale.asset_id, "11")

    def test_query_my_history_uses_steam_actions_endpoint(self):
        response = SimpleNamespace(
            json=AsyncMock(return_value={
                "data": {"eResult": 1, "rgEvents": [], "bMore": False}
            })
        )
        session = SimpleNamespace(get=AsyncMock(return_value=response))
        client = SimpleNamespace(session=session)
        payload = asyncio.run(fetch_raw_market_history_page(client, 0, STEAM_PAGE_SIZE))

        self.assertEqual(payload["eResult"], 1)
        url = str(session.get.await_args.args[0])
        kwargs = session.get.await_args.kwargs
        self.assertTrue(url.endswith("/market/actions"))
        self.assertEqual(kwargs["params"]["q"], "QueryMyHistory")
        self.assertEqual(json.loads(kwargs["params"]["qp"]), [0, STEAM_PAGE_SIZE])
        self.assertEqual(kwargs["headers"]["x-valve-request-type"], "queryAction")
        self.assertTrue(
            {"x-valve-request-type", "Referer"}.issubset(kwargs["headers"])
        )
        self.assertEqual(
            kwargs["headers"]["X-Requested-With"], "XMLHttpRequest"
        )

    def test_non_cs2_steam_event_is_ignored(self):
        description = SimpleNamespace(app=App.DOTA2, market_hash_name="Dota item")
        event = SimpleNamespace(
            type=MarketHistoryEventType.LISTING_SOLD,
            time_event=dt(10),
            listing=SimpleNamespace(item=SimpleNamespace(description=description)),
        )
        self.assertEqual(int(App.CS2), CS2_APP_ID)
        self.assertIsNone(operation_from_steam_event(event, "USD"))

    def test_profile_steam_id_supports_nested_response(self):
        self.assertEqual(
            extract_csfloat_steam_id({"user": {"steam_id": str(STEAM_ID)}}),
            STEAM_ID,
        )


class HistoryLayoutTests(unittest.TestCase):
    def test_modern_rg_items_layout_uses_total_count(self):
        first_page, first_more = unpack_history_page(
            {"rgItems": [{}] * 50, "cTotal": 52},
            0,
        )
        second_page, second_more = unpack_history_page(
            {"rgItems": [{}, {}], "cTotal": 52},
            50,
        )
        self.assertEqual(len(first_page), 50)
        self.assertTrue(first_more)
        self.assertEqual(len(second_page), 2)
        self.assertFalse(second_more)

    def test_legacy_layout_and_empty_page_stop(self):
        entries, more = unpack_history_page(
            {"rgEvents": [{}], "bMore": True},
            0,
        )
        self.assertEqual(len(entries), 1)
        self.assertTrue(more)
        empty, empty_more = unpack_history_page(
            {"rgEvents": [], "bMore": True},
            50,
        )
        self.assertEqual(empty, [])
        self.assertFalse(empty_more)

    def test_legacy_events_are_not_ignored_when_total_is_present(self):
        entries, more = unpack_history_page(
            {"rgEvents": [{}], "cTotal": 99, "bMore": True},
            0,
        )
        self.assertEqual(len(entries), 1)
        self.assertTrue(more)

    def test_modern_entries_are_parsed_as_history_operations(self):
        event = {
            "event_type": 3,
            "time_event": int(dt(10).timestamp() * 1000),
            "listing": {
                "listingid": "1006",
                "asset": {"id": "1007", "appid": 730},
            },
            "description": {"appid": 730, "market_hash_name": "Item"},
            "purchase": {
                "received_amount": "58",
                "received_currencyid": "2001",
            },
        }
        entries, more = unpack_history_page(
            {"rgItems": [event], "cTotal": 1},
            0,
        )
        parsed = parse_raw_history_events(entries)
        operation = operation_from_steam_event(parsed[0], "USD")
        self.assertFalse(more)
        self.assertEqual(operation.amount, Decimal("0.58"))
        self.assertEqual(operation.currency, "USD")
        self.assertEqual(operation.item_name, "Item")


def legacy_history_payload():
    return {
        "success": True,
        "total_count": 2,
        "start": 0,
        "events": [
            {
                "listingid": "5001",
                "purchaseid": "6001",
                "event_type": 3,
                "time_event": 1791504838,
            },
            {
                "listingid": "5002",
                "purchaseid": "6002",
                "event_type": 4,
                "time_event": 1791504839,
            },
        ],
        "listings": {
            "5001": {
                "listingid": "5001",
                "asset": {"appid": 730, "contextid": "2", "id": "1001"},
                "original_price": 100,
                "price": 0,
                "currencyid": 2001,
            },
            "5002": {
                "listingid": "5002",
                "asset": {"appid": 730, "contextid": "2", "id": "1002"},
                "original_price": 200,
                "price": 0,
                "currencyid": 2001,
            },
        },
        "assets": {
            "730": {
                "2": {
                    "1001": {"market_hash_name": "Sale Item"},
                    "1002": {"market_hash_name": "Buy Item"},
                    "1003": {"market_hash_name": "Buy Item"},
                }
            }
        },
        "purchases": {
            "5001_6001": {
                "listingid": "5001",
                "purchaseid": "6001",
                "received_amount": 90,
                "received_currencyid": "2001",
            },
            "5002_6002": {
                "listingid": "5002",
                "purchaseid": "6002",
                "paid_amount": 200,
                "paid_fee": 30,
                "added_tax": 0,
                "currencyid": "2001",
                "asset": {
                    "appid": 730,
                    "contextid": "2",
                    "id": "1002",
                    "new_id": "1003",
                },
            },
        },
    }


class LegacySteamHistoryTests(unittest.TestCase):
    def test_legacy_payload_is_converted_to_operations(self):
        raw = convert_legacy_market_history(legacy_history_payload(), 0)
        self.assertFalse(raw["bMore"])
        events = parse_raw_history_events(raw["rgEvents"])

        sale = operation_from_steam_event(events[0], "USD")
        self.assertEqual(sale.kind, "sale")
        self.assertEqual(sale.amount, Decimal("0.90"))
        self.assertEqual(sale.asset_id, "1001")
        self.assertEqual(sale.item_name, "Sale Item")

        purchase = operation_from_steam_event(events[1], "USD")
        self.assertEqual(purchase.kind, "purchase")
        self.assertEqual(purchase.amount, Decimal("2.30"))
        self.assertEqual(purchase.asset_id, "1003")
        self.assertEqual(purchase.item_name, "Buy Item")

    def test_429_on_actions_falls_back_to_legacy_endpoint(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            primary = AsyncMock(side_effect=steam_http_error())
            legacy = AsyncMock(return_value={"rgEvents": [], "bMore": False})
            with (
                patch("csfloat_sales_analyzer.fetch_raw_market_history_page", primary),
                patch("csfloat_sales_analyzer.fetch_legacy_market_history_page", legacy),
            ):
                result = asyncio.run(
                    steam_history_page(SimpleNamespace(), 0, config)
                )

            self.assertEqual(result, {"rgEvents": [], "bMore": False})
            self.assertEqual(primary.await_count, 1)
            self.assertEqual(legacy.await_count, 1)
            self.assertFalse(
                (config.cache_dir / f"{config.steam_id}.steam_rate_limit.json").exists()
            )


class ProxyTests(unittest.TestCase):
    def test_proxy_formats_and_safe_label(self):
        self.assertEqual(
            normalize_proxy("127.0.0.1:8080"),
            "http://127.0.0.1:8080",
        )
        authenticated = normalize_proxy(
            "127.0.0.1:8081:user@example.com:p@ss"
        )
        self.assertEqual(
            authenticated,
            "http://user%40example.com:p%40ss@127.0.0.1:8081",
        )
        label = proxy_label(authenticated)
        self.assertEqual(label, "http://127.0.0.1:8081")
        self.assertNotIn("user", label)
        self.assertNotIn("ss", label)

    def test_429_rotates_direct_to_first_proxy_and_keeps_it(self):
        with tempfile.TemporaryDirectory() as directory:
            proxy_file = Path(directory) / "proxies.txt"
            proxy_file.write_text(
                "# comment\n127.0.0.1:8080\nhttp://127.0.0.1:8081\n",
                encoding="utf-8",
            )
            config = make_config(directory, proxy_file=str(proxy_file))
            rotator = ProxyRotator(load_proxies(config.proxy_file))
            payload = {"eResult": 1, "rgEvents": [], "bMore": False}
            fetch_page = AsyncMock(side_effect=[steam_http_error(), payload])
            with (
                patch("csfloat_sales_analyzer.fetch_raw_market_history_page", fetch_page),
                patch("csfloat_sales_analyzer.asyncio.sleep", AsyncMock()),
            ):
                result = asyncio.run(
                    steam_history_page(SimpleNamespace(), 0, config, rotator)
                )

            self.assertEqual(result, payload)
            self.assertEqual(fetch_page.await_count, 2)
            first_call = fetch_page.await_args_list[0].kwargs
            second_call = fetch_page.await_args_list[1].kwargs
            self.assertIsNone(first_call["proxy"])
            self.assertEqual(second_call["proxy"], "http://127.0.0.1:8080")
            self.assertEqual(rotator.current, "http://127.0.0.1:8080")
            self.assertFalse(
                (config.cache_dir / f"{config.steam_id}.steam_rate_limit.json").exists()
            )

    def test_cooldown_starts_only_after_direct_and_all_proxies_get_429(self):
        with tempfile.TemporaryDirectory() as directory:
            proxy_file = Path(directory) / "proxies.txt"
            proxy_file.write_text(
                "127.0.0.1:8080\n127.0.0.1:8081\n",
                encoding="utf-8",
            )
            config = make_config(directory, proxy_file=str(proxy_file))
            rotator = ProxyRotator(load_proxies(config.proxy_file))
            fetch_page = AsyncMock(
                side_effect=[steam_http_error(), steam_http_error(), steam_http_error()]
            )
            with (
                patch("csfloat_sales_analyzer.fetch_raw_market_history_page", fetch_page),
                patch("csfloat_sales_analyzer.asyncio.sleep", AsyncMock()),
            ):
                with self.assertRaises(SteamRateLimited):
                    asyncio.run(
                        steam_history_page(SimpleNamespace(), 0, config, rotator)
                    )

            self.assertEqual(fetch_page.await_count, 3)
            proxies = [call.kwargs["proxy"] for call in fetch_page.await_args_list]
            self.assertEqual(
                proxies,
                [None, "http://127.0.0.1:8080", "http://127.0.0.1:8081"],
            )
            self.assertTrue(
                (config.cache_dir / f"{config.steam_id}.steam_rate_limit.json").is_file()
            )

    def test_proxy_rotation_is_capped_at_five_attempts(self):
        with tempfile.TemporaryDirectory() as directory:
            proxy_file = Path(directory) / "proxies.txt"
            proxy_file.write_text(
                "".join(f"127.0.0.1:{9000 + index}\n" for index in range(10)),
                encoding="utf-8",
            )
            config = make_config(directory, proxy_file=str(proxy_file))
            rotator = ProxyRotator(load_proxies(config.proxy_file))
            fetch_page = AsyncMock(
                side_effect=[
                    steam_http_error()
                    for _ in range(MAX_STEAM_PROXY_ATTEMPTS + 1)
                ]
            )
            with (
                patch("csfloat_sales_analyzer.fetch_raw_market_history_page", fetch_page),
                patch("csfloat_sales_analyzer.asyncio.sleep", AsyncMock()),
            ):
                with self.assertRaises(SteamRateLimited):
                    asyncio.run(
                        steam_history_page(SimpleNamespace(), 0, config, rotator)
                    )

            self.assertEqual(fetch_page.await_count, MAX_STEAM_PROXY_ATTEMPTS + 1)
            self.assertEqual(rotator.position, MAX_STEAM_PROXY_ATTEMPTS - 1)
            self.assertTrue(
                (config.cache_dir / f"{config.steam_id}.steam_rate_limit.json").is_file()
            )


class SteamThrottleTests(unittest.TestCase):
    def test_wallet_429_stops_before_history_request(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            client = SimpleNamespace(
                get_wallet_info=AsyncMock(side_effect=steam_http_error())
            )
            history = AsyncMock()
            with patch("csfloat_sales_analyzer.steam_history_page", history):
                with self.assertRaises(SteamRateLimited):
                    asyncio.run(fetch_steam_operations(client, config, dt(1), []))

            history.assert_not_awaited()
            self.assertTrue(
                (config.cache_dir / f"{config.steam_id}.steam_rate_limit.json").is_file()
            )

    def test_wallet_and_history_have_auto_trade_interval(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            client = SimpleNamespace(
                get_wallet_info=AsyncMock(return_value={"wallet_currency": 1})
            )
            history = AsyncMock(return_value={"rgEvents": [], "bMore": False})
            sleep = AsyncMock()
            with (
                patch("csfloat_sales_analyzer.steam_history_page", history),
                patch("csfloat_sales_analyzer.asyncio.sleep", sleep),
            ):
                operations = asyncio.run(
                    fetch_steam_operations(client, config, dt(1), [])
                )

            self.assertEqual(operations, [])
            self.assertEqual(history.await_count, 1)
            self.assertGreaterEqual(sleep.await_args.args[0], 3.0)
            self.assertLessEqual(sleep.await_args.args[0], 4.5)


def history_payload(start, count, base_time, total=100_000):
    events = []
    for index in range(count):
        events.append({
            "event_type": 3,
            "time_event": int(base_time.timestamp() * 1000),
            "listing": {
                "listingid": str(start + index),
                "asset": {"id": str(start + index), "appid": 730},
            },
            "description": {"appid": 730, "market_hash_name": "Item"},
            "purchase": {
                "received_amount": "90",
                "received_currencyid": "2001",
            },
        })
    return {"rgItems": events, "cTotal": total}


class SteamHistorySyncTests(unittest.TestCase):
    def test_unchanged_balance_skips_history(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            client = SimpleNamespace(
                get_wallet_info=AsyncMock(return_value={
                    "wallet_currency": 1,
                    "wallet_balance": 1000,
                    "wallet_delayed_balance": 0,
                })
            )
            state = {
                "synced_until": dt(12, 13).isoformat(),
                "history_start": dt(1).isoformat(),
                "wallet_balance": 1000,
                "wallet_delayed_balance": 0,
            }
            history = AsyncMock()
            with patch("csfloat_sales_analyzer.steam_history_page", history):
                operations = asyncio.run(
                    fetch_steam_operations(client, config, dt(1), [], state)
                )

            self.assertEqual(operations, [])
            history.assert_not_awaited()

    def test_initial_sync_is_page_capped_and_uses_reference_page_sizes(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            client = SimpleNamespace(
                get_wallet_info=AsyncMock(return_value={
                    "wallet_currency": 1,
                    "wallet_balance": 1000,
                    "wallet_delayed_balance": 0,
                })
            )
            base_time = dt(12, 13)

            async def fake_page(client, start, config, proxy_rotator=None, count=STEAM_PAGE_SIZE):
                return history_payload(start, count, base_time)

            history = AsyncMock(side_effect=fake_page)
            with (
                patch("csfloat_sales_analyzer.steam_history_page", history),
                patch("csfloat_sales_analyzer.asyncio.sleep", AsyncMock()),
            ):
                asyncio.run(fetch_steam_operations(client, config, dt(1), [], {}))

            self.assertEqual(history.await_count, STEAM_HISTORY_INITIAL_MAX_PAGES)
            counts = [call.kwargs["count"] for call in history.await_args_list]
            self.assertEqual(counts[0], STEAM_PAGE_SIZE)
            self.assertTrue(
                all(count == STEAM_FOLLOWUP_PAGE_SIZE for count in counts[1:])
            )
            for call in history.await_args_list:
                self.assertEqual(len(call.args), 3)
                self.assertNotIn("proxy_rotator", call.kwargs)

    def test_incremental_sync_is_page_capped(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            client = SimpleNamespace(
                get_wallet_info=AsyncMock(return_value={
                    "wallet_currency": 1,
                    "wallet_balance": 2000,
                    "wallet_delayed_balance": 0,
                })
            )
            state = {
                "synced_until": dt(12, 13).isoformat(),
                "history_start": dt(1).isoformat(),
                "wallet_balance": 1000,
                "wallet_delayed_balance": 0,
            }
            base_time = dt(12, 13)

            async def fake_page(client, start, config, proxy_rotator=None, count=STEAM_PAGE_SIZE):
                return history_payload(start, count, base_time)

            history = AsyncMock(side_effect=fake_page)
            with (
                patch("csfloat_sales_analyzer.steam_history_page", history),
                patch("csfloat_sales_analyzer.asyncio.sleep", AsyncMock()),
            ):
                asyncio.run(
                    fetch_steam_operations(client, config, dt(1), [], state)
                )

            self.assertEqual(history.await_count, STEAM_HISTORY_INCREMENTAL_MAX_PAGES)
            counts = [call.kwargs["count"] for call in history.await_args_list]
            self.assertEqual(counts[0], STEAM_PAGE_SIZE)
            self.assertTrue(
                all(count == STEAM_FOLLOWUP_PAGE_SIZE for count in counts[1:])
            )


class SteamRateLimitTests(unittest.TestCase):
    def test_429_is_persisted_and_blocks_wallet_and_history_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            error = aiohttp.ClientResponseError(
                request_info=SimpleNamespace(real_url="https://steamcommunity.com"),
                history=(),
                status=429,
                message="Too Many Requests",
                headers={"Retry-After": "60"},
            )
            fetch_page = AsyncMock(side_effect=error)
            with patch("csfloat_sales_analyzer.fetch_raw_market_history_page", fetch_page):
                with self.assertRaises(SteamRateLimited):
                    asyncio.run(steam_history_page(SimpleNamespace(), 0, config))

            self.assertEqual(fetch_page.await_count, 1)
            with self.assertRaises(SteamRateLimited):
                ensure_steam_rate_limit_expired(config)

            client = SimpleNamespace(get_wallet_info=AsyncMock())
            with self.assertRaises(SteamRateLimited):
                asyncio.run(fetch_steam_operations(client, config, dt(1), []))
            client.get_wallet_info.assert_not_awaited()

    def test_explicit_cooldown_is_saved_per_account(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            response = SimpleNamespace(headers={"Retry-After": "60"})
            set_steam_rate_limit(config, response)
            path = config.cache_dir / f"{config.steam_id}.steam_rate_limit.json"
            self.assertTrue(path.is_file())
            payload = json.loads(path.read_text(encoding="utf-8"))
            self.assertIn("until", payload)


class CacheTests(unittest.TestCase):
    def test_sales_and_purchases_round_trip_per_account(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(directory)
            cache = empty_account_cache(config.steam_id)
            cache["purchases"] = [
                operation("p1", "csfloat", "purchase", dt(9), 100, item_name="A")
            ]
            cache["sales"] = [
                operation("s1", "steam", "sale", dt(10), 120, item_name="A")
            ]
            mark_source_synced(cache, "steam", dt(1), dt(12, 13))
            save_account_cache(config, cache)

            self.assertEqual(
                account_cache_path(config).name,
                f"{STEAM_ID}.json",
            )
            loaded, available = load_account_cache(config, [])
            self.assertTrue(available)
            self.assertEqual(len(loaded["purchases"]), 1)
            self.assertEqual(len(loaded["sales"]), 1)
            self.assertEqual(loaded["sales"][0].operation_id, "s1")
            self.assertEqual(loaded["sales"][0].amount, Decimal("120"))
            self.assertEqual(
                loaded["sources"]["steam"]["synced_until"],
                dt(12, 13).isoformat(),
            )

    def test_incremental_merge_deduplicates_sales(self):
        cache = empty_account_cache(STEAM_ID)
        cache["purchases"] = [
            operation("p1", "csfloat", "purchase", dt(9), 100, item_name="A")
        ]
        cache["sales"] = [
            operation("s1", "steam", "sale", dt(10), 120, item_name="A")
        ]
        fetched = [
            operation("s1", "steam", "sale", dt(10), 121, item_name="A"),
            operation("s2", "steam", "sale", dt(11), 130, item_name="A"),
        ]
        merge_source_operations(cache, "steam", fetched)
        steam_operations = cache_operations(cache, "steam")
        self.assertEqual(len(steam_operations), 2)
        by_id = {operation.operation_id: operation for operation in steam_operations}
        self.assertEqual(by_id["s1"].amount, Decimal("121"))
        self.assertEqual(len(cache["purchases"]), 1)

    def test_fetch_start_uses_sync_overlap_and_backfills_older_history(self):
        cache = empty_account_cache(STEAM_ID)
        mark_source_synced(cache, "steam", dt(1), dt(12, 10))
        incremental = source_fetch_start(cache, "steam", dt(1), 30, dt(12, 13))
        self.assertEqual(incremental, dt(11, 10))

        older_desired = datetime(2025, 12, 1, tzinfo=TZ)
        backfill = source_fetch_start(cache, "steam", older_desired, 30, dt(12, 13))
        self.assertEqual(backfill, older_desired)


class TelegramTests(unittest.TestCase):
    def test_each_month_is_sent_as_a_separate_message(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(
                directory,
                telegram_bot_token="token",
                telegram_chat_id="12345",
            )
            october = build_month_report(dt(10), dt(11), True, [], [])
            november = build_month_report(dt(11), dt(12), True, [], [])
            reports = [(dt(10), october), (dt(11), november)]
            sender = AsyncMock()
            sleeper = AsyncMock()
            with (
                patch("csfloat_sales_analyzer.send_telegram_message", sender),
                patch("csfloat_sales_analyzer.asyncio.sleep", sleeper),
            ):
                errors = asyncio.run(send_telegram_reports(config, reports))

            self.assertEqual(errors, [])
            self.assertEqual(sender.await_count, 2)
            first_text = sender.await_args_list[0].args[2]
            second_text = sender.await_args_list[1].args[2]
            self.assertIn("Monthly report", first_text)
            self.assertIn("01.10.2026", first_text)
            self.assertIn("01.11.2026", second_text)
            self.assertEqual(
                sender.await_args_list[0].kwargs["parse_mode"], "HTML"
            )

    def test_telegram_report_respects_message_limit(self):
        sale = operation("s", "steam", "sale", dt(10), 120, item_name="A")
        report = build_month_report(
            dt(10), dt(11), True, [sale], match_operations([sale])
        )
        base = report["currencies"]["USD"]
        report["currencies"] = {f"C{index:03d}": base for index in range(200)}
        text = format_telegram_report(report)
        self.assertLessEqual(len(text), 4096)
        self.assertIn("Full details", text)


class IntegrationTests(unittest.TestCase):
    def test_second_run_uses_cached_sales_when_apis_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            config = make_config(
                directory,
                months=1,
                telegram_bot_token="token",
                telegram_chat_id="12345",
            )
            timestamp = datetime.now().astimezone() - timedelta(hours=2)
            purchase = operation(
                "p1", "csfloat", "purchase", timestamp - timedelta(hours=1),
                100, item_name="A",
            )
            sale = operation("s1", "steam", "sale", timestamp, 120, item_name="A")
            client = SimpleNamespace(
                session=SimpleNamespace(close=AsyncMock(), headers={})
            )
            telegram = AsyncMock(return_value=[])

            with (
                patch("csfloat_sales_analyzer.AnalyzerSteamClient", return_value=client),
                patch("csfloat_sales_analyzer.login_steam", new=AsyncMock()),
                patch(
                    "csfloat_sales_analyzer.fetch_csfloat_operations",
                    new=AsyncMock(return_value=[purchase]),
                ),
                patch(
                    "csfloat_sales_analyzer.fetch_steam_operations",
                    new=AsyncMock(return_value=[sale]),
                ),
                patch("csfloat_sales_analyzer.send_telegram_reports", telegram),
                patch("builtins.print"),
            ):
                paths = asyncio.run(run(config))

            self.assertEqual(len(paths), 2)
            self.assertTrue(account_cache_path(config).is_file())

            with (
                patch("csfloat_sales_analyzer.AnalyzerSteamClient", return_value=client),
                patch("csfloat_sales_analyzer.login_steam", new=AsyncMock()),
                patch(
                    "csfloat_sales_analyzer.fetch_csfloat_operations",
                    new=AsyncMock(side_effect=RuntimeError("CSFloat offline")),
                ),
                patch(
                    "csfloat_sales_analyzer.fetch_steam_operations",
                    new=AsyncMock(side_effect=RuntimeError("Steam offline")),
                ),
                patch("csfloat_sales_analyzer.send_telegram_reports", telegram),
                patch("builtins.print"),
            ):
                asyncio.run(run(config))

            cached, available = load_account_cache(config, [])
            self.assertTrue(available)
            self.assertEqual(len(cached["sales"]), 1)
            self.assertEqual(cached["sales"][0].operation_id, "s1")
            self.assertEqual(telegram.await_count, 2)
            cached_report = (config.output_dir / f"{timestamp:%Y-%m}.txt").read_text(
                encoding="utf-8"
            )
            self.assertIn("Прибыль: +20.00 USD", cached_report)
            self.assertIn("использован кэш", cached_report)


class ConfigTests(unittest.TestCase):
    def test_load_config_and_relative_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.json"
            path.write_text(json.dumps({
                "months": 4,
                "steam_id64": str(STEAM_ID),
                "steam_login": "login",
                "steam_password": "password",
                "shared_secret": "",
                "csfloat_api_key": "key",
            }), encoding="utf-8")
            config = load_config(path)
            self.assertEqual(config.months, 4)
            self.assertEqual(config.purchase_lookback_days, 365)
            self.assertEqual(config.cache_overlap_days, 30)
            self.assertEqual(config.output_dir, (Path(directory) / "reports").resolve())
            self.assertEqual(config.cache_dir, (Path(directory) / "cache").resolve())

    def test_telegram_requires_token_and_chat_id_together(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "telegram_chat_id"):
                make_config(directory, telegram_bot_token="token")

    def test_invalid_months_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.json"
            path.write_text(json.dumps({
                "months": 0,
                "steam_id64": str(STEAM_ID),
                "steam_login": "login",
                "steam_password": "password",
                "csfloat_api_key": "key",
            }), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "months"):
                load_config(path)


if __name__ == "__main__":
    unittest.main()
