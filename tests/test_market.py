import math
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

from bot.rest import bybit_rest as rest
from bot.strategy.realtime import StrategyRT


def candles(count=600):
    for i in range(count):
        price = 120 + 10 * math.sin(i / 15) + 2 * math.cos(i / 1.8) + i / 12
        yield {
            "closed_at": 1_700_000_000_000 + 60_000 * i,
            "high": price + 1,
            "low": price - 1,
            "open": price - 0.2,
            "close": price,
        }


def test_strategy_signals_and_duplicate_candles():
    """Señales con ADX > 23 al intercalar cierres repetidos y anteriores."""
    strategy = StrategyRT("BTCUSDT", "1m")
    signals = {"BUY": [], "SELL": []}
    for i, candle in enumerate(candles()):
        if signal := strategy.on_candle_close(candle):
            signals[signal["type"]].append(i)
        assert strategy.on_candle_close(candle) is None
        strategy.update_only({**candle, "closed_at": candle["closed_at"] - 1})
    assert signals == {
        "BUY": [
            *range(19, 24),
            *range(32, 35),
            *range(89, 94),
            *range(98, 104),
            *range(111, 115),
            *range(181, 184),
            *range(188, 195),
            *range(201, 205),
            *range(214, 216),
            *range(225, 227),
            *range(279, 286),
            *range(291, 296),
            *range(304, 307),
            *range(371, 377),
            *range(381, 387),
            *range(394, 397),
            *range(464, 467),
            *range(471, 478),
            *range(484, 488),
            *range(496, 499),
            *range(508, 510),
            *range(562, 569),
            *range(574, 579),
            *range(586, 589),
        ],
        "SELL": [
            *range(48, 54),
            *range(59, 64),
            *range(73, 75),
            *range(142, 144),
            *range(149, 155),
            *range(162, 165),
            *range(174, 176),
            *range(240, 246),
            *range(252, 256),
            *range(332, 336),
            *range(342, 347),
            356,
            *range(425, 427),
            *range(432, 438),
            *range(445, 448),
            457,
            *range(522, 528),
            *range(535, 539),
        ],
    }
    assert strategy.last_condition["ema_slow"] == 172.1385
    assert strategy.last_condition["adx"] == 45.83
    assert strategy.last_condition["lazybear"] == 0.1165
    assert strategy.regime["direction"] == "UP"


def test_warmup_skips_only_unused_intermediate_regimes():
    fast = StrategyRT("BTCUSDT", "15m")
    normal = StrategyRT("BTCUSDT", "15m")
    series = list(candles(201))
    for bar in series[:-2]:
        normal.update_only(bar)
        fast.update_only(bar, compute_regime=False)
    for bar in series[-2:]:
        assert normal.on_candle_close(bar) == fast.on_candle_close(bar)
        assert normal.last_condition == fast.last_condition
        assert normal.regime == fast.regime


def test_regime_matches_reference_at_warmup_and_rollover():
    """Valores del cálculo original al comenzar y al desplazar la ventana de 200 velas."""
    strategy = StrategyRT("BTCUSDT", "15m")
    series = list(candles(201))
    strategy.replay(series[:99])
    assert strategy.regime is None
    strategy.on_candle_close(series[99])
    assert strategy.regime == {
        "direction": "DOWN",
        "confidence": 1.0,
        "metrics": {
            "ratio_price_above_both": 0.4,
            "ratio_price_below_both": 0.37,
            "ratio_ema10_above_ema55": 0.55,
            "ratio_between_emas": 0.23,
            "lr_slope_norm": -0.000675,
            "ema55_slope_norm": 0.000076,
            "adx_mean": 36.48,
            "adx_up_ratio": 0.52,
            "atr_pct_mean": 0.0169,
            "hh_hl_score": -1,
            "window": 100,
        },
    }
    strategy.replay(series[100:])
    assert strategy.regime["direction"] == "UP"
    metrics = strategy.regime["metrics"]
    assert metrics["window"] == 200
    assert metrics["hh_hl_score"] == 3
    assert metrics["lr_slope_norm"] == 0.000366
    assert metrics["adx_mean"] == 39.3
    assert all(type(value) in (float, int) for value in metrics.values())


def test_regime_rounds_partial_window_ratios_like_python():
    strategy = StrategyRT("BTCUSDT", "1m")
    for price in [1.0] * 134 + [2.0] * 26:
        strategy.update_only({"high": price, "low": price, "close": price})
    metrics = strategy.regime["metrics"]
    # 26/160 da 0.1625. Redondear el escalar de NumPy daría 0.162.
    assert metrics["ratio_price_above_both"] == metrics["ratio_ema10_above_ema55"] == 0.163
    assert metrics["hh_hl_score"] == 0


def test_symmetric_prices_do_not_add_directional_points():
    strategy = StrategyRT("BTCUSDT", "1m")
    half = [100 + math.sin(i * 0.1) for i in range(55)]
    for price in half + half[::-1]:
        strategy.update_only({"high": price + 0.45, "low": price - 0.5, "close": price})
    assert strategy.regime["metrics"]["lr_slope_norm"] == 0.0
    assert strategy.regime["direction"] == "RANGE"
    assert strategy.regime["confidence"] == 1.0


@pytest.mark.parametrize(
    ("threshold", "towards", "direction", "confidence"),
    [
        (18.0, -math.inf, "TRANSITION", 0.5),
        (18.0, 18.0, "UP", 0.5),
        (22.0, 22.0, "UP", 0.5),
        (22.0, math.inf, "UP", 1.0),
    ],
)
def test_regime_uses_unrounded_adx_at_thresholds(threshold, towards, direction, confidence):
    strategy = StrategyRT("BTCUSDT", "1m")
    for i in range(100):
        price = 100 + i * 0.2
        strategy.update_only({"high": price + 1, "low": price - 1, "close": price}, compute_regime=False)
    # La media está a menos de un ulp del umbral aunque la métrica publicada parezca idéntica.
    strategy.adx_hist_long.clear()
    strategy.adx_hist_long.extend([math.nextafter(threshold, towards)] * 51 + [threshold] * 49)
    regime = strategy._analyze_regime()
    assert regime["metrics"]["adx_mean"] == threshold
    assert (regime["direction"], regime["confidence"]) == (direction, confidence)


@pytest.mark.parametrize(("interval", "days"), [("D", 1), ("W", 7), ("M", 29), ("60", 1 / 24)])
def test_end_is_inclusive_utc(interval, days):
    start = int(datetime(2024, 2, 1, tzinfo=UTC).timestamp() * 1000)
    assert rest.candle_end_ms(start, interval) == start + days * 86_400_000 - 1
    december = int(datetime(2025, 12, 1, tzinfo=UTC).timestamp() * 1000)
    assert rest.candle_end_ms(december, "M") == december + 31 * 86_400_000 - 1


def response(payload):
    manager = MagicMock()
    manager.__aenter__.return_value = MagicMock(json=AsyncMock(return_value=payload))
    return manager


async def test_sort_remove_active_and_malformed_candles():
    rows = [
        [180000, "2", "3", "1", "2"],
        [120000, "2", "3", "1", "2"],
        [60000, 1, 2, 0, 1],
        [60000, 1, "inf", 1, 1],
        [],
        {"t": "60000", "o": 3, "h": 4, "l": 1, "c": 2},
        [0, "2", "2", "1", "3"],
        [120000, "2", "3", "1", "2"],
        None,
    ]
    session = MagicMock()
    session.get.return_value = response({"retCode": 0, "result": {"list": rows}, "time": 180000})
    bars = await rest.fetch_ohlcv("linear", "btcusdt", "1", limit=3, testnet=True, session=session)
    session.get.assert_called_once_with(
        "https://api-testnet.bybit.com/v5/market/kline",
        params={"category": "linear", "symbol": "BTCUSDT", "interval": "1", "limit": "4"},
    )
    assert [bar["closed_at"] for bar in bars] == [119999, 179999]
    assert bars[0]["open"] == 3.0
    with pytest.raises(ValueError):
        await rest.fetch_ohlcv("spot", "BTCUSDT", "1", limit=1001)


async def test_public_price_retry_and_api_errors(monkeypatch):
    session = MagicMock()
    session.get.side_effect = [
        TimeoutError(),
        response({"retCode": 0, "result": {"list": [{"symbol": "BTCUSDT", "lastPrice": "32000.5"}]}}),
        response({"retCode": 10001, "result": {}}),
        response({"retCode": 0, "result": {"list": [{"symbol": "BTCUSDT", "lastPrice": "nan"}]}}),
    ]
    retry = AsyncMock()
    monkeypatch.setattr(rest.asyncio, "sleep", retry)
    assert await rest.fetch_last_price("spot", "BTCUSDT", session=session) == 32000.5
    retry.assert_awaited_once_with(0.5)
    assert await rest.fetch_instrument_info("spot", "BTCUSDT", session=session) is None
    assert await rest.fetch_last_price("spot", "BTCUSDT", session=session) is None
    assert all(call.args[0].startswith("https://api.bybit.com/") for call in session.get.call_args_list)


async def test_market_catalog_drops_only_unavailable_pairs(monkeypatch, caplog):
    from bot.app import App
    from bot.config import Config

    assert Config(market="inverse").symbols == ("BTCUSD", "ETHUSD")
    app = App(Config(symbols=("BTCUSDT", "UNLISTEDUSDT"), bybit_testnet=True))
    catalog = AsyncMock(side_effect=[{"BTCUSDT", "ETHUSDT"}, set(), {"OTHERUSDT"}])
    monkeypatch.setattr("bot.app.fetch_market_symbols", catalog)
    assert await app._market_symbols("spot") == ["BTCUSDT"]
    catalog.assert_awaited_once_with("spot", testnet=True, session=None)
    assert "UNLISTEDUSDT" in caplog.text
    assert await app._market_symbols("spot") == ["BTCUSDT", "UNLISTEDUSDT"]
    with pytest.raises(ValueError, match="SYMBOLS"):
        await app._market_symbols("linear")


def test_replay_preserves_lazybear_and_state_at_signal():
    bars = list(candles(97))
    full = StrategyRT("BTCUSDT", "1m", strict_entry_lb=True)
    replayed = StrategyRT("BTCUSDT", "1m", strict_entry_lb=True)
    for bar in bars[:89]:
        full.on_candle_close(bar)
    replayed.replay(bars[:89])
    assert full.last_condition == replayed.last_condition and full.regime == replayed.regime
    for bar in bars[89:]:
        assert full.on_candle_close(bar) == replayed.on_candle_close(bar)
        assert full.last_cond_long == replayed.last_cond_long


async def test_repair_after_disconnect_replays_only_missing_closes(monkeypatch):
    from bot.app import App
    from bot.config import Config

    app = App(Config(bybit_testnet=True))
    key = ("BTCUSDT", "1m")
    app.strategies[key] = strategy = StrategyRT(*key)
    bars = list(candles(105))
    strategy.replay(bars[:100])
    fetch = AsyncMock(side_effect=[[], bars[90:]])
    monkeypatch.setattr("bot.app.fetch_ohlcv", fetch)
    assert await app._recover_gap(*key, bars[100]["closed_at"])
    fetch.assert_not_awaited()
    assert not await app._recover_gap(*key, bars[-1]["closed_at"])
    assert strategy.last_closed_at == bars[99]["closed_at"]
    assert await app._recover_gap(*key, bars[-1]["closed_at"])
    assert fetch.await_args.kwargs["end_ms"] == bars[-2]["closed_at"]
    assert fetch.await_args.kwargs["testnet"]
    assert strategy.last_closed_at == bars[-2]["closed_at"]
    assert len(strategy.hist_close) == 104
    expected = StrategyRT(*key)
    expected.replay(bars[:-1])
    assert strategy.last_condition == expected.last_condition and strategy.regime == expected.regime


def test_month_boundary_roundtrip_utc():
    for m in (1, 2, 3, 12):
        start = int(datetime(2024, m, 1, tzinfo=UTC).timestamp() * 1000)
        assert rest.candle_start_ms(rest.candle_end_ms(start, "M"), "M") == start


def test_chandelier_period_does_not_change_trading_signals():
    baseline = StrategyRT("BTCUSDT", "1m")
    custom = StrategyRT("BTCUSDT", "1m", chandelier_period=5)
    for i, bar in enumerate(candles(170)):
        assert baseline.on_candle_close(bar) == custom.on_candle_close(bar)
        if i == 98:
            baseline.set_chandelier_period(5)
            assert baseline.chandelier_atr.value == pytest.approx(custom.chandelier_atr.value)
    assert baseline.atr.value == custom.atr.value
    assert custom.chandelier_atr.value != custom.atr.value
    custom.set_chandelier_period(14)
    assert custom.chandelier_atr is custom.atr


async def test_rate_limit_in_successful_http_response_obeys_server_reset(monkeypatch):
    session = MagicMock()
    limited = response({"retCode": 10006, "time": 10000})
    limited.__aenter__.return_value.headers = {"X-Bapi-Limit-Reset-Timestamp": "12600"}
    session.get.side_effect = [
        limited,
        response({"retCode": 0, "result": {"list": [{"symbol": "BTCUSDT", "lastPrice": "111"}]}}),
    ]
    retry = AsyncMock()
    monkeypatch.setattr(rest.asyncio, "sleep", retry)
    assert await rest.fetch_last_price("spot", "BTCUSDT", session=session) == 111
    assert retry.await_args.args[0] == pytest.approx(2.7)
    assert session.get.call_count == 2


async def test_repeated_public_rate_limits_are_bounded(monkeypatch):
    import aiohttp

    retry = AsyncMock()
    monkeypatch.setattr(rest.asyncio, "sleep", retry)
    session = MagicMock()
    session.get.side_effect = aiohttp.ClientResponseError(MagicMock(), (), status=429, headers={"Retry-After": "4"})
    assert not await rest.fetch_ohlcv("spot", "BTCUSDT", "1", session=session)
    assert [call.args[0] for call in retry.await_args_list] == [4, 4]
    assert session.get.call_count == 3
    retry.reset_mock()
    session.get.side_effect = aiohttp.ClientResponseError(MagicMock(), (), status=403)
    assert not await rest.fetch_ohlcv("spot", "BTCUSDT", "1", session=session)
    retry.assert_not_awaited()


async def test_failed_initial_history_is_restored_before_first_decision(monkeypatch):
    from bot.app import App
    from bot.config import Config

    app = App(Config())
    key = ("BTCUSDT", "1m")
    app.strategies[key] = strategy = StrategyRT(*key)
    bars = list(candles(90))
    fetch = AsyncMock(side_effect=[[], bars[:-1]])
    monkeypatch.setattr("bot.app.fetch_ohlcv", fetch)
    await app._warmup_one("spot", "BTCUSDT", "1", "1m")
    assert strategy.last_closed_at is None
    assert await app._recover_gap(*key, bars[-1]["closed_at"])
    assert fetch.await_args.kwargs["end_ms"] == bars[-2]["closed_at"]
    assert strategy.last_closed_at == bars[-2]["closed_at"]
    assert strategy.on_candle_close(bars[-1])["type"] == "BUY"
