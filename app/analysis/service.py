from datetime import UTC, datetime
from decimal import (
    ROUND_HALF_EVEN,
    ROUND_HALF_UP,
    Context,
    Decimal,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    localcontext,
)
from typing import TYPE_CHECKING

from app.analysis.mathematical_core import mathematical_core_snapshot
from app.config.settings import get_settings
from app.domain.analysis import (
    CausalReturnIntervalSnapshot,
    CausalStateSnapshot,
    CausalTrendSnapshot,
    IndicatorSnapshot,
    MultiTimeframeAnalysis,
    TimeframeAnalysis,
)
from app.domain.market import Candle, MarketSnapshot, SwapTickerV2
from app.indicators import (
    adx,
    atr,
    causal_log_trend,
    causal_return_interval,
    causal_state_estimate,
    ema,
    macd,
    rsi,
    swap_vwap_v2,
    volume_ratio,
    vwap,
)
from app.market.quality.candles import (
    BAR_SECONDS,
    _utc_time,
    candle_closed_at,
    inspect_candles_at,
)
from app.regime import classify_regime
from app.structure import analyze_structure

if TYPE_CHECKING:
    from app.market.service import MarketDataService

D = Decimal
SWAP_VWAP_VERSION_SUFFIX = "+swap-vwap-v2"


def _version_for_ticker(version: str, ticker) -> str:
    if type(ticker) is not SwapTickerV2:
        if version.endswith(SWAP_VWAP_VERSION_SUFFIX):
            raise ValueError("swap VWAP version requires SwapTickerV2")
        return version
    if version.endswith(SWAP_VWAP_VERSION_SUFFIX):
        return version
    if len(version) + len(SWAP_VWAP_VERSION_SUFFIX) > 64:
        raise ValueError("swap VWAP version exceeds analysis version limit")
    return version + SWAP_VWAP_VERSION_SUFFIX


def _q(value: Decimal | None, places: str = "0.00000001") -> Decimal | None:
    return None if value is None else value.quantize(D(places), rounding=ROUND_HALF_UP)


def _volatility(atr_pct: Decimal | None) -> str:
    if atr_pct is None:
        return "normal"
    if atr_pct < D("0.20"):
        return "low"
    if atr_pct < D("1.00"):
        return "normal"
    if atr_pct < D("2.50"):
        return "high"
    return "extreme"


def analyze_timeframe(
    timeframe: str,
    candles: list[Candle],
    quality,
    *,
    swap_vwap_v2_enabled: bool = False,
) -> TimeframeAnalysis:
    confirmed = [c for c in candles if c.confirmed]
    if len(confirmed) < 30:
        raise ValueError(f"{timeframe} requires at least 30 confirmed candles")
    closes = [c.close for c in confirmed]
    e20, e50, e200 = ema(closes, 20), ema(closes, 50), ema(closes, 200)
    atr14 = atr(confirmed, 14)
    atr_pct = (
        None
        if atr14 is None or confirmed[-1].close <= 0
        else atr14 / confirmed[-1].close * D("100")
    )
    macd_value, macd_signal, macd_hist = macd(closes)
    trend = causal_log_trend(closes)
    state = causal_state_estimate(closes)
    return_interval = causal_return_interval(closes)
    computed_vwap = (
        swap_vwap_v2(confirmed, 20) if swap_vwap_v2_enabled else vwap(confirmed, 20)
    )
    if swap_vwap_v2_enabled and computed_vwap is None:
        raise ValueError("swap_vwap_v2_history_incomplete")
    indicators = IndicatorSnapshot(
        ema20=_q(e20),
        ema50=_q(e50),
        ema200=_q(e200),
        atr14=_q(atr14),
        atr_pct=_q(atr_pct),
        rsi14=_q(rsi(closes, 14)),
        macd=_q(macd_value),
        macd_signal=_q(macd_signal),
        macd_histogram=_q(macd_hist),
        adx14=_q(adx(confirmed, 14)),
        vwap=_q(computed_vwap),
        volume_ratio20=_q(volume_ratio(confirmed, 20)),
        causal_trend=(
            CausalTrendSnapshot(
                window=trend.window,
                log_velocity_per_bar=_q(trend.log_velocity_per_bar, "0.000000000001"),
                log_acceleration_per_bar2=_q(
                    trend.log_acceleration_per_bar2, "0.000000000001"
                ),
                log_return_rms_per_bar=_q(
                    trend.log_return_rms_per_bar, "0.000000000001"
                ),
                velocity_to_volatility=_q(trend.velocity_to_volatility),
                acceleration_to_volatility=_q(trend.acceleration_to_volatility),
                fit_r2=_q(trend.fit_r2),
                residual_std=_q(trend.residual_std, "0.000000000001"),
                confidence=_q(trend.confidence),
                direction=trend.direction,
            )
            if trend is not None
            else None
        ),
        causal_state=(
            CausalStateSnapshot(
                window=state.window,
                log_velocity_per_bar=_q(state.log_velocity_per_bar, "0.000000000001"),
                log_acceleration_per_bar2=_q(
                    state.log_acceleration_per_bar2, "0.000000000001"
                ),
                velocity_std=_q(state.velocity_std, "0.000000000001"),
                acceleration_std=_q(state.acceleration_std, "0.000000000001"),
                velocity_z=_q(state.velocity_z),
                acceleration_z=_q(state.acceleration_z),
                innovation_z=_q(state.innovation_z),
                shock_score=_q(state.shock_score),
                confidence=_q(state.confidence),
                direction=state.direction,
                outlier_count=state.outlier_count,
            )
            if state is not None
            else None
        ),
        return_interval=(
            CausalReturnIntervalSnapshot(
                horizon_bars=return_interval.horizon_bars,
                confidence_level=_q(return_interval.confidence_level),
                predicted_log_return=_q(
                    return_interval.predicted_log_return,
                    "0.000000000001",
                ),
                lower_log_return=_q(
                    return_interval.lower_log_return,
                    "0.000000000001",
                ),
                upper_log_return=_q(
                    return_interval.upper_log_return,
                    "0.000000000001",
                ),
                half_width=_q(return_interval.half_width, "0.000000000001"),
                calibration_size=return_interval.calibration_size,
                coverage_sample_size=return_interval.coverage_sample_size,
                empirical_coverage=_q(return_interval.empirical_coverage),
                direction=(
                    "rising"
                    if _q(
                        return_interval.lower_log_return,
                        "0.000000000001",
                    )
                    > 0
                    else (
                        "falling"
                        if _q(
                            return_interval.upper_log_return,
                            "0.000000000001",
                        )
                        < 0
                        else "uncertain"
                    )
                ),
            )
            if return_interval is not None
            else None
        ),
    )
    structure = analyze_structure(confirmed, e20, e50, e200)
    evidence: list[str] = []
    counter: list[str] = []
    if structure.trend in {"strong_bullish", "bullish"}:
        evidence.append("EMA trend supports long bias")
    elif structure.trend in {"strong_bearish", "bearish"}:
        evidence.append("EMA trend supports short bias")
    if structure.bos:
        evidence.append(f"confirmed close is beyond latest swing: BOS {structure.bos}")
    if indicators.macd_histogram is not None:
        (evidence if indicators.macd_histogram > 0 else counter).append(
            "MACD histogram is positive"
            if indicators.macd_histogram > 0
            else "MACD histogram is negative"
        )
    if indicators.rsi14 is not None and indicators.rsi14 >= D("70"):
        counter.append("RSI is overbought")
    if indicators.rsi14 is not None and indicators.rsi14 <= D("30"):
        counter.append("RSI is oversold")
    if indicators.volume_ratio20 is not None and indicators.volume_ratio20 < D("0.8"):
        counter.append("latest volume is below its 20-candle baseline")
    if indicators.causal_trend is not None:
        derivative = indicators.causal_trend
        if derivative.confidence >= D("0.35"):
            evidence.append(
                "causal log-price derivative is "
                f"{derivative.direction} with confidence {derivative.confidence}"
            )
        elif derivative.fit_r2 < D("0.35"):
            counter.append("causal derivative fit is noise-dominated")
    if indicators.causal_state is not None:
        state_view = indicators.causal_state
        if state_view.shock_score >= D("0.65"):
            counter.append("robust state filter detects endpoint instability")
        elif state_view.confidence >= D("0.35"):
            evidence.append(
                "robust causal state is "
                f"{state_view.direction} with confidence {state_view.confidence}"
            )
    if (
        indicators.return_interval is not None
        and indicators.return_interval.direction == "uncertain"
    ):
        counter.append("causal return interval crosses zero")

    if structure.trend in {"strong_bullish", "bullish"} and structure.choch != "down":
        bias = "long"
    elif structure.trend in {"strong_bearish", "bearish"} and structure.choch != "up":
        bias = "short"
    else:
        bias = "neutral"
    issue_strings = [f"{issue.severity}:{issue.code}" for issue in quality.issues]
    return TimeframeAnalysis(
        timeframe=timeframe,
        candle_count=len(confirmed),
        last_closed_at=candle_closed_at(confirmed[-1], timeframe),
        close=confirmed[-1].close,
        data_quality_ok=quality.ok,
        data_quality_issues=issue_strings,
        indicators=indicators,
        structure=structure,
        volatility=_volatility(atr_pct),
        directional_bias=bias,
        evidence=evidence,
        counter_evidence=counter,
    )


class AnalysisService:
    def __init__(self, market_service: "MarketDataService | None" = None) -> None:
        if not market_service:
            from app.market.service import MarketDataService

            market_service = MarketDataService()
        self.market_service = market_service

    async def analyze(
        self, symbol: str, candle_limit: int = 250
    ) -> MultiTimeframeAnalysis:
        snapshot = await self.market_service.snapshot(symbol, candle_limit)
        return self.analyze_snapshot(snapshot)

    def analyze_snapshot(self, snapshot: MarketSnapshot) -> MultiTimeframeAnalysis:
        swap_volume = type(snapshot.ticker) is SwapTickerV2

        def calculate():
            views = {
                bar: analyze_timeframe(
                    bar,
                    snapshot.candles[bar],
                    snapshot.quality[bar],
                    swap_vwap_v2_enabled=swap_volume,
                )
                for bar in snapshot.candles
            }
            return _combine_analysis(
                snapshot,
                views,
                snapshot.quality,
                evaluated_at=datetime.now(UTC),
                version=_version_for_ticker(
                    get_settings().app_version, snapshot.ticker
                ),
            )

        if swap_volume:
            with localcontext(
                Context(
                    prec=100,
                    rounding=ROUND_HALF_EVEN,
                    traps=[InvalidOperation, DivisionByZero, Overflow],
                )
            ):
                return calculate()
        return calculate()


def _combine_analysis(snapshot, views, quality, *, evaluated_at, version):
    mathematical_core = mathematical_core_snapshot(views)
    blockers: list[str] = []
    for bar, report in quality.items():
        if not report.ok:
            blockers.append(f"{bar}_data_quality")
    ordered = [
        views[bar].directional_bias for bar in ("4H", "1H", "15m", "5m") if bar in views
    ]
    long_count, short_count = ordered.count("long"), ordered.count("short")
    if long_count >= 3 and ordered[:2] == ["long", "long"]:
        overall, score = "long", long_count * 25
    elif short_count >= 3 and ordered[:2] == ["short", "short"]:
        overall, score = "short", short_count * 25
    else:
        overall, score = "neutral", max(long_count, short_count) * 25
        blockers.append("multi_timeframe_not_aligned")
    if mathematical_core.status == "unstable":
        blockers.append("mathematical_core_regime_instability")
    elif (overall == "long" and mathematical_core.status == "short") or (
        overall == "short" and mathematical_core.status == "long"
    ):
        blockers.append("mathematical_core_opposes_alignment")
    return MultiTimeframeAnalysis(
        symbol=snapshot.symbol,
        instrument_id=snapshot.instrument_id,
        price=snapshot.ticker.last,
        regime=classify_regime(views),
        overall_bias=overall,
        alignment_score=score,
        trade_ready=not blockers and overall != "neutral",
        blockers=sorted(set(blockers)),
        timeframe_analyses=views,
        mathematical_core=mathematical_core,
        generated_at=evaluated_at,
        version=version,
    )


def analyze_snapshot_at(
    snapshot: MarketSnapshot, *, evaluated_at: datetime, version: str
) -> MultiTimeframeAnalysis:
    """Recompute descriptive analysis with explicit clocks, version and quality.

    No service/client construction, wall clock or settings access occurs here.
    This is not a complete source-authenticity or trade-qualification gate; the
    caller must separately validate the bounded snapshot's other components.
    """
    if type(snapshot) is not MarketSnapshot:
        raise ValueError("an exact MarketSnapshot is required")
    evaluated = _utc_time(evaluated_at)
    received = _utc_time(snapshot.received_at)
    if received > evaluated:
        raise ValueError("snapshot was captured after evaluation")
    if (
        type(version) is not str
        or not 1 <= len(version) <= 64
        or version.strip() != version
    ):
        raise ValueError(
            "an explicit nonempty version of at most 64 characters is required"
        )
    if type(snapshot.candles) is not dict or set(snapshot.candles) != set(BAR_SECONDS):
        raise ValueError("exactly four supported candle timeframes are required")
    if (
        type(snapshot.ticker.last) is not Decimal
        or not snapshot.ticker.last.is_finite()
        or snapshot.ticker.last <= 0
    ):
        raise ValueError("snapshot price must be a positive finite Decimal")
    views = {}
    quality = {}
    context = Context(
        prec=100,
        rounding=ROUND_HALF_EVEN,
        traps=[InvalidOperation, DivisionByZero, Overflow],
    )
    with localcontext(context):
        swap_volume = type(snapshot.ticker) is SwapTickerV2
        for bar in ("4H", "1H", "15m", "5m"):
            rows = snapshot.candles[bar]
            report = inspect_candles_at(rows, bar, current_time=evaluated)
            unsafe = [
                issue.code
                for issue in report.issues
                if issue.code not in {"STALE_CANDLE", "UNCONFIRMED_CANDLE"}
            ]
            if unsafe:
                raise ValueError(f"{bar}: {','.join(unsafe)}")
            normalized = []
            for row in rows:
                copied = row.model_copy(update={"timestamp": _utc_time(row.timestamp)})
                if copied.confirmed and candle_closed_at(copied, bar) > received:
                    raise ValueError(f"{bar}: confirmed candle closed after capture")
                normalized.append(copied)
            quality[bar] = report
            views[bar] = analyze_timeframe(
                bar, normalized, report, swap_vwap_v2_enabled=swap_volume
            )
        return _combine_analysis(
            snapshot,
            views,
            quality,
            evaluated_at=evaluated,
            version=_version_for_ticker(version, snapshot.ticker),
        )
