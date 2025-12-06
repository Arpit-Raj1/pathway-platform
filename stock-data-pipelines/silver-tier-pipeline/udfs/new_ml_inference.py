import pathway as pw
import logging
import datetime

from util.utils import *

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

def append_indicators(
    stream,
    duration_ms=int(datetime.timedelta(minutes=5).total_seconds() * 1000),
    hop_ms=int(datetime.timedelta(minutes=1).total_seconds() * 1000),
):
    stream = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=duration_ms,
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        open=pw.reducers.argmin(pw.this.timestamp_ms, pw.this.open),
        high=pw.reducers.max(pw.this.high),
        low=pw.reducers.min(pw.this.low),
        close=pw.reducers.argmax(pw.this.timestamp_ms, pw.this.close),
        volume=pw.reducers.sum(pw.this.volume),
    )


    sma_20 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(20 * duration_ms)
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        close=pw.reducers.argmax(pw.this.timestamp_ms, pw.this.close),
        sma_20=pw.reducers.avg(pw.this.close),
        sma_sq_20=pw.reducers.avg(pw.this.close * pw.this.close),
    ).select(
        pw.this.ticker,
        pw.this.timestamp_ms,

        pw.this.sma_20,
        std_dev_20=((pw.this.sma_sq_20 - pw.this.sma_20 * pw.this.sma_20) ** 0.5),
        dist_sma_20=((pw.this.close - pw.this.sma_20) / (pw.this.sma_20 + 1e-6)),
    )
    _, _, *sma_20_cols = sma_20

    stream = stream.join(
        sma_20,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        *sma_20_cols,
    )


    pct_change_ = pct_change(stream, "close", hop_ms)

    zscore_ret_20 = pct_change_.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(20 * duration_ms),
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        pct_change=pw.reducers.argmax(pw.this.timestamp_ms, pw.this.pct_change),
        avg_pct_change=pw.reducers.avg(pw.this.pct_change),
        avg_sq_pct_change=pw.reducers.avg(pw.this.pct_change * pw.this.pct_change),
    ).with_columns(
        std_dev_pct_change=(pw.this.avg_sq_pct_change - pw.this.avg_pct_change * pw.this.avg_pct_change) ** 0.5
    ).select(
        pw.this.ticker,
        pw.this.timestamp_ms,

        zscore_ret_20=((pw.this.pct_change - pw.this.avg_pct_change) / (pw.this.std_dev_pct_change + 1e-12)),
    )

    stream = stream.join(
        zscore_ret_20,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.zscore_ret_20,
    )


    sma_60 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(60 * duration_ms),
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        sma_60=pw.reducers.avg(pw.this.close),
    )

    stream = stream.join(
        sma_60,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.sma_60,
    )


    rsi_14 = rsi(stream, "close", hop_ms, duration_ms)

    stream = stream.join(
        rsi_14,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.rsi,
    )


    ema_12 = ema(stream, "close", hop_ms, 12)
    ema_26 = ema(stream, "close", hop_ms, 26)

    macd = ema_12.join(
        ema_26,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        pw.left.ticker,
        pw.left.timestamp_ms,

        macd=(pw.left.ema - pw.right.ema),
    )

    stream = stream.join(
        macd,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.macd,
    )


    macd_signal = ema(macd, "macd", hop_ms, 9)

    stream = stream.join(
        macd_signal,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        macd_signal=pw.right.ema,
    )


    tr_ = tr(stream, hop_ms)

    atr_14 = tr_.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(14 * duration_ms),
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        atr_14=pw.reducers.avg(pw.this.tr),
    )

    atr_60 = tr_.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(60 * duration_ms),
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        atr_14=pw.reducers.avg(pw.this.tr),
    )

    atr_ratio = atr_14.join(
        atr_60,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        pw.left.ticker,
        pw.left.timestamp_ms,

        atr_ratio=(pw.left.atr_14 / (pw.right.atr_14 + 1e-6)),
    )

    stream = stream.join(
        atr_ratio,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.atr_ratio,
    )


    diff_close = diff(stream, "close", hop_ms, 1)

    signed_volume = stream.join(
        diff_close,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        pw.left.ticker,
        pw.left.timestamp_ms,

        signed_volume=pw.if_else(
            pw.right.diff_ > 0,
            pw.left.volume,
            pw.if_else(
                pw.right.diff_ < 0,
                -pw.left.volume,
                0,
            )
        ),
    )

    obv = signed_volume.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(5 * hop_ms),
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        obv=pw.reducers.sum(pw.this.signed_volume),
    )

    stream = stream.join(
        obv,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.obv,
    )


    obv_slope = diff(stream, "obv", hop_ms, 5)

    stream = stream.join(
        obv_slope,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        obv_slope=pw.right.diff_,
    )


    skew_20 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(20 * duration_ms),
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        skew_20=((20 / (19 * 18)) * pw.reducers.sum(
            ((pw.this.close - pw.this.sma_20) / (pw.this.std_dev_20 + 1e-12)) ** 3
        )),
    )

    stream = stream.join(
        skew_20,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.skew_20,
    )

    return stream
