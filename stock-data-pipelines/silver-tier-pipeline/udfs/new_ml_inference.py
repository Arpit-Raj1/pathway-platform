import pathway as pw
import logging
import datetime

from util.utils import rsi, ema, pct_change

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

        sma_20=pw.reducers.avg(pw.this.close),
        sma_sq_20=pw.reducers.avg(pw.this.close * pw.this.close),
    ).select(
        pw.this.ticker,
        pw.this.timestamp_ms,

        pw.this.sma_20,
        std_dev_20=((pw.this.sma_sq_20 - pw.this.sma_20 * pw.this.sma_20) ** 0.5),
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


    pct_change_ = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(2 * hop_ms),
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        pct_change=pct_change(pw.this.close),
    )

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


    rsi_14 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(14 * duration_ms)
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        rsi_14=rsi(pw.this.close),
    )

    stream = stream.join(
        rsi_14,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        pw.right.rsi_14,
    )


    macd = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(2 * hop_ms)
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        macd=(ema(pw.make_tuple(12, pw.this.close)) - ema(pw.make_tuple(26, pw.this.close))),
    )

    macd_and_signal = macd.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(9 * duration_ms)
        ),
        instance=pw.this.ticker,
        behavior=pw.temporal.exactly_once_behavior(),
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        macd=pw.reducers.argmax(pw.this.timestamp_ms, pw.this.macd),
        macd_signal=ema(pw.make_tuple(9, pw.this.macd)),
    )
    _, _, *macd_and_signal_cols = macd_and_signal

    stream = stream.join(
        macd_and_signal,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        left_exactly_once=True,
        right_exactly_once=True,
    ).select(
        *stream,
        *macd_and_signal_cols,
    )

    return stream
