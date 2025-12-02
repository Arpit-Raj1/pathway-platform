import pathway as pw
import logging
import datetime
from util.new_utils import safe_div, rsi, atr, ema, pct_change

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

def append_indicators(
    stream,
    duration_ms=int(datetime.timedelta(minutes=5).total_seconds() * 1000),
    hop_ms=int(datetime.timedelta(minutes=1).total_seconds() * 1000)
):
    stream = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=duration_ms
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,
        open=pw.reducers.argmin(pw.this.timestamp_ms, pw.this.open),
        high=pw.reducers.max(pw.this.high),
        low=pw.reducers.min(pw.this.low),
        close=pw.reducers.argmax(pw.this.timestamp_ms, pw.this.close),
        volume=pw.reducers.sum(pw.this.volume),
    )

    indicators_60 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(60 * duration_ms)
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,
        sma_60=pw.reducers.avg(pw.this.close)
    )

    indicators_20 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(20 * duration_ms)
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,
        sma_20=pw.reducers.avg(pw.this.close),
        count=pw.reducers.count(pw.this.close),
        sum_close=pw.reducers.sum(pw.this.close),
        sq_sum_close=pw.reducers.sum(pw.this.close * pw.this.close),
        pct_change=pct_change(pw.this.close),
        mean_pct_change=pw.reducers.avg(pct_change(pw.this.close)),
        sum_mean_pct=pw.reducers.sum(pct_change(pw.this.close)),
        sq_sum_pct_change=pw.reducers.sum(pct_change(pw.this.close) * pct_change(pw.this.close)),
        pct_count=pw.reducers.count(pw.this.close)
    ).with_columns(
        pw.this.ticker,
        pw.this.timestamp_ms,
        pw.this.sma_20,
        std_dev=((pw.this.sq_sum_close / pw.this.count) - (pw.this.sum_close / pw.this.count) ** 2) ** 0.5,
        pct_std_dev=((pw.this.sq_sum_pct_change / pw.this.pct_count) - (pw.this.sum_mean_pct / pw.this.pct_count) ** 2) ** 0.5,
    ).with_columns(
        zscore_ret20=((pw.this.pct_change - pw.this.mean_pct_change) / (pw.this.pct_std_dev + 1e-12))
    )

    window_14_config = pw.temporal.sliding(
        hop=hop_ms,
        duration=14 * duration_ms
    )

    indicators_14 = stream.windowby(
        pw.this.timestamp_ms,
        window=window_14_config,
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,
        rsi_14=rsi(pw.this.close) 
    )

    ema_12 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(12 * duration_ms)
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        ema_12=ema(pw.make_tuple(12, pw.this.close))
    )

    ema_26 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(26 * duration_ms)
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        ema_26=ema(pw.make_tuple(26, pw.this.close))
    )

    macd = ema_12.join(
        ema_26,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
    ).select(
        pw.left.ticker,
        pw.left.timestamp_ms,
        macd=(pw.left.ema_12 - pw.right.ema_26)
    )

    macd_and_signal = macd.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(9 * duration_ms)
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        macd=pw.reducers.argmax(pw.this.timestamp_ms, pw.this.macd),
        macd_signal=ema(pw.make_tuple(9, pw.this.macd)) 
    )


    indicators_joined = indicators_20.join(
        indicators_60,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms
    ).select(
        pw.left.ticker,
        pw.left.timestamp_ms,
        pw.left.sma_20,
        pw.left.std_dev,
        pw.right.sma_60
    )

    indicators_joined_part2 = indicators_joined.join(
        macd_and_signal,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms
    ).select(
        *indicators_joined,
        pw.right.macd,
        pw.right.macd_signal
    )

    merged_indicators = indicators_joined_part2.join(
        indicators_14,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms
    ).select(
        pw.left.ticker,
        pw.left.timestamp_ms,
        pw.left.sma_20,
        pw.left.std_dev,
        pw.left.sma_60,
        pw.right.rsi_14,
        pw.left.macd,
        pw.left.macd_signal
    )
    _, _, *merged_indicators_cols = merged_indicators

    result = stream.join(
        merged_indicators,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms
    ).select(
        *stream,
        *merged_indicators_cols,
        
        bb_upper=merged_indicators.sma_20 + (2 * merged_indicators.std_dev),
        bb_lower=merged_indicators.sma_20 - (2 * merged_indicators.std_dev),
        
        bb_width=safe_div(
            (merged_indicators.sma_20 + (2 * merged_indicators.std_dev)) - (merged_indicators.sma_20 - (2 * merged_indicators.std_dev)),
            merged_indicators.sma_20
        ),

        z_score_ret20=safe_div(
            pw.left.close - merged_indicators.sma_20, 
            merged_indicators.std_dev
        )
    )

    return result