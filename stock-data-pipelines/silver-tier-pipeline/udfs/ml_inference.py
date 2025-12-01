import pathway as pw
import logging
import datetime
from util.utils import safe_div, rsi, atr, ema

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# TODO make separate functionalities, semantic (news) indicators for [hour|day|week|month]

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
        volume=pw.reducers.avg(pw.this.volume),
    )

    inds1 = stream.windowby(
        pw.this.timestamp_ms,
        window=pw.temporal.sliding(
            hop=hop_ms,
            duration=(14 * duration_ms)
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        timestamp_ms=pw.this._pw_window_end,

        sma=pw.reducers.avg(pw.this.close),
        vwap=safe_div(pw.reducers.sum(pw.this.close * pw.this.volume), pw.reducers.sum(pw.this.volume)),
        rsi=rsi(pw.this.close),
        atr=atr(pw.make_tuple(pw.this.high, pw.this.low, pw.this.close)),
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
        #left_exactly_once=True,
        #right_exactly_once=True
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

    all_inds = inds1.join(
        macd_and_signal,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        #left_exactly_once=True,
        #right_exactly_once=True
    ).select(
        *inds1,
        macd_and_signal.macd,
        macd_and_signal.macd_signal,
    )
    _, _, *all_inds_cols = all_inds

    return stream.join(
        all_inds,
        pw.left.ticker == pw.right.ticker,
        pw.left.timestamp_ms == pw.right.timestamp_ms,
        #left_exactly_once=True,
        #right_exactly_once=True
    ).select(
        *stream,
        *all_inds_cols,
    )

@pw.udf
def run_ml_inference(
    open,
    high,
    low,
    close,
    volume,

    sma,
    vwap,
    rsi,
    atr,
    macd,
    macd_signal
):
    """
    Simple multi-indicator trading strategy.

    Returns:
        1: Buy signal
        0: Hold/Neutral
        -1: Sell signal
    """

    # Calculate price position relative to SMA
    price_above_sma = close > sma
    sma_distance = (close - sma) / sma if sma != 0 else 0

    # Check VWAP position
    price_above_vwap = close > vwap

    # RSI conditions (oversold < 30, overbought > 70)
    rsi_oversold = rsi < 30
    rsi_overbought = rsi > 70
    rsi_neutral = 40 <= rsi <= 60

    # Volatility check using ATR
    avg_price = (high + low) / 2
    high_volatility = (atr / avg_price > 0.02) if avg_price != 0 else False

    # Buy signal conditions
    buy_conditions = (
        price_above_sma and
        price_above_vwap and
        rsi_oversold and
        abs(sma_distance) < 0.05  # Not too far from SMA
    )

    # Sell signal conditions
    sell_conditions = (
        not price_above_sma and
        not price_above_vwap and
        rsi_overbought
    )

    # Additional buy: strong momentum with neutral RSI
    momentum_buy = (
        price_above_sma and
        price_above_vwap and
        rsi_neutral and
        sma_distance > 0.01
    )

    # Avoid trading in high volatility
    if high_volatility and not (buy_conditions or sell_conditions):
        prediction = 0
    elif buy_conditions or momentum_buy:
        prediction = 1
    elif sell_conditions:
        prediction = -1
    else:
        prediction = 0
    
    # Log the prediction
    #signal_map = {1: "BUY", 0: "HOLD", -1: "SELL"}
    #logger.info(f"Running Model: {signal_map[prediction]}")
    
    return prediction
