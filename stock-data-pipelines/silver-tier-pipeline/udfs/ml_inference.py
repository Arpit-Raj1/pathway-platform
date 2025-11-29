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

def append_indicators(stream, duration=datetime.timedelta(seconds=60), hop=datetime.timedelta(seconds=5)):
    stream = stream.with_columns(datetime=pw.this.datetime.dt.utc_from_timestamp(unit="s"))

    stream = stream.windowby(
        pw.this.datetime,
        window=pw.temporal.sliding(
            hop=hop,
            duration=duration
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        datetime=pw.this._pw_window_end,
        open=pw.reducers.earliest(pw.this.open),
        high=pw.reducers.max(pw.this.high),
        low=pw.reducers.min(pw.this.low),
        close=pw.reducers.latest(pw.this.close),
        volume=pw.reducers.avg(pw.this.volume),
    )

    inds1 = stream.windowby(
        pw.this.datetime,
        window=pw.temporal.sliding(
            hop=hop,
            duration=(14 * duration) # TODO ???
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        datetime=pw.this._pw_window_end,

        sma=pw.reducers.avg(pw.this.close),
        vwap=safe_div(pw.reducers.sum(pw.this.close * pw.this.volume), pw.reducers.sum(pw.this.volume)),
        rsi=rsi(pw.this.close),
        atr=atr(pw.make_tuple(pw.this.high, pw.this.low, pw.this.close)),
    )

    ema_12 = stream.windowby(
        pw.this.datetime,
        window=pw.temporal.sliding(
            hop=hop,
            duration=(12 * duration) # TODO ???
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        datetime=pw.this._pw_window_end,

        ema_12=ema(pw.make_tuple(12, pw.this.close))
    )

    ema_26 = stream.windowby(
        pw.this.datetime,
        window=pw.temporal.sliding(
            hop=hop,
            duration=(26 * duration) # TODO ???
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        datetime=pw.this._pw_window_end,

        ema_26=ema(pw.make_tuple(26, pw.this.close))
    )

    macd = ema_12.interval_join(
        ema_26,
        ema_12.datetime,
        ema_26.datetime,
        pw.temporal.interval(datetime.timedelta(), datetime.timedelta()),
        ema_12.ticker == ema_26.ticker
    ).select(
        ema_12.ticker,
        ema_12.datetime,

        macd=(ema_12.ema_12 - ema_26.ema_26)
    )

    macd_and_signal = macd.windowby(
        pw.this.datetime,
        window=pw.temporal.sliding(
            hop=hop,
            duration=(9 * duration) # TODO ???
        ),
        instance=pw.this.ticker
    ).reduce(
        ticker=pw.this._pw_instance,
        datetime=pw.this._pw_window_end,

        macd=pw.reducers.latest(pw.this.macd),
        macd_signal=ema(pw.make_tuple(9, pw.this.macd))
    )

    all_inds = inds1.interval_join(
        macd_and_signal,
        inds1.datetime,
        macd_and_signal.datetime,
        pw.temporal.interval(datetime.timedelta(), datetime.timedelta()),
        inds1.ticker == macd_and_signal.ticker
    ).select(
        *inds1,
        #macd_and_signal.macd,
        #macd_and_signal.macd_signal,
    )
    _, _, *all_inds_cols = all_inds

    return stream.interval_join(
        all_inds,
        stream.datetime,
        all_inds.datetime,
        pw.temporal.interval(datetime.timedelta(), datetime.timedelta()),
        stream.ticker == all_inds.ticker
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
    signal_map = {1: "BUY", 0: "HOLD", -1: "SELL"}
    # logger.info(f"Running Model: {signal_map[prediction]}")
    
    return prediction
