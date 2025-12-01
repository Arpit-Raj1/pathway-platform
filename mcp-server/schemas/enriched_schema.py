import datetime
import pathway as pw

class EnrichedSchema(pw.Schema):
    ticker: str
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float

    sma: float
    vwap: float
    rsi: float
    atr: float
    macd: float
    macd_signal: float
    ml_prediction: float
