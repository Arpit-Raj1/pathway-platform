from typing import Optional
import pathway as pw

class StockSchema(pw.Schema):
    ticker: str
    datetime: int
    open: float
    high: float
    low: float
    close: float
    volume: int
