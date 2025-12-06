import datetime
import pathway as pw

class EnrichedSchema(pw.Schema):
    ticker: str
    action: str 
    buy_confidence: float
    price: float
    ta_score: float
    timestamp: float
