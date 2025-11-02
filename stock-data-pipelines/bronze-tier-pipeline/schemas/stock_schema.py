from typing import Optional
import pathway as pw

class StockSchema(pw.Schema):
    s: str
    p: float
    v: float
    t: int
    c: Optional[str]

