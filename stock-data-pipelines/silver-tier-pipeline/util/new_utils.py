import pathway as pw

def safe_div(a, b):
    return pw.if_else(b == 0, 0, a / b)

class PCTAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, prev, crr):
        self.prev = prev
        self.crr = crr

    @classmethod
    def from_row(cls, row):
        [val] = row
        return cls(val)

    def update(self, other):
        self.prev = self.crr
        self.crr = self.other
    
    def compute_result(self) -> float:
        return (self.crr - self.prev) / self.prev

class RSIAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, prev, avg_gain, avg_loss, gain_count, loss_count):
        self.prev = prev
        self.avg_gain = avg_gain
        self.avg_loss = avg_loss
        self.gain_count = gain_count
        self.loss_count = loss_count

    @classmethod
    def from_row(cls, row):
        [val] = row
        return cls(val, 0, 0, 0, 0)

    def update(self, other):
        if other.prev > self.prev:
            self.avg_gain = (self.gain_count * self.avg_gain + other.prev - self.prev) / (self.gain_count + 1)
            self.gain_count += 1
        elif other.prev < self.prev:
            self.avg_loss = (self.loss_count * self.avg_loss + self.prev - other.prev) / (self.loss_count + 1)
            self.loss_count += 1

        self.prev = other.prev

    def compute_result(self) -> float:
        if self.avg_loss == 0:
            return 100

        return 100 - 100 / (1 + self.avg_gain / self.avg_loss)

class ATRAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, high, low, close, prev_close, atr, count):
        self.high = high
        self.low = low
        self.close = close
        self.prev_close = prev_close
        self.atr = atr
        self.count = count

    @classmethod
    def from_row(cls, row):
        [[high, low, close]] = row
        return cls(high, low, close, 0, 0, 0)

    def update(self, other):
        self.prev_close = self.close

        self.high = other.high
        self.low = other.low
        self.close = other.close

        tr = max(
            self.high - self.low,
            abs(self.high - self.prev_close),
            abs(self.low - self.prev_close),
        )

        self.atr = (self.count * self.atr + tr) / (self.count + 1)
        self.count += 1

    def compute_result(self) -> float:
        return self.atr

class EMAAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, mult, val, ema):
        self.mult = mult
        self.val = val
        self.ema = ema

    @classmethod
    def from_row(cls, row):
        [[n, val]] = row
        mult = 2 / (n + 1)
        return cls(mult, val, 0)

    def update(self, other):
        self.ema = (1 - self.mult) * self.ema + self.mult * other.val

    def compute_result(self) -> float:
        return self.ema

rsi = pw.reducers.udf_reducer(RSIAccumulator)
atr = pw.reducers.udf_reducer(ATRAccumulator)
ema = pw.reducers.udf_reducer(EMAAccumulator)
pct_change = pw.reducers.udf_reducer(PCTAccumulator)
