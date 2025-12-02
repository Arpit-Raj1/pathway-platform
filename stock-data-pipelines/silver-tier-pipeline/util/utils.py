import pathway as pw

def safe_div(a, b):
    return pw.if_else(b == 0, 0, a / b)

class PCTAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, prev, val):
        self.prev = prev
        self.val = val

    @classmethod
    def from_row(cls, row):
        [val] = row
        return cls(val, val)

    def update(self, other):
        self.prev = self.val
        self.val = other.val
    
    def retract(self, other):
        pass
    
    def compute_result(self) -> float:
        return (self.val - self.prev) / self.prev

class RSIAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, prev, val, avg_gain, avg_loss, gain_count, loss_count):
        self.prev = prev
        self.val = val
        self.avg_gain = avg_gain
        self.avg_loss = avg_loss
        self.gain_count = gain_count
        self.loss_count = loss_count

    @classmethod
    def from_row(cls, row):
        [val] = row
        return cls(val, val, 0, 0, 0, 0)

    def update(self, other):
        if other.val > self.val:
            # print("HENNLOOOOOOOOOOOOOOOOOO: 1111111111")
            self.avg_gain = (self.gain_count * self.avg_gain + other.val - self.val) / (self.gain_count + 1)
            self.gain_count += 1
        elif other.val < self.val:
            # print("HENNLOOOOOOOOOOOOOOOOOO: 22222222222")
            self.avg_loss = (self.loss_count * self.avg_loss + self.val - other.val) / (self.loss_count + 1)
            self.loss_count += 1

        self.prev = self.val
        self.val = other.val

    def retract(self, other):
        if other.val > other.prev:
            self.avg_gain = (self.gain_count * self.avg_gain - (other.val - other.prev)) / (self.gain_count - 1)
            self.gain_count -= 1
        elif other.val < other.prev:
            self.avg_loss = (self.loss_count * self.avg_loss - (other.prev - other.val)) / (self.loss_count - 1)
            self.loss_count -= 1

    def compute_result(self) -> float:
        if self.avg_loss == 0:
            return 100

        return 100 - 100 / (1 + self.avg_gain / self.avg_loss)

class ATRAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, high, low, close, tr, atr, count):
        self.high = high
        self.low = low
        self.close = close
        self.tr = tr
        self.atr = atr
        self.count = count

    @classmethod
    def from_row(cls, row):
        [[high, low, close]] = row
        return cls(high, low, close, 0, 0, 0)

    def update(self, other):
        self.tr = max(
            other.high - other.low,
            abs(other.high - self.close),
            abs(other.low - self.close),
        )

        self.atr = (self.count * self.atr + self.tr) / (self.count + 1)
        self.count += 1

        self.high = other.high
        self.low = other.low
        self.close = other.close

    def retract(self, other):
        self.atr = (self.count * self.atr - other.tr) / (self.count - 1)
        self.count -= 1

    def compute_result(self) -> float:
        return self.atr

class EMAAccumulator(pw.BaseCustomAccumulator):
    def __init__(self, n, mult, val, ema):
        self.n = n
        self.mult = mult
        self.val = val
        self.ema = ema

    @classmethod
    def from_row(cls, row):
        [[n, val]] = row
        return cls(n, 2 / (n + 1), val, val)

    def update(self, other):
        self.ema = (1 - self.mult) * self.ema + self.mult * other.val

    def retract(self, other):
        pass

    def compute_result(self) -> float:
        return self.ema

pct_change = pw.reducers.udf_reducer(PCTAccumulator)
rsi = pw.reducers.udf_reducer(RSIAccumulator)
atr = pw.reducers.udf_reducer(ATRAccumulator)
ema = pw.reducers.udf_reducer(EMAAccumulator)
