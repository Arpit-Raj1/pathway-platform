import pathway as pw

def diff(stream, col_name, hop_ms, n):
    buf = stream.buffer(pw.this.timestamp_ms, n * hop_ms)

    l_col = getattr(buf, col_name)
    r_col = getattr(stream, col_name)

    return buf.interval_join(
        stream,
        pw.left.timestamp_ms,
        pw.right.timestamp_ms,
        pw.temporal.interval(
            n * hop_ms - hop_ms / 2,
            n * hop_ms + hop_ms / 2
        ), # some leeway for inexact hop timings
        pw.left.ticker == pw.right.ticker,
        behavior=pw.temporal.common_behavior(cutoff=0),
    ).select(
        pw.right.ticker,
        pw.right.timestamp_ms,

        diff_=(r_col - l_col),
    )
    
def pct_change(stream, col_name, hop_ms):
    buf = stream.buffer(pw.this.timestamp_ms, hop_ms)

    l_col = getattr(buf, col_name)
    r_col = getattr(stream, col_name)

    return buf.interval_join(
        stream,
        pw.left.timestamp_ms,
        pw.right.timestamp_ms,
        pw.temporal.interval(hop_ms / 2, hop_ms + hop_ms / 2),
        pw.left.ticker == pw.right.ticker,
        behavior=pw.temporal.common_behavior(cutoff=0),
    ).select(
        pw.right.ticker,
        pw.right.timestamp_ms,

        pct_change=((r_col - l_col) / l_col),
    )

def rsi(stream, col_name, hop_ms, duration_ms):
    diff_ = diff(stream, col_name, hop_ms, 1)

    return diff_.windowby(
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

        avg_gain=pw.reducers.avg(pw.if_else(
            pw.this.diff_ < 0,
            0,
            pw.this.diff_,
        )),
        avg_loss=pw.reducers.avg(pw.if_else(
            pw.this.diff_ > 0,
            0,
            -pw.this.diff_,
        ))
    ).select(
        pw.this.ticker,
        pw.this.timestamp_ms,

        rsi=pw.if_else(
            pw.this.avg_loss == 0,
            100,
            100 - 100 / (1 + pw.this.avg_gain / pw.this.avg_loss),
        )
    )

def ema(stream, col_name, hop_ms, n):
    mult = 2 / (n + 1)

    bufs = []

    accum_1_minus_mult = 1
    for i in range(n):
        bufs.append(stream.buffer(pw.this.timestamp_ms, i * hop_ms))
        col = getattr(bufs[-1], col_name)
        bufs[-1] = bufs[-1].select(
            pw.this.ticker,
            pw.this.timestamp_ms,

            ema=((1 if i == n - 1 else mult) * accum_1_minus_mult * col),
        )
        accum_1_minus_mult *= (1 - mult)

    for i in range(1, n):
        bufs[0] = bufs[i].interval_join(
            bufs[0],
            pw.left.timestamp_ms,
            pw.right.timestamp_ms,
            pw.temporal.interval(i * hop_ms - hop_ms / 2, i * hop_ms + hop_ms / 2),
            pw.left.ticker == pw.right.ticker,
            behavior=pw.temporal.common_behavior(cutoff=0),
        ).select(
            pw.right.ticker,
            pw.right.timestamp_ms,
    
            ema=(pw.left.ema + pw.right.ema),
        )

    return bufs[0]

def tr(stream, hop_ms):
    buf = stream.buffer(pw.this.timestamp_ms, hop_ms)

    stream = buf.interval_join(
        stream,
        pw.left.timestamp_ms,
        pw.right.timestamp_ms,
        pw.temporal.interval(hop_ms / 2, hop_ms + hop_ms / 2),
        pw.left.ticker == pw.right.ticker,
        behavior=pw.temporal.common_behavior(cutoff=0),
    ).select(
        *stream,
        prev_close=pw.left.close,
    )

    def typedMax(*args) -> float:
        return max(args)

    def typedAbs(x) -> float:
        return abs(x)

    return stream.select(
        pw.this.ticker,
        pw.this.timestamp_ms,

        tr=pw.apply(
            typedMax,
            pw.this.high - pw.this.low,
            pw.apply(typedAbs, pw.this.high - pw.this.prev_close),
            pw.apply(typedAbs, pw.this.low - pw.this.prev_close),
        ),
    )
