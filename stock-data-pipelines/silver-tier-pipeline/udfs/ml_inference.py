import pathway as pw
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

@pw.udf
def run_ml_inference(symbol: str, avg_price: float,  volume: float) -> int:
    """Run ML model inference on grouped stock data for each symbol"""
    logger.info(f"Running Model: symbol: {symbol} avg_price: {avg_price}")
    return 0
