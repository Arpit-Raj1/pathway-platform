# from datetime import datetime 
from dateutil import parser

def parse_datetime(dt_str):
    # dt_str = dt_str.replace(',', '.')
    # dt_obj = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S.%f")
    dt_obj = parser.parse(dt_str)
    return str(int(dt_obj.timestamp()))
