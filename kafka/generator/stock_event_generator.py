import random
from datetime import datetime, timedelta

# ─────────────────────────────────────────────
# Indian Stock Market Data Pools
# ─────────────────────────────────────────────

# Major Indian Indices and Stocks
stocks = [
    {"symbol": "RELIANCE", "name": "Reliance Industries Ltd", "sector": "Energy"},
    {"symbol": "TCS", "name": "Tata Consultancy Services Ltd", "sector": "IT"},
    {"symbol": "HDFCBANK", "name": "HDFC Bank Ltd", "sector": "Banking"},
    {"symbol": "ICICIBANK", "name": "ICICI Bank Ltd", "sector": "Banking"},
    # {"symbol": "INFY", "name": "Infosys Ltd", "sector": "IT"},
    # {"symbol": "HINDUNILVR", "name": "Hindustan Unilever Ltd", "sector": "FMCG"},
    # {"symbol": "ITC", "name": "ITC Ltd", "sector": "FMCG"},
    # {"symbol": "SBIN", "name": "State Bank of India", "sector": "Banking"},
    # {"symbol": "BHARTIARTL", "name": "Bharti Airtel Ltd", "sector": "Telecom"},
    # {"symbol": "KOTAKBANK", "name": "Kotak Mahindra Bank Ltd", "sector": "Banking"},
    # {"symbol": "LT", "name": "Larsen & Toubro Ltd", "sector": "Construction"},
    # {"symbol": "AXISBANK", "name": "Axis Bank Ltd", "sector": "Banking"},
    # {"symbol": "ASIANPAINT", "name": "Asian Paints Ltd", "sector": "Consumer Durables"},
    # {"symbol": "MARUTI", "name": "Maruti Suzuki India Ltd", "sector": "Automobile"},
    # {"symbol": "SUNPHARMA", "name": "Sun Pharmaceutical Industries Ltd", "sector": "Healthcare"},
    # {"symbol": "TITAN", "name": "Titan Company Ltd", "sector": "Consumer Durables"},
    # {"symbol": "BAJFINANCE", "name": "Bajaj Finance Ltd", "sector": "Finance"},
    # {"symbol": "WIPRO", "name": "Wipro Ltd", "sector": "IT"},
    # {"symbol": "ADANIENT", "name": "Adani Enterprises Ltd", "sector": "Metals & Mining"},
    # {"symbol": "NTPC", "name": "NTPC Ltd", "sector": "Energy"}
]

exchanges = ["NSE", "BSE"]
order_types = ["MARKET", "LIMIT", "SL", "SL-M"]
sides = ["BUY", "SELL"]

# ─────────────────────────────────────────────
# Main Generator Function
# ─────────────────────────────────────────────
def generate_stock_event() -> dict:
    stock = random.choice(stocks)
    side = random.choice(sides)
    
    # Generate event time
    now = datetime.now()
    
    # Simulate late data: 25% chance of event being 5-15 minutes late
    is_late = random.random() < 0.25
    if is_late:
        event_time = now - timedelta(minutes=random.randint(5, 15))
    else:
        event_time = now

    # Generate realistic Indian stock prices (INR)
    last_price = round(random.uniform(100.0, 5000.0), 2)
    
    # Variation for bid/ask
    spread = round(last_price * 0.0005, 2) # 0.05% spread
    
    return {
        "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S.%f"),
        "symbol": stock["symbol"],
        "company_name": stock["name"],
        "sector": stock["sector"],
        "exchange": random.choice(exchanges),
        "trade_details": {
            "side": side,
            "order_type": random.choice(order_types),
            "quantity": random.randint(1, 1000),
            "price": last_price,
            "currency": "INR"
        },
        "market_depth": {
            "bid_price": round(last_price - spread, 2),
            "ask_price": round(last_price + spread, 2),
            "bid_quantity": random.randint(100, 5000),
            "ask_quantity": random.randint(100, 5000)
        },
        "metadata": {
            "source": "Simulation",
            "is_outlier": random.random() < 0.01,
            "is_late": is_late
        }
    }
