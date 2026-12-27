how to use very.py
pip install ctrader-open-api

# Default = DRY RUN. Watch logs for 24h.
mkdir -p logs
python3 veritasium_auto.py

# After you trust it:
DRY_RUN=0 python3 veritasium_auto.py

SYMBOL=BTCUSD python3 veritasium_auto.py
