import sys
import os

# 🟢 BULLETPROOF IMPORT PATHING
# Tells Python to look one folder up to find 'utils'
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utils.db_utils import run_combined_events_fix

# 🟢 CONSOLIDATED: this used to carry its own copy of the combined-events linking
# logic (SUB_EVENT_whitelist, normalize(), fix_combined_events()). That logic now
# lives in utils/db_utils.py as run_combined_events_fix() — shared with
# scrapers/WorldAthleticsResults.py so the two can no longer drift apart.

if __name__ == "__main__":
    run_combined_events_fix()
