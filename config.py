import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://sports_stats:sports_stats@localhost:5432/sports_stats",
)

ESPN_BASE_SITE = "https://site.api.espn.com/apis/site/v2/sports/football/nfl"
ESPN_BASE_CORE = "https://sports.core.api.espn.com/v2/sports/football/leagues/nfl"

# Seasons to backfill on initial load (inclusive)
DEFAULT_START_YEAR = 2024
DEFAULT_END_YEAR = 2024

# Rate-limit delay between API calls (seconds)
API_DELAY = 0.25
