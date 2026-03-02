# NFL Sports Stats Pipeline

Incremental ETL pipeline that extracts NFL data from ESPN's public APIs and loads it into PostgreSQL.

## Data Model

| Table | Description |
|---|---|
| `teams` | Core team identity (name, abbreviation, colors, logo) |
| `team_seasons` | Per-year team snapshot (venue, season year) |
| `players` | Player biographical metadata (height, weight, DOB, college, position) |
| `roster_entries` | Player ↔ team ↔ season mapping with jersey, position, status |
| `games` | Game metadata (date, venue, season/week, attendance, completion status) |
| `game_participants` | Team-level game data (home/away, score, winner) |
| `player_game_stats` | Per-player per-game stats across 10 categories (passing, rushing, receiving, defense, kicking, punting, returning, scoring, defensive interceptions, general) |

Every table includes `created_at` and `updated_at` timestamps to track when records were first pulled and last refreshed by the pipeline.

## Setup

```bash
# Create virtual environment & install deps
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Start PostgreSQL and create the database
sudo service postgresql start
sudo -u postgres psql -c "CREATE USER sports_stats WITH PASSWORD 'sports_stats';"
sudo -u postgres psql -c "CREATE DATABASE sports_stats OWNER sports_stats;"
```

Override the connection string via the `DATABASE_URL` environment variable if needed.

## Usage

```bash
# Default: sync 2024 season, all 32 teams
python pipeline.py

# Specific year range
python pipeline.py --start-year 2022 --end-year 2024

# Subset of teams (ESPN team IDs)
python pipeline.py --teams 1 23 12

# Force re-pull of rosters and player metadata
python pipeline.py --refresh-rosters --refresh-players
```

## Incremental Behavior

Each run is safe to re-execute:

- **Teams**: upserted on every run; new teams discovered automatically
- **Rosters/Players**: skipped if roster entries already exist for that team+season (use `--refresh-rosters` to override)
- **Player metadata**: skipped if the player record exists (use `--refresh-players` to override)
- **Games**: skipped if player stats already exist for that game+team combination
- **New games**: automatically picked up on re-run as ESPN adds events

## Project Structure

```
config.py          – DB URL, ESPN base URLs, defaults
models.py          – SQLAlchemy ORM models & table creation
espn_client.py     – Rate-limited ESPN API client
pipeline.py        – Incremental ETL orchestrator & CLI
requirements.txt   – Python dependencies
```
