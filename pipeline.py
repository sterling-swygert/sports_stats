"""
NFL Sports Stats – Incremental ETL Pipeline
=============================================

Extracts data from ESPN public APIs and loads it into PostgreSQL.
Designed to be run ad-hoc; each run only fetches **new or updated** records:

* New teams / updated team metadata
* New players / updated player metadata
* New roster entries per season
* New games and their player-level stats
* Records track ``created_at`` / ``updated_at`` timestamps automatically

Usage:
    python pipeline.py                       # default: 2024 season
    python pipeline.py --start-year 2022 --end-year 2024
    python pipeline.py --teams 1 23          # subset of teams
    python pipeline.py --refresh-rosters     # force roster re-pull
    python pipeline.py --refresh-players     # force player metadata update
"""

import argparse
import logging
import re
import sys
from datetime import datetime, timezone

from sqlalchemy.dialects.postgresql import insert as pg_insert

from config import DEFAULT_END_YEAR, DEFAULT_START_YEAR
from espn_client import ESPNClient
from models import (
    Game,
    GameParticipant,
    Player,
    PlayerGameStats,
    RosterEntry,
    SessionLocal,
    Team,
    TeamSeason,
    create_tables,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


# ======================================================================
# Helpers
# ======================================================================

def _now():
    return datetime.now(timezone.utc)


def _upsert(session, model, constraint_name: str, values: dict):
    """PostgreSQL upsert (INSERT … ON CONFLICT … DO UPDATE)."""
    stmt = pg_insert(model.__table__).values(**values)
    update_cols = {
        k: v for k, v in values.items()
        if k not in _pk_columns(model)
    }
    update_cols["updated_at"] = _now()
    stmt = stmt.on_conflict_do_update(
        constraint_name=constraint_name,
        set_=update_cols,
    )
    session.execute(stmt)


def _pk_columns(model):
    """Return set of PK column names for a model."""
    return {c.name for c in model.__table__.primary_key.columns}


def _extract_id_from_ref(ref: str) -> int | None:
    """Pull the trailing numeric ID from an ESPN $ref URL."""
    m = re.search(r"/(\d+)\?", ref)
    if not m:
        m = re.search(r"/(\d+)$", ref)
    return int(m.group(1)) if m else None


# ======================================================================
# Pipeline stages
# ======================================================================

class Pipeline:
    def __init__(
        self,
        client: ESPNClient,
        start_year: int,
        end_year: int,
        team_ids: list[int] | None = None,
        refresh_rosters: bool = False,
        refresh_players: bool = False,
    ):
        self.client = client
        self.start_year = start_year
        self.end_year = end_year
        self.team_ids = team_ids
        self.refresh_rosters = refresh_rosters
        self.refresh_players = refresh_players

    # ------------------------------------------------------------------
    # 1. Teams
    # ------------------------------------------------------------------

    def sync_teams(self, session):
        """Discover teams for each season year and upsert metadata."""
        logger.info("=== Syncing teams ===")
        seen_team_ids: set[int] = set()

        for year in range(self.start_year, self.end_year + 1):
            refs = self.client.get_teams_for_season(year)
            for ref_item in refs:
                tid = _extract_id_from_ref(ref_item.get("$ref", ""))
                if tid is None:
                    continue
                if self.team_ids and tid not in self.team_ids:
                    continue
                seen_team_ids.add(tid)

                # Fetch detailed team data (site API gives richer metadata)
                if session.get(Team, tid) and tid in seen_team_ids:
                    # Already synced in this run for another year
                    pass

                data = self.client.get_team(tid)
                if not data:
                    continue
                logo_url = None
                logos = data.get("logos", [])
                if logos:
                    logo_url = logos[0].get("href")

                values = dict(
                    id=tid,
                    uid=data.get("uid"),
                    slug=data.get("slug"),
                    location=data.get("location"),
                    name=data.get("name"),
                    nickname=data.get("nickname"),
                    abbreviation=data.get("abbreviation"),
                    display_name=data.get("displayName"),
                    short_display_name=data.get("shortDisplayName"),
                    color=data.get("color"),
                    alternate_color=data.get("alternateColor"),
                    is_active=data.get("isActive"),
                    logo_url=logo_url,
                    created_at=_now(),
                    updated_at=_now(),
                )
                stmt = pg_insert(Team.__table__).values(**values)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["id"],
                    set_={k: v for k, v in values.items() if k != "created_at"},
                )
                session.execute(stmt)

                # Team-season record
                ts_data = self.client.get_team_season(year, tid)
                venue = ts_data.get("venue", {})
                addr = venue.get("address", {})
                ts_values = dict(
                    team_id=tid,
                    season_year=year,
                    venue_id=venue.get("id"),
                    venue_name=venue.get("fullName"),
                    venue_city=addr.get("city"),
                    venue_state=addr.get("state"),
                    created_at=_now(),
                    updated_at=_now(),
                )
                ts_stmt = pg_insert(TeamSeason.__table__).values(**ts_values)
                ts_stmt = ts_stmt.on_conflict_do_update(
                    constraint="uq_team_season",
                    set_={k: v for k, v in ts_values.items() if k != "created_at"},
                )
                session.execute(ts_stmt)

            session.commit()
            logger.info("  Year %d – %d teams synced", year, len(refs))

        return seen_team_ids

    # ------------------------------------------------------------------
    # 2. Rosters & Players
    # ------------------------------------------------------------------

    def sync_rosters(self, session, team_ids: set[int]):
        """Pull current roster for each team; upsert players + roster entries."""
        logger.info("=== Syncing rosters & players ===")

        for tid in sorted(team_ids):
            data = self.client.get_roster(tid)
            if not data:
                continue

            season_info = data.get("season", {})
            season_year = season_info.get("year", self.end_year)

            # Check if we already have roster entries for this team+season
            if not self.refresh_rosters:
                existing = (
                    session.query(RosterEntry)
                    .filter_by(team_id=tid, season_year=season_year)
                    .first()
                )
                if existing:
                    logger.info("  Team %d season %d roster exists, skipping", tid, season_year)
                    continue

            athlete_groups = data.get("athletes", [])
            count = 0
            for group in athlete_groups:
                roster_group = group.get("position", "unknown")
                for athlete in group.get("items", []):
                    self._upsert_player(session, athlete)
                    self._upsert_roster_entry(
                        session, athlete, tid, season_year, roster_group
                    )
                    count += 1
            session.commit()
            logger.info("  Team %d – %d roster entries", tid, count)

    def _upsert_player(self, session, athlete: dict):
        pid = int(athlete["id"])
        if not self.refresh_players and session.get(Player, pid):
            return

        bp = athlete.get("birthPlace", {})
        college = athlete.get("college", {})
        pos = athlete.get("position", {})
        exp = athlete.get("experience", {})
        status = athlete.get("status", {})
        headshot = athlete.get("headshot", {})

        values = dict(
            id=pid,
            uid=athlete.get("uid"),
            guid=athlete.get("guid"),
            first_name=athlete.get("firstName"),
            last_name=athlete.get("lastName"),
            full_name=athlete.get("fullName"),
            display_name=athlete.get("displayName"),
            short_name=athlete.get("shortName"),
            weight=athlete.get("weight"),
            height=athlete.get("height"),
            age=athlete.get("age"),
            date_of_birth=athlete.get("dateOfBirth"),
            birth_city=bp.get("city"),
            birth_state=bp.get("state"),
            birth_country=bp.get("country"),
            college_id=college.get("id"),
            college_name=college.get("name"),
            experience_years=exp.get("years"),
            jersey=athlete.get("jersey"),
            position_id=pos.get("id"),
            position_name=pos.get("displayName"),
            position_abbreviation=pos.get("abbreviation"),
            status_id=status.get("id"),
            status_name=status.get("name"),
            headshot_url=headshot.get("href") if isinstance(headshot, dict) else None,
            created_at=_now(),
            updated_at=_now(),
        )
        stmt = pg_insert(Player.__table__).values(**values)
        stmt = stmt.on_conflict_do_update(
            index_elements=["id"],
            set_={k: v for k, v in values.items() if k != "created_at"},
        )
        session.execute(stmt)

    def _upsert_roster_entry(
        self, session, athlete: dict, team_id: int, season_year: int, roster_group: str
    ):
        pid = int(athlete["id"])
        pos = athlete.get("position", {})
        status = athlete.get("status", {})

        values = dict(
            player_id=pid,
            team_id=team_id,
            season_year=season_year,
            jersey=athlete.get("jersey"),
            position_id=pos.get("id"),
            position_name=pos.get("displayName"),
            position_abbreviation=pos.get("abbreviation"),
            status_id=status.get("id"),
            status_name=status.get("name"),
            roster_group=roster_group,
            created_at=_now(),
            updated_at=_now(),
        )
        stmt = pg_insert(RosterEntry.__table__).values(**values)
        stmt = stmt.on_conflict_do_update(
            constraint="uq_roster_entry",
            set_={k: v for k, v in values.items() if k != "created_at"},
        )
        session.execute(stmt)

    # ------------------------------------------------------------------
    # 3. Games & Stats
    # ------------------------------------------------------------------

    def sync_games(self, session, team_ids: set[int]):
        """For each team/season, discover events, upsert game + stats."""
        logger.info("=== Syncing games & player stats ===")

        for year in range(self.start_year, self.end_year + 1):
            for tid in sorted(team_ids):
                event_refs = self.client.get_team_events(year, tid)
                logger.info(
                    "  Team %d season %d – %d events found",
                    tid, year, len(event_refs),
                )
                for ref_item in event_refs:
                    eid = _extract_id_from_ref(ref_item.get("$ref", ""))
                    if eid is None:
                        continue
                    self._sync_single_game(session, eid, tid)
                session.commit()

    def _sync_single_game(self, session, event_id: int, team_id: int):
        """Upsert one game and its player stats for the given team side."""
        # Check if stats already loaded for this game+team
        existing_stats = (
            session.query(PlayerGameStats)
            .filter_by(game_id=event_id, team_id=team_id)
            .first()
        )
        if existing_stats:
            return  # already loaded

        event_data = self.client.get_event(event_id)
        if not event_data:
            return

        # Skip preseason games – ESPN doesn't publish player stats for them
        info = self.client.get_event_season_info(event_data)
        season_type = info.get("seasonType", {})
        season_type_id = season_type.get("type") or season_type.get("id")
        if str(season_type_id) == "1":
            logger.debug(
                "    Skipping preseason event %d", event_id
            )
            return

        # --- Game record ---
        existing_game = session.get(Game, event_id)
        if not existing_game:
            self._upsert_game(session, event_id, event_data, info)

        # --- Competitors (game_participants) ---
        comps = []
        if event_data.get("competitions"):
            comps = event_data["competitions"][0].get("competitors", [])
        for comp in comps:
            comp_tid = int(comp.get("id", 0))
            # Ensure the opponent team exists in the teams table
            if not session.get(Team, comp_tid):
                opp_data = self.client.get_team(comp_tid)
                if opp_data:
                    opp_logo = None
                    opp_logos = opp_data.get("logos", [])
                    if opp_logos:
                        opp_logo = opp_logos[0].get("href")
                    opp_values = dict(
                        id=comp_tid,
                        uid=opp_data.get("uid"),
                        slug=opp_data.get("slug"),
                        location=opp_data.get("location"),
                        name=opp_data.get("name"),
                        nickname=opp_data.get("nickname"),
                        abbreviation=opp_data.get("abbreviation"),
                        display_name=opp_data.get("displayName"),
                        short_display_name=opp_data.get("shortDisplayName"),
                        color=opp_data.get("color"),
                        alternate_color=opp_data.get("alternateColor"),
                        is_active=opp_data.get("isActive"),
                        logo_url=opp_logo,
                        created_at=_now(),
                        updated_at=_now(),
                    )
                    opp_stmt = pg_insert(Team.__table__).values(**opp_values)
                    opp_stmt = opp_stmt.on_conflict_do_update(
                        index_elements=["id"],
                        set_={k: v for k, v in opp_values.items() if k != "created_at"},
                    )
                    session.execute(opp_stmt)
                    session.flush()

            score_data = self.client.get_competitor_score(event_id, comp_tid)
            gp_values = dict(
                game_id=event_id,
                team_id=comp_tid,
                home_away=comp.get("homeAway"),
                score=int(score_data.get("value", 0)) if score_data.get("value") is not None else None,
                winner=comp.get("winner"),
                order=comp.get("order"),
                created_at=_now(),
                updated_at=_now(),
            )
            stmt = pg_insert(GameParticipant.__table__).values(**gp_values)
            stmt = stmt.on_conflict_do_update(
                constraint="uq_game_participant",
                set_={k: v for k, v in gp_values.items() if k != "created_at"},
            )
            session.execute(stmt)

        # --- Player stats for *this* team ---
        roster_entries = self.client.get_game_roster(event_id, team_id)
        stat_count = 0
        for entry in roster_entries:
            pid = entry.get("playerId")
            if not pid:
                continue
            did_not_play = entry.get("didNotPlay", False)
            if did_not_play:
                continue

            # Ensure the player exists in the players table (stub if needed)
            if not session.get(Player, pid):
                stub_values = dict(
                    id=pid,
                    display_name=entry.get("displayName"),
                    jersey=entry.get("jersey"),
                    created_at=_now(),
                    updated_at=_now(),
                )
                stub_stmt = pg_insert(Player.__table__).values(**stub_values)
                stub_stmt = stub_stmt.on_conflict_do_nothing(index_elements=["id"])
                session.execute(stub_stmt)
                session.flush()

            stats_data = self.client.get_player_game_stats(
                event_id, team_id, pid
            )
            if not stats_data:
                continue

            splits = stats_data.get("splits", {})
            for cat in splits.get("categories", []):
                cat_name = cat.get("name", "unknown")
                for stat in cat.get("stats", []):
                    sname = stat.get("name")
                    if sname is None:
                        continue
                    values = dict(
                        player_id=pid,
                        game_id=event_id,
                        team_id=team_id,
                        category=cat_name,
                        stat_name=sname,
                        stat_value=stat.get("value"),
                        display_value=stat.get("displayValue"),
                        created_at=_now(),
                        updated_at=_now(),
                    )
                    stmt = pg_insert(PlayerGameStats.__table__).values(**values)
                    stmt = stmt.on_conflict_do_update(
                        constraint="uq_player_game_stat",
                        set_={k: v for k, v in values.items() if k != "created_at"},
                    )
                    session.execute(stmt)
                    stat_count += 1

        logger.info(
            "    Event %d team %d – %d stat rows",
            event_id, team_id, stat_count,
        )

    def _upsert_game(self, session, event_id: int, event_data: dict, info: dict | None = None):
        """Insert or update the games table from event data."""
        # Resolve season / week metadata (reuse if already fetched)
        if info is None:
            info = self.client.get_event_season_info(event_data)
        season = info.get("season", {})
        season_type = info.get("seasonType", {})
        week = info.get("week", {})

        venue_data = {}
        if event_data.get("venues"):
            venue_data = event_data["venues"][0]
        venue_addr = venue_data.get("address", {})

        attendance = None
        if event_data.get("competitions"):
            attendance = event_data["competitions"][0].get("attendance")
        neutral_site = None
        if event_data.get("competitions"):
            neutral_site = event_data["competitions"][0].get("neutralSite")

        # Determine if game is completed via status ref
        completed = False
        if event_data.get("competitions"):
            status_ref = (event_data["competitions"][0].get("status") or {}).get("$ref")
            if status_ref:
                status_data = self.client._resolve_ref(status_ref)
                stype = status_data.get("type", {})
                completed = stype.get("completed", False)

        game_date = None
        if event_data.get("date"):
            try:
                game_date = datetime.fromisoformat(
                    event_data["date"].replace("Z", "+00:00")
                )
            except ValueError:
                pass

        values = dict(
            id=event_id,
            uid=event_data.get("uid"),
            name=event_data.get("name"),
            short_name=event_data.get("shortName"),
            date=game_date,
            season_year=season.get("year"),
            season_type_id=season_type.get("type") or season_type.get("id"),
            season_type_name=season_type.get("name"),
            week_number=week.get("number"),
            week_text=week.get("text"),
            venue_id=venue_data.get("id"),
            venue_name=venue_data.get("fullName"),
            venue_city=venue_addr.get("city"),
            venue_state=venue_addr.get("state"),
            attendance=attendance,
            neutral_site=neutral_site,
            completed=completed,
            created_at=_now(),
            updated_at=_now(),
        )
        stmt = pg_insert(Game.__table__).values(**values)
        stmt = stmt.on_conflict_do_update(
            index_elements=["id"],
            set_={k: v for k, v in values.items() if k != "created_at"},
        )
        session.execute(stmt)

    # ------------------------------------------------------------------
    # Orchestrator
    # ------------------------------------------------------------------

    def run(self):
        """Execute the full pipeline."""
        logger.info(
            "Pipeline start – seasons %d→%d, teams=%s",
            self.start_year,
            self.end_year,
            self.team_ids or "all",
        )
        create_tables()
        session = SessionLocal()
        try:
            team_ids = self.sync_teams(session)
            self.sync_rosters(session, team_ids)
            self.sync_games(session, team_ids)
            session.commit()
            logger.info("Pipeline complete ✓")
        except Exception:
            session.rollback()
            logger.exception("Pipeline failed")
            raise
        finally:
            session.close()


# ======================================================================
# CLI
# ======================================================================

def main():
    parser = argparse.ArgumentParser(
        description="NFL Sports Stats – ESPN → PostgreSQL incremental pipeline"
    )
    parser.add_argument(
        "--start-year",
        type=int,
        default=DEFAULT_START_YEAR,
        help="First NFL season year to sync (default: %(default)s)",
    )
    parser.add_argument(
        "--end-year",
        type=int,
        default=DEFAULT_END_YEAR,
        help="Last NFL season year to sync (default: %(default)s)",
    )
    parser.add_argument(
        "--teams",
        type=int,
        nargs="*",
        default=None,
        help="Subset of ESPN team IDs to sync (default: all 32)",
    )
    parser.add_argument(
        "--refresh-rosters",
        action="store_true",
        help="Force re-pull of roster data even if already present",
    )
    parser.add_argument(
        "--refresh-players",
        action="store_true",
        help="Force re-pull of player metadata even if already present",
    )
    args = parser.parse_args()

    client = ESPNClient()
    pipeline = Pipeline(
        client=client,
        start_year=args.start_year,
        end_year=args.end_year,
        team_ids=args.teams,
        refresh_rosters=args.refresh_rosters,
        refresh_players=args.refresh_players,
    )
    pipeline.run()


if __name__ == "__main__":
    main()
