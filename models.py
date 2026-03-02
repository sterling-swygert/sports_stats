"""SQLAlchemy ORM models for the NFL sports-stats database."""

from datetime import datetime, timezone

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
    create_engine,
)
from sqlalchemy.orm import declarative_base, relationship, sessionmaker

from config import DATABASE_URL

Base = declarative_base()


# ---------------------------------------------------------------------------
# Helper mixin – every table gets created_at / updated_at for audit
# ---------------------------------------------------------------------------
class TimestampMixin:
    """Adds pipeline-audit timestamps to every record."""

    created_at = Column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )
    updated_at = Column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
        nullable=False,
    )


# ---------------------------------------------------------------------------
# Teams
# ---------------------------------------------------------------------------
class Team(TimestampMixin, Base):
    """Core team identity – changes rarely."""

    __tablename__ = "teams"

    id = Column(Integer, primary_key=True, doc="ESPN team id")
    uid = Column(String(64), nullable=True)
    slug = Column(String(128), nullable=True)
    location = Column(String(128), nullable=True)
    name = Column(String(128), nullable=True)
    nickname = Column(String(128), nullable=True)
    abbreviation = Column(String(10), nullable=True)
    display_name = Column(String(256), nullable=True)
    short_display_name = Column(String(128), nullable=True)
    color = Column(String(16), nullable=True)
    alternate_color = Column(String(16), nullable=True)
    is_active = Column(Boolean, nullable=True)
    logo_url = Column(Text, nullable=True)

    # relationships
    team_seasons = relationship("TeamSeason", back_populates="team")
    roster_entries = relationship("RosterEntry", back_populates="team")
    game_participants = relationship("GameParticipant", back_populates="team")


# ---------------------------------------------------------------------------
# Team ↔ Season (yearly metadata snapshot)
# ---------------------------------------------------------------------------
class TeamSeason(TimestampMixin, Base):
    """Per-year snapshot of a team – venue, division, conference, etc."""

    __tablename__ = "team_seasons"
    __table_args__ = (
        UniqueConstraint("team_id", "season_year", name="uq_team_season"),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    team_id = Column(Integer, ForeignKey("teams.id"), nullable=False)
    season_year = Column(Integer, nullable=False)
    venue_id = Column(Integer, nullable=True)
    venue_name = Column(String(256), nullable=True)
    venue_city = Column(String(128), nullable=True)
    venue_state = Column(String(64), nullable=True)

    team = relationship("Team", back_populates="team_seasons")


# ---------------------------------------------------------------------------
# Players
# ---------------------------------------------------------------------------
class Player(TimestampMixin, Base):
    """Player biographical / demographic metadata."""

    __tablename__ = "players"

    id = Column(Integer, primary_key=True, doc="ESPN athlete id")
    uid = Column(String(64), nullable=True)
    guid = Column(String(128), nullable=True)
    first_name = Column(String(128), nullable=True)
    last_name = Column(String(128), nullable=True)
    full_name = Column(String(256), nullable=True)
    display_name = Column(String(256), nullable=True)
    short_name = Column(String(128), nullable=True)
    weight = Column(Float, nullable=True)
    height = Column(Float, nullable=True)
    age = Column(Integer, nullable=True)
    date_of_birth = Column(String(64), nullable=True)
    birth_city = Column(String(128), nullable=True)
    birth_state = Column(String(64), nullable=True)
    birth_country = Column(String(64), nullable=True)
    college_id = Column(Integer, nullable=True)
    college_name = Column(String(128), nullable=True)
    experience_years = Column(Integer, nullable=True)
    jersey = Column(String(10), nullable=True)
    position_id = Column(Integer, nullable=True)
    position_name = Column(String(64), nullable=True)
    position_abbreviation = Column(String(10), nullable=True)
    status_id = Column(String(16), nullable=True)
    status_name = Column(String(64), nullable=True)
    headshot_url = Column(Text, nullable=True)

    # relationships
    roster_entries = relationship("RosterEntry", back_populates="player")
    game_stats = relationship("PlayerGameStats", back_populates="player")


# ---------------------------------------------------------------------------
# Roster entries (player ↔ team ↔ season)
# ---------------------------------------------------------------------------
class RosterEntry(TimestampMixin, Base):
    """Links a player to a team for a given season."""

    __tablename__ = "roster_entries"
    __table_args__ = (
        UniqueConstraint(
            "player_id", "team_id", "season_year", name="uq_roster_entry"
        ),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    player_id = Column(Integer, ForeignKey("players.id"), nullable=False)
    team_id = Column(Integer, ForeignKey("teams.id"), nullable=False)
    season_year = Column(Integer, nullable=False)
    jersey = Column(String(10), nullable=True)
    position_id = Column(Integer, nullable=True)
    position_name = Column(String(64), nullable=True)
    position_abbreviation = Column(String(10), nullable=True)
    status_id = Column(String(16), nullable=True)
    status_name = Column(String(64), nullable=True)
    roster_group = Column(String(64), nullable=True)

    player = relationship("Player", back_populates="roster_entries")
    team = relationship("Team", back_populates="roster_entries")


# ---------------------------------------------------------------------------
# Games (events)
# ---------------------------------------------------------------------------
class Game(TimestampMixin, Base):
    """An NFL game / event."""

    __tablename__ = "games"

    id = Column(Integer, primary_key=True, doc="ESPN event id")
    uid = Column(String(64), nullable=True)
    name = Column(String(256), nullable=True)
    short_name = Column(String(128), nullable=True)
    date = Column(DateTime(timezone=True), nullable=True)
    season_year = Column(Integer, nullable=True)
    season_type_id = Column(Integer, nullable=True)
    season_type_name = Column(String(64), nullable=True)
    week_number = Column(Integer, nullable=True)
    week_text = Column(String(32), nullable=True)
    venue_id = Column(Integer, nullable=True)
    venue_name = Column(String(256), nullable=True)
    venue_city = Column(String(128), nullable=True)
    venue_state = Column(String(64), nullable=True)
    attendance = Column(Integer, nullable=True)
    neutral_site = Column(Boolean, nullable=True)
    completed = Column(Boolean, default=False)

    participants = relationship("GameParticipant", back_populates="game")
    player_stats = relationship("PlayerGameStats", back_populates="game")


# ---------------------------------------------------------------------------
# Game participants (team-level game data)
# ---------------------------------------------------------------------------
class GameParticipant(TimestampMixin, Base):
    """One team's involvement in a game (home/away, score, winner)."""

    __tablename__ = "game_participants"
    __table_args__ = (
        UniqueConstraint("game_id", "team_id", name="uq_game_participant"),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    game_id = Column(Integer, ForeignKey("games.id"), nullable=False)
    team_id = Column(Integer, ForeignKey("teams.id"), nullable=False)
    home_away = Column(String(8), nullable=True)
    score = Column(Integer, nullable=True)
    winner = Column(Boolean, nullable=True)
    order = Column(Integer, nullable=True)

    game = relationship("Game", back_populates="participants")
    team = relationship("Team", back_populates="game_participants")


# ---------------------------------------------------------------------------
# Player game stats (flattened key-value per category)
# ---------------------------------------------------------------------------
class PlayerGameStats(TimestampMixin, Base):
    """One stat value for one player in one game, grouped by category."""

    __tablename__ = "player_game_stats"
    __table_args__ = (
        UniqueConstraint(
            "player_id",
            "game_id",
            "team_id",
            "category",
            "stat_name",
            name="uq_player_game_stat",
        ),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    player_id = Column(Integer, ForeignKey("players.id"), nullable=False)
    game_id = Column(Integer, ForeignKey("games.id"), nullable=False)
    team_id = Column(Integer, ForeignKey("teams.id"), nullable=False)
    category = Column(String(64), nullable=False, doc="e.g. passing, rushing")
    stat_name = Column(String(128), nullable=False, doc="e.g. passingYards")
    stat_value = Column(Float, nullable=True)
    display_value = Column(String(64), nullable=True)

    player = relationship("Player", back_populates="game_stats")
    game = relationship("Game", back_populates="player_stats")


# ---------------------------------------------------------------------------
# Engine / Session helpers
# ---------------------------------------------------------------------------

engine = create_engine(DATABASE_URL, echo=False, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine)


def create_tables():
    """Create all tables (idempotent)."""
    Base.metadata.create_all(engine)


def drop_tables():
    """Drop all tables."""
    Base.metadata.drop_all(engine)
