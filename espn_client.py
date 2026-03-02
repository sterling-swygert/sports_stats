"""Thin wrapper around the ESPN public APIs used by the pipeline."""

import logging
import time
from typing import Any

import requests

from config import API_DELAY, ESPN_BASE_CORE, ESPN_BASE_SITE

logger = logging.getLogger(__name__)


class ESPNClient:
    """Rate-limited HTTP client for ESPN public APIs."""

    def __init__(self, delay: float = API_DELAY):
        self.session = requests.Session()
        self.delay = delay
        self._last_call = 0.0

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get(self, url: str, params: dict | None = None) -> dict[str, Any]:
        """GET with rate-limit and basic retry."""
        elapsed = time.time() - self._last_call
        if elapsed < self.delay:
            time.sleep(self.delay - elapsed)

        for attempt in range(3):
            try:
                resp = self.session.get(url, params=params, timeout=30)
                self._last_call = time.time()
                if resp.status_code == 404:
                    logger.debug("404 for %s", url)
                    return {}
                resp.raise_for_status()
                return resp.json()
            except (requests.RequestException, ValueError) as exc:
                logger.warning(
                    "Attempt %d failed for %s: %s", attempt + 1, url, exc
                )
                time.sleep(2 ** attempt)
        logger.error("All retries exhausted for %s", url)
        return {}

    def _resolve_ref(self, ref_url: str) -> dict[str, Any]:
        """Follow an ESPN $ref link (http→https)."""
        url = ref_url.replace("http://", "https://")
        return self._get(url)

    # ------------------------------------------------------------------
    # Teams
    # ------------------------------------------------------------------

    def get_team(self, team_id: int) -> dict[str, Any]:
        """Team metadata from the site API."""
        url = f"{ESPN_BASE_SITE}/teams/{team_id}"
        data = self._get(url)
        return data.get("team", data)

    def get_teams_for_season(self, year: int) -> list[dict[str, Any]]:
        """Return list of team $ref URLs for a season."""
        url = f"{ESPN_BASE_CORE}/seasons/{year}/teams"
        data = self._get(url, params={"limit": 50})
        return data.get("items", [])

    def get_team_season(self, year: int, team_id: int) -> dict[str, Any]:
        """Full team record for a specific season (core API)."""
        url = f"{ESPN_BASE_CORE}/seasons/{year}/teams/{team_id}"
        return self._get(url)

    # ------------------------------------------------------------------
    # Rosters
    # ------------------------------------------------------------------

    def get_roster(self, team_id: int) -> dict[str, Any]:
        """Current roster for a team (site API)."""
        url = f"{ESPN_BASE_SITE}/teams/{team_id}/roster"
        return self._get(url)

    # ------------------------------------------------------------------
    # Events / Games
    # ------------------------------------------------------------------

    def get_team_events(self, year: int, team_id: int) -> list[dict[str, Any]]:
        """All event $ref items for a team within a season."""
        url = f"{ESPN_BASE_CORE}/seasons/{year}/teams/{team_id}/events"
        data = self._get(url, params={"limit": 100})
        return data.get("items", [])

    def get_event(self, event_id: int) -> dict[str, Any]:
        url = f"{ESPN_BASE_CORE}/events/{event_id}"
        return self._get(url)

    def get_event_season_info(self, event_data: dict) -> dict[str, Any]:
        """Resolve season, seasonType, week refs from an event dict."""
        info: dict[str, Any] = {}
        for key in ("season", "seasonType", "week"):
            ref = (event_data.get(key) or {}).get("$ref")
            if ref:
                info[key] = self._resolve_ref(ref)
        return info

    # ------------------------------------------------------------------
    # Game rosters & player game stats
    # ------------------------------------------------------------------

    def get_game_roster(
        self, event_id: int, team_id: int
    ) -> list[dict[str, Any]]:
        """Roster entries for a team in a specific game."""
        url = (
            f"{ESPN_BASE_CORE}/events/{event_id}/competitions/{event_id}"
            f"/competitors/{team_id}/roster"
        )
        data = self._get(url)
        return data.get("entries", [])

    def get_player_game_stats(
        self, event_id: int, team_id: int, player_id: int
    ) -> dict[str, Any]:
        """Per-player per-game statistics."""
        url = (
            f"{ESPN_BASE_CORE}/events/{event_id}/competitions/{event_id}"
            f"/competitors/{team_id}/roster/{player_id}/statistics/0"
        )
        return self._get(url)

    def get_competitor_score(
        self, event_id: int, team_id: int
    ) -> dict[str, Any]:
        """Score object for a team in a game."""
        url = (
            f"{ESPN_BASE_CORE}/events/{event_id}/competitions/{event_id}"
            f"/competitors/{team_id}/score"
        )
        return self._get(url)
