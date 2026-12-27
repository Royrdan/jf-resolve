"""Find Jellyfin's own item id for a film, a show or one episode. Read-only.

Uses the existing ``jellyfin_server_url`` / ``jellyfin_api_key`` settings.

Measured on the live server (Jellyfin 10.11.11, 23 Dec 2026):
* Jellyfin has no working "find by film database id" filter — the
  ``AnyProviderIdEquals`` parameter is silently ignored and returns everything.
* One call listing every film and show with its folder and ids is the way in,
  BUT it must be asked on behalf of a user (``userId=``). Asked with the key
  alone it answers fast (0.3 s) from an incomplete list: 3,902 titles against
  the real 3,964, and every title added since the ingest add-on went in was
  missing - The Snowman, added by this feature, never showed up in it. With a
  user it is complete and takes ~3.4 s, so callers should not run it needlessly.
  The user must be one with NO parental limits: "administrator" is not enough
  (here the child's profile is an administrator with a rating limit, and asking
  as her hid every grown-up title). ``pick_user`` chooses accordingly.
* Episodes come from ``/Shows/{id}/Episodes?season=N`` and are matched on the
  season and episode number (which jf-resolve wrote into the file name itself).

Matching is by FOLDER first (the folder jf-resolve created for the title is
unique), then by film database id. Every failure returns "not found": a title
without an id is simply not shown yet, never guessed.
"""

from pathlib import PurePosixPath
from typing import Dict, List, Optional

import httpx

from .log_service import log_service

TIMEOUT_SECONDS = 30.0


class JellyfinDown(RuntimeError):
    """Jellyfin did not answer; keep whatever is already stored."""


def _unrestricted(user) -> bool:
    policy = user.get("Policy") or {}
    return (
        not policy.get("IsDisabled")
        and policy.get("EnableAllFolders", True)
        and policy.get("MaxParentalRating") is None
        and not policy.get("BlockUnratedItems")
        and not policy.get("BlockedTags")
    )


def pick_user(users) -> Optional[str]:
    """Id of a user who can see the whole library: all folders, no rating
    limit, no blocked tags. Administrators first. None if nobody qualifies -
    better no answer than a partial one."""

    able = [u for u in users if isinstance(u, dict) and u.get("Id") and _unrestricted(u)]
    able.sort(key=lambda u: not (u.get("Policy") or {}).get("IsAdministrator"))
    return able[0]["Id"] if able else None


class JellyfinLookup:
    def __init__(self, url: str, api_key: str, client: Optional[httpx.AsyncClient] = None):
        self.url = str(url or "").rstrip("/")
        self.api_key = api_key
        self._client = client
        self._owns_client = client is None
        self._by_path: Optional[Dict[str, str]] = None
        self._by_tmdb: Dict[tuple, str] = {}
        self._ids: set = set()
        self._episodes: Dict[tuple, Dict[int, str]] = {}
        self._user_id: Optional[str] = None
        self._full_view: set = set()  # users who can see every title
        # Jellyfin id -> {"type", "title", "year", "tmdb_id", "folder"}
        self.titles: Dict[str, Dict] = {}
        self.ok = False  # True once the title list was fetched this pass

    @classmethod
    async def from_settings(cls, settings) -> Optional["JellyfinLookup"]:
        url = await settings.get("jellyfin_server_url")
        key = await settings.get("jellyfin_api_key")
        if not url or not key:
            return None
        return cls(url, key)

    async def _get(self, path: str, params: Dict):
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=TIMEOUT_SECONDS)
        try:
            response = await self._client.get(
                f"{self.url}{path}",
                params=params,
                headers={"X-Emby-Token": self.api_key},
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            log_service.warning(f"Jellyfin lookup {path} failed: {e!r}")
            return None

    async def load(self) -> bool:
        """Fetch the list of every film and show once. False if Jellyfin did
        not answer (callers must then leave stored ids alone)."""
        if self._by_path is not None:
            return self.ok
        self._by_path = {}
        users = await self._get("/Users", {})
        if not isinstance(users, list) or not users:
            return False
        self._user_id = pick_user(users)
        self._full_view = {
            u["Id"] for u in users if isinstance(u, dict) and u.get("Id") and _unrestricted(u)
        }
        if not self._user_id:
            log_service.warning(
                "Jellyfin lookup: no user without parental limits to list the "
                "library as; themed titles cannot be matched"
            )
            return False
        data = await self._get(
            "/Items",
            {
                "userId": self._user_id,
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Series",
                "Fields": "ProviderIds,Path",
                "EnableImages": "false",
                "EnableUserData": "false",
            },
        )
        if data is None:
            return False
        for item in data.get("Items", []):
            item_id, kind, path = item.get("Id"), item.get("Type"), item.get("Path")
            if not item_id or kind not in ("Movie", "Series"):
                continue
            self._ids.add(item_id)
            media_type = "movie" if kind == "Movie" else "tv"
            folder = None
            if path:
                # A film's path is its file; its folder is what jf-resolve knows.
                folder = str(PurePosixPath(path).parent) if kind == "Movie" else path
                self._by_path.setdefault(f"{media_type}:{folder.rstrip('/')}", item_id)
            tmdb = (item.get("ProviderIds") or {}).get("Tmdb")
            if tmdb and str(tmdb).isdigit():
                self._by_tmdb.setdefault((media_type, int(tmdb)), item_id)
            self.titles[item_id] = {
                "type": "movie" if kind == "Movie" else "series",
                "title": item.get("Name") or "",
                "year": item.get("ProductionYear"),
                "tmdb_id": int(tmdb) if tmdb and str(tmdb).isdigit() else None,
                "folder": folder.rstrip("/") if folder else None,
            }
        self.ok = True
        return True

    def has_id(self, item_id: str) -> bool:
        return item_id in self._ids

    async def title_id(
        self, media_type: str, tmdb_id: int, folder_path: Optional[str] = None
    ) -> Optional[str]:
        """Jellyfin id of a film ('movie') or a show ('tv')."""
        if not await self.load():
            return None
        if folder_path:
            found = self._by_path.get(f"{media_type}:{str(folder_path).rstrip('/')}")
            if found:
                return found
        return self._by_tmdb.get((media_type, int(tmdb_id)))

    async def episode_id(
        self, series_id: str, season: int, episode: int
    ) -> Optional[str]:
        """Jellyfin id of one episode of a show already found with title_id."""
        key = (series_id, int(season))
        if key not in self._episodes:
            data = await self._get(
                f"/Shows/{series_id}/Episodes",
                {"season": int(season), "userId": self._user_id}
                if self._user_id
                else {"season": int(season)},
            )
            found: Dict[int, str] = {}
            for ep in (data or {}).get("Items", []):
                if ep.get("ParentIndexNumber") != int(season):
                    continue  # Jellyfin can slip specials into a season's list
                if ep.get("IndexNumber") is not None and ep.get("Id"):
                    found.setdefault(int(ep["IndexNumber"]), ep["Id"])
            self._episodes[key] = found
        return self._episodes[key].get(int(episode))

    # ------------------------------------------------- one profile's history

    HISTORY_PAGE = 1000

    async def _items(self, user_id: str, kinds: str, filters: str, **more) -> List[Dict]:
        """Every matching item for one user, a page at a time. Raises
        JellyfinDown if any page fails: half a history is worse than none."""
        out: List[Dict] = []
        for page in range(50):
            data = await self._get(
                "/Items",
                {
                    "userId": user_id,
                    "Recursive": "true",
                    "IncludeItemTypes": kinds,
                    "Filters": filters,
                    "SortBy": "DatePlayed",
                    "SortOrder": "Descending",
                    "StartIndex": page * self.HISTORY_PAGE,
                    "Limit": self.HISTORY_PAGE,
                    "EnableImages": "false",
                    "EnableTotalRecordCount": "false",
                    **more,
                },
            )
            if data is None:
                raise JellyfinDown(f"no answer for {kinds} {filters}")
            batch = data.get("Items") or []
            out.extend(batch)
            if len(batch) < self.HISTORY_PAGE:
                break
        return out

    async def history(self, user_id: str) -> Dict[str, Dict]:
        """What one profile has watched or started: Jellyfin id of the film or
        show -> {"played", "started", "last_watched", "times"}, plus
        "favourite". Each title is there once however often it was replayed.

        ``played`` is 1 for a finished film and the number of DIFFERENT finished
        episodes for a show; ``times`` counts replays. A favourite nobody has
        watched is listed with both at zero.

        Shows are worked out from their episodes: asking Jellyfin for the played
        state of a SERIES takes it 9-19 s. This way 2,900 watched episodes cost
        three calls of 1.3 s (measured 27 Dec 2026).
        """
        out: Dict[str, Dict] = {}
        seen: set = set()

        def note(title_id, item, finished, started):
            entry = out.setdefault(
                title_id,
                {"played": 0, "started": False, "last_watched": None, "times": 0,
                 "favourite": False},
            )
            data = item.get("UserData") or {}
            if finished or started:
                entry["played"] += 1 if finished else 0
                entry["started"] = True
                entry["times"] += max(1, int(data.get("PlayCount") or 0))
                last = data.get("LastPlayedDate")
                if last and last > (entry["last_watched"] or ""):
                    entry["last_watched"] = last
            return entry

        for kind, owner in (("Movie", "Id"), ("Episode", "SeriesId")):
            for filters in ("IsPlayed", "IsResumable"):
                for item in await self._items(user_id, kind, filters):
                    if not item.get(owner) or item.get("Id") in seen:
                        continue
                    seen.add(item.get("Id"))
                    note(item[owner], item, filters == "IsPlayed", True)
        for item in await self._items(
            user_id, "Movie,Series", "IsFavorite", EnableUserData="false"
        ):
            if item.get("Id"):
                note(item["Id"], item, False, False)["favourite"] = True
        return out

    async def visible_ids(self, user_id: str) -> set:
        """Ids of the films and shows this profile is allowed to see."""
        if not await self.load():
            raise JellyfinDown("no title list")
        if user_id in self._full_view:
            return set(self._ids)
        items = await self._items(user_id, "Movie,Series", "", EnableUserData="false",
                                  SortBy="SortName", SortOrder="Ascending")
        return {i["Id"] for i in items if i.get("Id")}

    async def close(self):
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None
