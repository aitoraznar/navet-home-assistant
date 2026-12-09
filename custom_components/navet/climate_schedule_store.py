from __future__ import annotations

import asyncio
import copy
import math
import re
from collections.abc import Callable, Mapping
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import voluptuous as vol
from homeassistant.components import websocket_api
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .const import DOMAIN

SCHEMA_VERSION = 1
STORE_VERSION = 1
STORE_KEY = "navet.climate_schedules"
TICK_INTERVAL = timedelta(seconds=60)
LOOKBACK_DAYS = 8
LOOKAHEAD_DAYS = 8
MAX_SCHEDULES = 200
MAX_PERIODS = 28
MIN_TEMPERATURE = -50.0
MAX_TEMPERATURE = 150.0
DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
TIME_PATTERN = re.compile(r"^(?:([01]\d|2[0-3]):([0-5]\d)|(24):(00))$")
ENTITY_ID_PATTERN = re.compile(r"^climate\.[a-z0-9_]+$")
COMMANDS = (
    "navet/climate_schedules/get",
    "navet/climate_schedules/subscribe",
    "navet/climate_schedules/set",
    "navet/climate_schedules/delete",
)


def _now() -> datetime:
    return dt_util.utcnow()


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


class ClimateScheduleError(Exception):
    code = "invalid_request"


class ClimateScheduleConflictError(ClimateScheduleError):
    code = "stale_revision"


def _minutes(value: str) -> int:
    match = TIME_PATTERN.match(value)
    if not match:
        raise ClimateScheduleError(f"Invalid time: {value}")
    hours = match.group(1) or match.group(3)
    minutes = match.group(2) or match.group(4)
    return int(hours) * 60 + int(minutes)


def _temperature(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ClimateScheduleError(f"{field} must be a number")
    number = float(value)
    if not math.isfinite(number) or not MIN_TEMPERATURE <= number <= MAX_TEMPERATURE:
        raise ClimateScheduleError(f"{field} is out of range")
    return number


def validate_schedule(entity_id: Any, value: Any) -> dict[str, Any]:
    if not isinstance(entity_id, str) or not ENTITY_ID_PATTERN.match(entity_id):
        raise ClimateScheduleError("entityId must be a climate entity")
    if not isinstance(value, Mapping):
        raise ClimateScheduleError("schedule must be an object")
    enabled = value.get("enabled")
    if not isinstance(enabled, bool):
        raise ClimateScheduleError("enabled must be true or false")

    periods = value.get("periods")
    if not isinstance(periods, list) or not 1 <= len(periods) <= MAX_PERIODS:
        raise ClimateScheduleError(f"periods must list 1 to {MAX_PERIODS} periods")
    normalized_periods: list[dict[str, Any]] = []
    busy: dict[str, list[tuple[int, int]]] = {day: [] for day in DAYS}
    for period in periods:
        if not isinstance(period, Mapping):
            raise ClimateScheduleError("each period must be an object")
        days = period.get("days")
        if (
            not isinstance(days, list)
            or not days
            or len(set(days)) != len(days)
            or any(day not in DAYS for day in days)
        ):
            raise ClimateScheduleError("days must list distinct weekdays")
        start, end = period.get("start"), period.get("end")
        if not isinstance(start, str) or not isinstance(end, str):
            raise ClimateScheduleError("start and end must be HH:MM")
        start_minutes, end_minutes = _minutes(start), _minutes(end)
        if start == "24:00" or start_minutes >= end_minutes:
            raise ClimateScheduleError("a period must end after it starts on the same day")
        for day in days:
            for other_start, other_end in busy[day]:
                if start_minutes < other_end and other_start < end_minutes:
                    raise ClimateScheduleError("periods must not overlap")
            busy[day].append((start_minutes, end_minutes))
        normalized_periods.append(
            {
                "days": [day for day in DAYS if day in days],
                "start": start,
                "end": end,
                "temperature": _temperature(period.get("temperature"), "temperature"),
            }
        )

    outside = value.get("outside")
    if not isinstance(outside, Mapping) or outside.get("action") not in ("off", "temperature"):
        raise ClimateScheduleError("outside must turn the thermostat off or set a temperature")
    normalized_outside: dict[str, Any] = {"action": outside["action"]}
    if outside["action"] == "temperature":
        normalized_outside["temperature"] = _temperature(
            outside.get("temperature"), "outside temperature"
        )

    return {
        "entityId": entity_id,
        "enabled": enabled,
        "periods": normalized_periods,
        "outside": normalized_outside,
    }


def _local_instant(day: date, value: str, zone: ZoneInfo) -> datetime:
    # A wall time skipped by a DST change runs at the first minute that exists.
    if value == "24:00":
        day, value = day + timedelta(days=1), "00:00"
    minutes = _minutes(value)
    wall = datetime.combine(day, time(minutes // 60, minutes % 60))
    for _ in range(24 * 60):
        aware = wall.replace(tzinfo=zone)
        if aware.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None) == wall:
            return aware.astimezone(timezone.utc)
        wall += timedelta(minutes=1)
    raise ClimateScheduleError(f"Cannot resolve {value} on {day.isoformat()}")


def schedule_transitions(
    schedule: Mapping[str, Any], zone: ZoneInfo, start: datetime, end: datetime
) -> list[dict[str, Any]]:
    transitions: list[tuple[datetime, int, dict[str, Any]]] = []
    first_day = start.astimezone(zone).date() - timedelta(days=1)
    last_day = end.astimezone(zone).date() + timedelta(days=1)
    day = first_day
    while day <= last_day:
        weekday = DAYS[day.weekday()]
        for index, period in enumerate(schedule["periods"]):
            if weekday not in period["days"]:
                continue
            starts_at = _local_instant(day, period["start"], zone)
            ends_at = _local_instant(day, period["end"], zone)
            transitions.append(
                (
                    starts_at,
                    1,
                    {
                        "at": starts_at,
                        "key": f"{_iso(starts_at)}:start:{index}",
                        "action": "temperature",
                        "temperature": period["temperature"],
                        "turnOn": True,
                    },
                )
            )
            outside = schedule["outside"]
            transitions.append(
                (
                    ends_at,
                    0,
                    {
                        "at": ends_at,
                        "key": f"{_iso(ends_at)}:end:{index}",
                        "action": outside["action"],
                        **(
                            {"temperature": outside["temperature"], "turnOn": False}
                            if outside["action"] == "temperature"
                            else {}
                        ),
                    },
                )
            )
        day += timedelta(days=1)
    transitions.sort(key=lambda item: (item[0], item[1]))
    resolved: list[dict[str, Any]] = []
    for at, _order, transition in transitions:
        if not start < at <= end:
            continue
        if resolved and resolved[-1]["at"] == at:
            resolved[-1] = transition
        else:
            resolved.append(transition)
    return resolved


class ClimateScheduleAuthority:
    def __init__(self, hass: HomeAssistant) -> None:
        self.hass = hass
        self._store = Store(hass, STORE_VERSION, STORE_KEY, private=True, atomic_writes=True)
        self._lock = asyncio.Lock()
        self._data: dict[str, Any] = self._empty()
        self._subscribers: set[Callable[[dict[str, Any]], None]] = set()
        self._unsub_interval: Callable[[], None] | None = None

    @staticmethod
    def _empty() -> dict[str, Any]:
        return {"schemaVersion": SCHEMA_VERSION, "revision": 0, "schedules": {}, "status": {}}

    @property
    def revision(self) -> int:
        return self._data["revision"]

    def _zone(self) -> ZoneInfo:
        try:
            return ZoneInfo(str(getattr(self.hass.config, "time_zone", None) or "UTC"))
        except (ZoneInfoNotFoundError, ValueError):
            return ZoneInfo("UTC")

    async def async_start(self) -> None:
        stored = await self._store.async_load()
        if isinstance(stored, Mapping) and stored.get("schemaVersion") == SCHEMA_VERSION:
            schedules: dict[str, Any] = {}
            for entity_id, schedule in (stored.get("schedules") or {}).items():
                try:
                    schedules[entity_id] = {
                        **validate_schedule(entity_id, schedule),
                        "updatedAt": schedule.get("updatedAt"),
                    }
                except ClimateScheduleError:
                    continue
            status = stored.get("status")
            self._data = {
                "schemaVersion": SCHEMA_VERSION,
                "revision": stored.get("revision") if isinstance(stored.get("revision"), int) else 0,
                "schedules": schedules,
                "status": {
                    entity_id: value
                    for entity_id, value in (status if isinstance(status, Mapping) else {}).items()
                    if entity_id in schedules and isinstance(value, Mapping)
                },
            }
        await self.async_tick(_now())
        if self._unsub_interval is None:
            self._unsub_interval = async_track_time_interval(
                self.hass, self._async_interval, TICK_INTERVAL
            )

    async def async_stop(self) -> None:
        if self._unsub_interval:
            self._unsub_interval()
            self._unsub_interval = None

    async def _async_interval(self, _now_value: datetime | None = None) -> None:
        await self.async_tick(_now())

    def subscribe(self, listener: Callable[[dict[str, Any]], None]) -> Callable[[], None]:
        self._subscribers.add(listener)
        return lambda: self._subscribers.discard(listener)

    def _notify(self) -> None:
        document = self.public_document()
        for listener in list(self._subscribers):
            listener(document)

    def public_document(self, now: datetime | None = None) -> dict[str, Any]:
        moment = now or _now()
        zone = self._zone()
        schedules: dict[str, Any] = {}
        for entity_id, schedule in self._data["schedules"].items():
            status = self._data["status"].get(entity_id, {})
            upcoming = (
                schedule_transitions(
                    schedule, zone, moment, moment + timedelta(days=LOOKAHEAD_DAYS)
                )
                if schedule["enabled"]
                else []
            )
            next_change = upcoming[0] if upcoming else None
            schedules[entity_id] = {
                **copy.deepcopy(schedule),
                "nextChange": (
                    {key: value for key, value in next_change.items() if key not in ("key", "turnOn")}
                    | {"at": _iso(next_change["at"])}
                    if next_change
                    else None
                ),
                "lastError": copy.deepcopy(status.get("lastError")),
            }
        return {
            "schemaVersion": SCHEMA_VERSION,
            "revision": self._data["revision"],
            "timeZone": str(zone),
            "schedules": schedules,
        }

    async def _save(self) -> None:
        await self._store.async_save(copy.deepcopy(self._data))

    async def async_set(self, entity_id: Any, schedule: Any, base_revision: Any) -> dict[str, Any]:
        normalized = validate_schedule(entity_id, schedule)
        async with self._lock:
            self._check_revision(base_revision)
            if entity_id not in self._data["schedules"] and len(self._data["schedules"]) >= MAX_SCHEDULES:
                raise ClimateScheduleError(f"At most {MAX_SCHEDULES} thermostats can have schedules")
            moment = _now()
            self._data["schedules"][entity_id] = {**normalized, "updatedAt": _iso(moment)}
            past = schedule_transitions(
                normalized, self._zone(), moment - timedelta(days=LOOKBACK_DAYS), moment
            )
            status = self._data["status"].setdefault(entity_id, {})
            status["lastTransition"] = (
                {"at": _iso(past[-1]["at"]), "key": past[-1]["key"]} if past else {"at": _iso(moment), "key": None}
            )
            status.pop("lastError", None)
            self._data["revision"] += 1
            await self._save()
        self._notify()
        return self.public_document()

    async def async_delete(self, entity_id: Any, base_revision: Any) -> dict[str, Any]:
        async with self._lock:
            self._check_revision(base_revision)
            if entity_id not in self._data["schedules"]:
                raise ClimateScheduleError("This thermostat has no schedule")
            self._data["schedules"].pop(entity_id)
            self._data["status"].pop(entity_id, None)
            self._data["revision"] += 1
            await self._save()
        self._notify()
        return self.public_document()

    def _check_revision(self, base_revision: Any) -> None:
        if isinstance(base_revision, bool) or not isinstance(base_revision, int):
            raise ClimateScheduleError("baseRevision must be a number")
        if base_revision != self._data["revision"]:
            raise ClimateScheduleConflictError("The schedules changed elsewhere. Reload and try again.")

    async def async_tick(self, now: datetime) -> None:
        changed = False
        async with self._lock:
            zone = self._zone()
            for entity_id, schedule in list(self._data["schedules"].items()):
                status = self._data["status"].setdefault(entity_id, {})
                last = status.get("lastTransition") or {}
                last_at = _parse_iso(last.get("at"))
                window_start = max(
                    now - timedelta(days=LOOKBACK_DAYS),
                    last_at or now - timedelta(days=LOOKBACK_DAYS),
                )
                due = schedule_transitions(schedule, zone, window_start, now)
                if not due:
                    continue
                transition = due[-1]
                if transition["key"] == last.get("key"):
                    continue
                status["lastTransition"] = {"at": _iso(transition["at"]), "key": transition["key"]}
                changed = True
                if not schedule["enabled"]:
                    continue
                error = await self._apply(entity_id, transition)
                if error:
                    status["lastError"] = {"at": _iso(now), "message": error}
                else:
                    status.pop("lastError", None)
            if changed:
                await self._save()
        if changed:
            self._notify()

    async def _apply(self, entity_id: str, transition: Mapping[str, Any]) -> str | None:
        try:
            if transition["action"] == "off":
                await self.hass.services.async_call(
                    "climate", "turn_off", {"entity_id": entity_id}, blocking=True
                )
                return None
            state = self.hass.states.get(entity_id)
            if state is None:
                return "The thermostat was not found"
            if transition.get("turnOn") and state.state == "off":
                await self.hass.services.async_call(
                    "climate", "turn_on", {"entity_id": entity_id}, blocking=True
                )
            await self.hass.services.async_call(
                "climate",
                "set_temperature",
                {"entity_id": entity_id, "temperature": transition["temperature"]},
                blocking=True,
            )
        except Exception as err:  # noqa: BLE001
            return str(err) or err.__class__.__name__
        return None

    async def async_handle_ws(self, message: Mapping[str, Any]) -> dict[str, Any]:
        command = message.get("type")
        if command == "navet/climate_schedules/get":
            return self.public_document()
        if command == "navet/climate_schedules/set":
            return await self.async_set(
                message.get("entityId"), message.get("schedule"), message.get("baseRevision")
            )
        if command == "navet/climate_schedules/delete":
            return await self.async_delete(message.get("entityId"), message.get("baseRevision"))
        raise ClimateScheduleError(f"Unknown command: {command}")


@callback
def register_climate_schedule_websocket_commands(hass: HomeAssistant) -> None:
    for command in COMMANDS:
        schema = websocket_api.BASE_COMMAND_MESSAGE_SCHEMA.extend(
            {vol.Required("type"): command},
            extra=vol.ALLOW_EXTRA,
        )
        websocket_api.async_register_command(
            hass, command, websocket_climate_schedule_command, schema
        )


@websocket_api.async_response
async def websocket_climate_schedule_command(
    hass: HomeAssistant, connection: websocket_api.ActiveConnection, message: dict[str, Any]
) -> None:
    authority: ClimateScheduleAuthority | None = hass.data.get(DOMAIN, {}).get(
        "climate_schedule_authority"
    )
    if authority is None:
        connection.send_error(message["id"], "not_ready", "Navet thermostat schedules are not ready")
        return
    try:
        if message.get("type") == "navet/climate_schedules/subscribe":
            def send_update(document: dict[str, Any]) -> None:
                connection.send_event(message["id"], document)

            connection.subscriptions[message["id"]] = authority.subscribe(send_update)
            connection.send_result(message["id"])
            send_update(authority.public_document())
            return
        connection.send_result(message["id"], await authority.async_handle_ws(message))
    except ClimateScheduleConflictError as err:
        connection.send_message(
            {
                "id": message["id"],
                "type": "result",
                "success": False,
                "error": {
                    "code": err.code,
                    "message": str(err),
                    "data": {"revision": authority.revision},
                },
            }
        )
    except ClimateScheduleError as err:
        connection.send_error(message["id"], err.code, str(err))
    except Exception as err:  # noqa: BLE001
        connection.send_error(message["id"], "unknown_error", str(err))
