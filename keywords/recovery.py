"""Budgeted subscription checks and resumable history backfill after a real gap."""

import asyncio
import hashlib
import json
import time
import urllib.parse

import httpx

from .app import seconds
from .durable import REQUIRED_FIELDS, normalise, retry_after


class Recovery:
    def __init__(self, store, inbox, settings, client, sleep=asyncio.sleep, history_interval=120):
        self.store, self.inbox, self.settings, self.client, self.sleep = (
            store,
            inbox,
            settings,
            client,
            sleep,
        )
        self.history_interval = history_interval
        self.last_read = 0
        self.pending_page = None
        self.missing_history_object = False

    async def request(self, path, params=None, method="GET", history=False):
        now = self.store.clock()
        if history and float(self.store.get("history_retry_after", "0")) > now:
            return None
        if self.store.get("halt_reason") or float(self.store.get("pause_until", "0")) > now:
            return None
        if history:
            last = float(self.store.get("last_history_attempt", "0"))
            if last and now - last < self.history_interval:
                return None
            # Keep the read budget across process restarts as well as pages.
            self.store.set("last_history_attempt", now)
        await self.sleep(max(0, 2 - (time.monotonic() - self.last_read)))
        self.last_read = time.monotonic()
        url = f"https://graph.instagram.com/{self.settings.version}/{path.lstrip('/')}"
        try:
            result = await self.client.request(
                method,
                url,
                params=params if method == "GET" else None,
                data=params if method == "POST" else None,
                headers={"Authorization": "Bearer " + self.settings.token},
            )
            self.store.usage(result.headers)
            data = result.json()
        except (httpx.HTTPError, ValueError):
            self.store.set("recovery_error", "transport_or_payload_error")
            return None
        if result.status_code != 200:
            error = data.get("error", {})
            code = error.get("code")
            self.store.set(
                "recovery_error",
                f"http={result.status_code};code={code};subcode={error.get('error_subcode')}",
            )
            if (
                history
                and result.status_code == 400
                and code == 100
                and error.get("error_subcode") == 33
            ):
                self.missing_history_object = True
                self.store.set("history_retry_after", now + 21600)
            if code in (190, 368, 10, 200):
                self.store.set("halt_reason", f"recovery_access_code={code}")
            elif result.status_code == 429 or code in (4, 17, 32, 613, 80004):
                failures = min(4, int(self.store.get("recovery_rate_failures", "0")) + 1)
                self.store.set("recovery_rate_failures", failures)
                delay = max(min(3600, 900 * 2 ** (failures - 1)), retry_after(result.headers, now))
                self.store.pause("recovery_rate_limit", delay)
                self.store.set(
                    "history_retry_after",
                    max(
                        float(self.store.get("history_retry_after", "0")),
                        now + 21600,
                        now + delay + 60,
                    ),
                )
                self.store.set("force_subscription_check", "1")
            return None
        return data

    async def subscriptions(self):
        account = self.settings.account_id
        result = await self.request(
            account + "/subscribed_apps", {"fields": "id,subscribed_fields"}
        )
        if result is None:
            return False
        fields = set()
        for row in result.get("data", []):
            fields.update(row.get("subscribed_fields", []))
        if not REQUIRED_FIELDS <= fields:
            self.store.set("subscriptions_state", "repairing")
            result = await self.request(
                account + "/subscribed_apps",
                {"subscribed_fields": ",".join(sorted(fields | REQUIRED_FIELDS))},
                "POST",
            )
            if not result or not result.get("success"):
                self.store.set("subscriptions_state", "missing")
                return False
            # Confirm the repair rather than treating the POST as proof of delivery.
            result = await self.request(
                account + "/subscribed_apps", {"fields": "subscribed_fields"}
            )
            actual = set()
            for row in (result or {}).get("data", []):
                actual.update(row.get("subscribed_fields", []))
            if not REQUIRED_FIELDS <= actual:
                self.store.set("subscriptions_state", "missing")
                return False
        self.store.set("subscriptions_state", "ok")
        self.store.heartbeat("last_subscription_check")
        return True

    @staticmethod
    def apply_cursor(params, cursor):
        if isinstance(cursor, dict):
            params.update(cursor)
        elif cursor:
            params["after"] = cursor

    async def page(self, path, params):
        self.pending_page = None
        self.missing_history_object = False
        data = await self.request(path, params, history=True)
        if data is None:
            return None, None
        paging = data.get("paging") or {}
        next_cursor = None
        if paging.get("next"):
            # Only copy cursor selectors; never forward credentials or an arbitrary URL.
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(paging["next"]).query)
            selectors = {
                key: query[key][0]
                for key in ("after", "before", "until", "since", "offset")
                if query.get(key)
            }
            next_cursor = selectors or paging.get("cursors", {}).get("after")
            current = {
                key: str(params[key])
                for key in ("after", "before", "until", "since", "offset")
                if key in params
            }
            candidate = next_cursor if isinstance(next_cursor, dict) else {"after": next_cursor}
            fingerprint = hashlib.sha256(
                json.dumps([path, candidate], sort_keys=True).encode()
            ).hexdigest()
            seen = json.loads(self.store.get("recovery_page_cursors", "[]"))
            # Meta sometimes returns an empty terminal page with a next link
            # pointing back to that same page. There is no further cursor to
            # follow; advance to the next parent but record the anomaly.
            if not data.get("data", []) and candidate == current:
                self.store.set(
                    "recovery_empty_cursor_anomalies",
                    int(self.store.get("recovery_empty_cursor_anomalies", "0")) + 1,
                )
                self.store.set("recovery_error", "")
                return [], None
            if not next_cursor or candidate == current or fingerprint in seen:
                self.store.set("recovery_error", "pagination_no_progress")
                self.store.set("history_retry_after", self.store.clock() + 1800)
                return None, None
            self.pending_page = fingerprint
        self.store.set("recovery_rate_failures", "0")
        return data.get("data", []), next_cursor

    async def backfill_step(self):
        raw = self.store.get("recovery_cursor")
        if not raw:
            return
        cursor = json.loads(raw)
        phase = cursor.get("phase", "conversations")
        since = float(cursor["since"])

        def checkpoint():
            self.store.set("recovery_cursor", json.dumps(cursor))
            if self.pending_page:
                seen = json.loads(self.store.get("recovery_page_cursors", "[]"))
                self.store.set(
                    "recovery_page_cursors", json.dumps((seen + [self.pending_page])[-2000:])
                )
                self.pending_page = None

        def deferred_list():
            return json.loads(self.store.get("recovery_deferred", "[]"))

        def save_deferred(items):
            self.store.set("recovery_deferred", json.dumps(items))

        def defer_parent(parent, idx):
            items = deferred_list()
            item = {"phase": phase, "parent": parent, "after": cursor.get("after"), "since": since}
            if cursor.get("deferred_mode"):
                items = [x for x in items if not (x["phase"] == phase and x["parent"] == parent)]
            if item not in items:
                if len(items) >= 1000:
                    self.store.set("recovery_error", "history_deferred_limit")
                    self.store.set("history_retry_after", self.store.clock() + 21600)
                    return
                items.append(item)
            save_deferred(items)
            self.store.set("recovery_error", "history_objects_deferred")
            if cursor.get("deferred_mode"):
                cursor.clear()
                cursor.update(phase="deferred", since=since)
                self.store.set("history_retry_after", self.store.clock() + 21600)
            else:
                cursor.update(after=None, parent_index=idx + 1)
                self.store.set("history_retry_after", "0")
            checkpoint()

        def completed_deferred_parent(parent):
            items = [
                x for x in deferred_list() if not (x["phase"] == phase and x["parent"] == parent)
            ]
            save_deferred(items)
            cursor.clear()
            cursor.update(phase="deferred", since=since)
            checkpoint()

        if phase == "deferred":
            if float(self.store.get("history_retry_after", "0")) > self.store.clock():
                return
            items = deferred_list()
            if not items:
                self.store.set("recovery_cursor", "")
                self.store.heartbeat("last_recovery_complete")
                self.store.set("recovery_page_cursors", "[]")
                self.store.set("recovery_error", "")
                return
            item = items[0]
            cursor.clear()
            cursor.update(
                phase=item["phase"],
                since=item["since"],
                parents=[item["parent"]],
                parent_index=0,
                parent_after=None,
                after=item.get("after"),
                deferred_mode=True,
            )
            checkpoint()
            return
        if phase == "conversations":
            params = {"platform": "instagram", "fields": "id", "limit": "50"}
            self.apply_cursor(params, cursor.get("after"))
            rows, after = await self.page(self.settings.account_id + "/conversations", params)
            if rows is None:
                return
            cursor.update(
                phase="messages",
                parents=[r["id"] for r in rows],
                parent_index=0,
                parent_after=after,
                after=None,
            )
            checkpoint()
            return
        if phase == "messages":
            parents = cursor.get("parents", [])
            idx = cursor.get("parent_index", 0)
            if idx >= len(parents):
                cursor.update(
                    phase="conversations" if cursor.get("parent_after") else "media",
                    after=cursor.get("parent_after"),
                    parents=[],
                )
                checkpoint()
                return
            params = {"fields": "id,message,created_time,from,to", "limit": "50"}
            self.apply_cursor(params, cursor.get("after"))
            rows, after = await self.page(str(parents[idx]) + "/messages", params)
            if rows is None:
                if self.missing_history_object:
                    defer_parent(parents[idx], idx)
                return
            events = []
            for row in rows:
                stamp = seconds(row.get("created_time"))
                sender = str((row.get("from") or {}).get("id") or "")
                # The endpoint is a conversation of this verified account. Still reject own messages.
                if stamp >= since and sender != self.settings.account_id:
                    body = {
                        "object": "instagram",
                        "entry": [
                            {
                                "id": self.settings.account_id,
                                "messaging": [
                                    {
                                        "sender": {"id": sender},
                                        "recipient": {"id": self.settings.account_id},
                                        "timestamp": stamp,
                                        "message": {
                                            "mid": row.get("id"),
                                            "text": row.get("message", ""),
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                    events.extend(normalise(body, self.settings.account_id))
            self.inbox.save(events)
            if cursor.get("deferred_mode") and not after:
                completed_deferred_parent(parents[idx])
                return
            # Do not assume chronological ordering; traverse all pages within the read budget.
            cursor.update(after=after, parent_index=idx if after else idx + 1)
            checkpoint()
            return
        if phase == "media":
            params = {"fields": "id", "limit": "100"}
            self.apply_cursor(params, cursor.get("after"))
            rows, after = await self.page(self.settings.account_id + "/media", params)
            if rows is None:
                return
            cursor.update(
                phase="comments",
                parents=[r["id"] for r in rows],
                parent_index=0,
                parent_after=after,
                after=None,
            )
            checkpoint()
            return
        if phase == "comments":
            parents = cursor.get("parents", [])
            idx = cursor.get("parent_index", 0)
            if idx >= len(parents):
                if cursor.get("parent_after"):
                    cursor.update(phase="media", after=cursor["parent_after"])
                    checkpoint()
                else:
                    if deferred_list():
                        cursor.clear()
                        cursor.update(phase="deferred", since=since)
                        self.store.set("history_retry_after", self.store.clock() + 21600)
                        checkpoint()
                    else:
                        self.store.set("recovery_cursor", "")
                        self.store.heartbeat("last_recovery_complete")
                        self.store.set("recovery_page_cursors", "[]")
                return
            params = {"fields": "id,text,timestamp,from", "limit": "100"}
            self.apply_cursor(params, cursor.get("after"))
            rows, after = await self.page(str(parents[idx]) + "/comments", params)
            if rows is None:
                if self.missing_history_object:
                    defer_parent(parents[idx], idx)
                return
            body = {
                "object": "instagram",
                "entry": [
                    {
                        "id": self.settings.account_id,
                        "changes": [
                            {"field": "comments", "value": {**row, "media": {"id": parents[idx]}}}
                            for row in rows
                            if seconds(row.get("timestamp")) >= since
                        ],
                    }
                ],
            }
            self.inbox.save(normalise(body, self.settings.account_id))
            if cursor.get("deferred_mode") and not after:
                completed_deferred_parent(parents[idx])
                return
            cursor.update(after=after, parent_index=idx if after else idx + 1)
            checkpoint()

    async def run(self):
        now = self.store.clock()
        last = float(self.store.get("maintenance_heartbeat", str(now)))
        if self.settings.history and now - last > 90 and not self.store.get("recovery_cursor"):
            self.store.set(
                "recovery_cursor",
                json.dumps(
                    {
                        "since": max(float(self.store.get("activated_at", "0")), last - 300),
                        "phase": "conversations",
                    }
                ),
            )
        if not self.settings.history:
            self.store.set("recovery_cursor", "")
            self.store.set("recovery_deferred", "[]")
            self.store.set("recovery_page_cursors", "[]")
        self.store.set("force_subscription_check", "1")
        while True:
            try:
                await self.tick()
                self.store.heartbeat("maintenance_heartbeat")
            except Exception:  # noqa: BLE001 - keep the maintenance task alive without logging payloads.
                self.store.set("recovery_error", "maintenance_iteration_failed")
            await self.sleep(5)

    async def tick(self):
        now = self.store.clock()
        if self.store.get("halt_reason") or float(self.store.get("pause_until", "0")) > now:
            return
        due = (
            now - float(self.store.get("last_subscription_check", "0")) >= 900
            or self.store.get("force_subscription_check") == "1"
        )
        if due:
            if now < float(self.store.get("next_subscription_attempt", "0")):
                return
            self.store.set("next_subscription_attempt", now + 60)
            if not await self.subscriptions():
                return
            self.store.set("force_subscription_check", "0")
        # Preserve API capacity for live replies before reading old history.
        with self.store.connect() as db:
            if db.execute(
                "SELECT 1 FROM outbox WHERE status IN ('pending','sending') LIMIT 1"
            ).fetchone():
                return
        # Subscription verification gets the first call after every account pause.
        await self.backfill_step()
