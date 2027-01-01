"""
Tests for collect.py — all HTTP calls mocked with respx, no real config needed.
"""
from __future__ import annotations

import csv
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest
import respx

from collect import (
    collect_amazon,
    collect_bluesky,
    collect_buttondown,
    collect_calendly,
    collect_goatcounter,
    collect_jetpack,
    collect_linkedin,
    collect_mastodon,
    collect_mentions,
    collect_upcoming,
    collect_posthog,
    collect_all,
)
from collectors.linkedin import _merge_impressions_into_engagement
from collectors.linkedin_api import collect_linkedin_api

SINCE = datetime(2026, 2, 20, tzinfo=timezone.utc)
RECENT = "2026-03-01T10:00:00Z"
OLD = "2026-01-01T10:00:00Z"


# ---------------------------------------------------------------------------
# Mastodon
# ---------------------------------------------------------------------------

class TestCollectMastodon:
    def _account(self, id: str = "123") -> dict:
        return {"id": id, "followers_count": 500, "following_count": 100, "statuses_count": 200}

    def _post(self, id: str = "p1", created_at: str = RECENT, attachments: list | None = None) -> dict:
        return {
            "id": id, "created_at": created_at, "content": "<p>Hello</p>",
            "favourites_count": 5, "reblogs_count": 2, "replies_count": 1,
            "media_attachments": attachments or [], "url": f"https://hachyderm.io/@cate/{id}",
        }

    def test_happy_path_returns_posts(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(200, json=self._account())
        )
        respx_mock.get("https://hachyderm.io/api/v1/accounts/123/statuses").mock(
            side_effect=[
                httpx.Response(200, json=[self._post("p1")]),
                httpx.Response(200, json=[]),  # second page → stops loop
            ]
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE)
        assert result is not None
        assert result["platform"] == "mastodon"
        assert len(result["posts"]) == 1
        assert result["posts"][0]["id"] == "p1"
        assert result["posts"][0]["favourites"] == 5

    def test_lookup_failure_returns_none(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(404)
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE)
        assert result is None

    def test_posts_before_since_excluded(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(200, json=self._account())
        )
        # Old post stops pagination naturally (batch set to [])
        respx_mock.get("https://hachyderm.io/api/v1/accounts/123/statuses").mock(
            return_value=httpx.Response(200, json=[self._post("p1"), self._post("p2", OLD)])
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE)
        assert len(result["posts"]) == 1
        assert result["posts"][0]["id"] == "p1"

    def test_account_follower_count(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(200, json=self._account())
        )
        respx_mock.get("https://hachyderm.io/api/v1/accounts/123/statuses").mock(
            return_value=httpx.Response(200, json=[])
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE)
        assert result["account"]["followers"] == 500

    def test_no_access_token_no_follows(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(200, json=self._account())
        )
        respx_mock.get("https://hachyderm.io/api/v1/accounts/123/statuses").mock(
            return_value=httpx.Response(200, json=[])
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE, access_token="")
        assert "new_follows" not in result

    def test_with_access_token_fetches_follows(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(200, json=self._account())
        )
        respx_mock.get("https://hachyderm.io/api/v1/accounts/123/statuses").mock(
            return_value=httpx.Response(200, json=[])
        )
        respx_mock.get("https://hachyderm.io/api/v1/notifications").mock(
            return_value=httpx.Response(200, json=[
                {"created_at": RECENT, "account": {"acct": "friend@mastodon.social",
                  "display_name": "Friend", "followers_count": 100}},
            ], headers={})
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE, access_token="tok")
        assert "new_follows" in result
        assert result["new_follows"][0]["account"] == "friend@mastodon.social"

    def test_has_attachment_detected(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(200, json=self._account())
        )
        respx_mock.get("https://hachyderm.io/api/v1/accounts/123/statuses").mock(
            side_effect=[
                httpx.Response(200, json=[self._post("p1", attachments=[{"type": "image"}])]),
                httpx.Response(200, json=[]),
            ]
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE)
        assert result["posts"][0]["has_attachment"] is True

    def test_new_follows_failure_still_returns_posts(self, respx_mock):
        """If the notifications API fails, posts already collected are still returned."""
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(200, json=self._account())
        )
        respx_mock.get("https://hachyderm.io/api/v1/accounts/123/statuses").mock(
            side_effect=[
                httpx.Response(200, json=[self._post("p1")]),
                httpx.Response(200, json=[]),
            ]
        )
        respx_mock.get("https://hachyderm.io/api/v1/notifications").mock(
            return_value=httpx.Response(401)
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE, access_token="tok")
        assert result is not None
        assert len(result["posts"]) == 1
        assert "new_follows" not in result

    def test_lookup_timeout_returns_none(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            side_effect=httpx.TimeoutException("timed out")
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE)
        assert result is None

    def test_lookup_http_status_error_returns_none(self, respx_mock):
        respx_mock.get("https://hachyderm.io/api/v1/accounts/lookup").mock(
            return_value=httpx.Response(500, text="server error")
        )
        result = collect_mastodon("hachyderm.io", "cate", since=SINCE)
        assert result is None


# ---------------------------------------------------------------------------
# Bluesky
# ---------------------------------------------------------------------------

class TestCollectBluesky:
    def _feed_item(self, uri: str, created_at: str, text: str = "hello", reason: dict | None = None) -> dict:
        item: dict = {
            "post": {
                "uri": uri,
                "record": {"createdAt": created_at, "text": text},
                "likeCount": 3, "repostCount": 1, "replyCount": 0,
                "embed": {},
            }
        }
        if reason:
            item["reason"] = reason
        return item

    def test_happy_path_returns_posts(self, respx_mock):
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(200, json={"did": "did:plc:abc"})
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.actor.getProfile").mock(
            return_value=httpx.Response(200, json={})
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed").mock(
            return_value=httpx.Response(200, json={
                "feed": [self._feed_item("at://did:plc:abc/post/1", RECENT)],
                "cursor": None,
            })
        )
        result = collect_bluesky("alice.bsky.social", since=SINCE)
        assert result is not None
        assert result["platform"] == "bluesky"
        assert len(result["posts"]) == 1
        assert result["posts"][0]["likes"] == 3

    def test_account_snapshot_from_get_profile(self, respx_mock):
        """getProfile populates `account` on the result (#42)."""
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(200, json={"did": "did:plc:abc"})
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.actor.getProfile").mock(
            return_value=httpx.Response(200, json={
                "followersCount": 892, "followsCount": 150, "postsCount": 2401,
            })
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed").mock(
            return_value=httpx.Response(200, json={"feed": []})
        )
        result = collect_bluesky("alice.bsky.social", since=SINCE)
        assert result["account"] == {
            "followers": 892, "follows": 150, "posts_count": 2401,
        }

    def test_get_profile_failure_omits_account(self, respx_mock, caplog):
        """If getProfile fails the collector logs and omits `account` —
        it doesn't fail the whole run or synthesise 0s that would corrupt
        the audience timeseries."""
        import logging
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(200, json={"did": "did:plc:abc"})
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.actor.getProfile").mock(
            return_value=httpx.Response(500, text="server error")
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed").mock(
            return_value=httpx.Response(200, json={"feed": []})
        )
        with caplog.at_level(logging.WARNING, logger="collectors.bluesky"):
            result = collect_bluesky("alice.bsky.social", since=SINCE)
        assert result is not None
        assert "account" not in result
        assert any("getProfile failed" in r.message for r in caplog.records)

    def test_failed_handle_resolve_returns_none(self, respx_mock):
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(400, json={"error": "invalid handle"})
        )
        result = collect_bluesky("bad.handle", since=SINCE)
        assert result is None

    def test_posts_before_since_excluded(self, respx_mock):
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(200, json={"did": "did:plc:abc"})
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed").mock(
            return_value=httpx.Response(200, json={
                "feed": [
                    self._feed_item("at://did:plc:abc/post/1", RECENT),
                    self._feed_item("at://did:plc:abc/post/2", OLD),
                ],
                "cursor": None,
            })
        )
        result = collect_bluesky("alice.bsky.social", since=SINCE)
        assert len(result["posts"]) == 1

    def test_reposts_of_others_skipped(self, respx_mock):
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(200, json={"did": "did:plc:abc"})
        )
        repost_item = self._feed_item(
            "at://did:plc:abc/post/1", RECENT,
            reason={"$type": "app.bsky.feed.defs#reasonRepost"},
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed").mock(
            return_value=httpx.Response(200, json={"feed": [repost_item], "cursor": None})
        )
        result = collect_bluesky("alice.bsky.social", since=SINCE)
        assert len(result["posts"]) == 0

    def test_cursor_pagination_followed(self, respx_mock):
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(200, json={"did": "did:plc:abc"})
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed").mock(
            side_effect=[
                httpx.Response(200, json={
                    "feed": [self._feed_item("at://did:plc:abc/post/1", RECENT)],
                    "cursor": "cursor123",
                }),
                httpx.Response(200, json={
                    "feed": [self._feed_item("at://did:plc:abc/post/2", RECENT, "second page")],
                    "cursor": None,
                }),
            ]
        )
        result = collect_bluesky("alice.bsky.social", since=SINCE)
        assert len(result["posts"]) == 2

    def test_no_app_password_no_follows(self, respx_mock):
        respx_mock.get("https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle").mock(
            return_value=httpx.Response(200, json={"did": "did:plc:abc"})
        )
        respx_mock.get("https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed").mock(
            return_value=httpx.Response(200, json={"feed": [], "cursor": None})
        )
        result = collect_bluesky("alice.bsky.social", since=SINCE, app_password="")
        assert "new_follows" not in result


# ---------------------------------------------------------------------------
# Buttondown
# ---------------------------------------------------------------------------

class TestCollectButtondown:
    NO_TAGS = httpx.Response(200, json={"results": [], "count": 0, "next": None})

    def _newsletter(self, nl_id: str = "nl1", name: str = "my-newsletter", api_key: str = "key123") -> dict:
        return {"id": nl_id, "name": name, "api_key": api_key}

    def _email(self, email_id: str, subject: str, date: str) -> dict:
        return {
            "id": email_id, "subject": subject, "publish_date": date,
            "analytics": {"recipients": 500, "opens": 150, "clicks": 30,
                          "unsubscriptions": 2, "subscriptions": 5},
        }

    def test_happy_path_returns_emails(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={
                "results": [self._email("e1", "Issue 1", RECENT)], "next": None,
            })
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 520})
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert result is not None
        assert result["platform"] == "buttondown"
        assert len(result["newsletters"]) == 1
        assert result["newsletters"][0]["id"] == "e1"

    def test_null_newsletter_key_falls_back_to_account_key(self, respx_mock):
        # The API now returns "api_key": null on /newsletters; sending "Token None" gave 401.
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [{"id": "nl1", "name": "n", "api_key": None}]})
        )

        def emails_handler(request):
            if request.headers.get("authorization") != "Token apikey":
                return httpx.Response(401)
            return httpx.Response(200, json={"results": [self._email("e1", "Issue 1", RECENT)], "next": None})

        respx_mock.get("https://api.buttondown.email/v1/emails").mock(side_effect=emails_handler)
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 520})
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert len(result["newsletters"]) == 1

    def test_one_key_per_newsletter_are_merged(self, respx_mock):
        def newsletters_handler(request):
            key = request.headers.get("authorization")
            name = {"Token key-a": "A", "Token key-b": "B"}[key]
            return httpx.Response(200, json={"results": [{"id": name, "name": name, "api_key": None}]})

        def subscribers_handler(request):
            return httpx.Response(200, json={"count": {"Token key-a": 10, "Token key-b": 20}[request.headers.get("authorization")]})

        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(side_effect=newsletters_handler)
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [], "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(side_effect=subscribers_handler)
        result = collect_buttondown(["key-a", "key-b"], since=SINCE)
        assert result["subscriber_counts"] == {"A": 10, "B": 20}

    def test_buttondown_keys_reads_keychain_services(self, monkeypatch):
        import subprocess
        from collectors.buttondown import buttondown_keys

        def fake_run(cmd, **kw):
            found = {"dri-buttondown": "dri-key"}.get(cmd[cmd.index("-s") + 1])
            return subprocess.CompletedProcess(cmd, 0 if found else 44, stdout=(found or "") + "\n", stderr="")

        monkeypatch.setattr(subprocess, "run", fake_run)
        cfg = {"buttondown_api_key": "main", "buttondown_keychain_services": ["dri-buttondown", "missing"]}
        assert buttondown_keys(cfg) == ["main", "dri-key"]

    def test_open_and_click_rates_calculated(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={
                "results": [self._email("e1", "Issue 1", RECENT)], "next": None,
            })
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 500})
        )
        result = collect_buttondown("apikey", since=SINCE)
        email = result["newsletters"][0]
        assert email["open_rate"] == round(150 / 500, 4)
        assert email["click_rate"] == round(30 / 500, 4)

    def test_subscriber_count_returned(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [], "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 750})
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert result["subscriber_counts"]["my-newsletter"] == 750

    def test_no_newsletters_falls_back_to_direct_collect(self, respx_mock):
        """When /newsletters returns empty, collect directly using the provided key."""
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": []})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [], "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 42})
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert result is not None
        assert result["subscriber_counts"]["default"] == 42

    def test_api_error_returns_none(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(401, json={"error": "unauthorized"})
        )
        result = collect_buttondown("badkey", since=SINCE)
        assert result is None

    def test_emails_before_since_excluded(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={
                "results": [
                    self._email("e1", "Recent", RECENT),
                    self._email("e2", "Old", OLD),
                ],
                "next": None,
            })
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 500})
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert len(result["newsletters"]) == 1
        assert result["newsletters"][0]["id"] == "e1"

    def test_tag_counts_returned_when_tags_exist(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [], "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(
            return_value=httpx.Response(200, json={"results": [{"name": "cohort-1"}], "count": 1})
        )
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={
                "count": 2, "next": None, "results": [
                    {"tags": ["cohort-1"], "creation_date": RECENT},
                    {"tags": ["cohort-1"], "creation_date": OLD},
                ]
            })
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert result["subscriber_tags"]["my-newsletter"] == {"cohort-1": 2}
        # Only RECENT subscriber is within since window
        assert result["new_subscribers_by_tag"]["my-newsletter"] == {"cohort-1": 1}

    def test_confirmed_counts_exclude_unactivated(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [], "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={
                "count": 6, "next": None, "results": [
                    {"type": "regular", "tags": ["dri-1", "em-2"], "creation_date": OLD},
                    {"type": "regular", "tags": ["dri-1"], "creation_date": RECENT},
                    {"type": "regular", "tags": ["sec-future"], "creation_date": RECENT},
                    {"type": "regular", "tags": ["em-2", "em-3"], "creation_date": OLD},
                    {"type": "unactivated", "tags": ["sec-future"], "creation_date": RECENT},
                    {"type": "unsubscribed", "tags": ["ai-2a", "dri-3"], "creation_date": OLD},
                ]
            })
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert result["subscriber_counts"]["my-newsletter"] == 6
        confirmed = result["confirmed_subscribers"]["my-newsletter"]
        assert confirmed["count"] == 4
        assert confirmed["by_type"] == {"regular": 4, "unactivated": 1, "unsubscribed": 1}
        assert confirmed["tags"] == {"dri-1": 2, "em-2": 2, "em-3": 1, "sec-future": 1}
        assert confirmed["new_by_tag"] == {"dri-1": 1, "sec-future": 1}
        # Buyers hold a cohort tag; repeat buyers hold tags for two courses.
        # Two cohorts of one course is a transfer. Unsubscribed still counts.
        assert confirmed["buyers"] == 4
        assert confirmed["repeat_buyers"] == 2
        assert confirmed["transfers"] == 1

    def test_no_tags_omits_tag_fields(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [], "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 100})
        )
        result = collect_buttondown("apikey", since=SINCE)
        assert "subscriber_tags" not in result
        assert "new_subscribers_by_tag" not in result

    def test_recency_limit_collects_four_newest(self, respx_mock):
        """Without since, only 4 emails per newsletter are collected."""
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        five_emails = [self._email(f"e{i}", f"Issue {i}", RECENT) for i in range(1, 6)]
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": five_emails, "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 100})
        )
        result = collect_buttondown("apikey")  # no since → recency limit
        assert result is not None
        assert len(result["newsletters"]) == 4

    def test_ordering_param_sent_newest_first(self, respx_mock):
        """ordering=-publish_date is included in the emails API request."""
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(200, json={"results": [self._newsletter()]})
        )
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [], "next": None})
        )
        respx_mock.get("https://api.buttondown.email/v1/tags").mock(return_value=self.NO_TAGS)
        respx_mock.get("https://api.buttondown.email/v1/subscribers").mock(
            return_value=httpx.Response(200, json={"count": 100})
        )
        collect_buttondown("apikey", since=SINCE)
        emails_call = next(c for c in respx_mock.calls if "/v1/emails" in str(c.request.url))
        assert emails_call.request.url.params["ordering"] == "-publish_date"


# ---------------------------------------------------------------------------
# Jetpack
# ---------------------------------------------------------------------------

class TestCollectJetpack:
    BASE = "https://public-api.wordpress.com/rest/v1.1/sites/example.com/stats"

    def _mock_all(self, respx_mock, top_posts_data: dict | None = None):
        respx_mock.get(f"{self.BASE}/visits").mock(
            return_value=httpx.Response(200, json={"data": [["2026-03-01", 100], ["2026-03-02", 120]]})
        )
        respx_mock.get(f"{self.BASE}/top-posts").mock(
            return_value=httpx.Response(200, json=top_posts_data or {"top-posts": [
                {"href": "https://example.com/post-a", "title": "Post A", "views": 80},
                {"href": "https://example.com/post-b", "title": "Post B", "views": 40},
            ]})
        )
        respx_mock.get(f"{self.BASE}/referrers").mock(
            return_value=httpx.Response(200, json={"days": {"2026-03-01": {"groups": [
                {"name": "twitter.com", "total": 30},
                {"name": "google.com", "total": 50},
            ]}}})
        )
        respx_mock.get(f"{self.BASE}/followers", params={"type": "email", "max": 0}).mock(
            return_value=httpx.Response(200, json={"total": 427, "subscribers": []})
        )
        respx_mock.get(f"{self.BASE}/followers", params={"type": "wpcom", "max": 0}).mock(
            return_value=httpx.Response(200, json={"total": 52, "subscribers": []})
        )

    def test_happy_path(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_jetpack("example.com", "token", since=SINCE)
        assert result is not None
        assert result["platform"] == "jetpack"
        assert len(result["daily_views"]) == 2
        assert result["daily_views"][0] == {"date": "2026-03-01", "views": 100}

    def test_top_posts_returned(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_jetpack("example.com", "token", since=SINCE)
        assert len(result["top_posts"]) == 2
        assert result["top_posts"][0]["href"] == "https://example.com/post-a"

    def test_referrers_aggregated(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_jetpack("example.com", "token", since=SINCE)
        names = {r["name"] for r in result["referrers"]}
        assert "google.com" in names
        assert "twitter.com" in names

    def test_top_posts_days_format_aggregated(self, respx_mock):
        days_format = {"days": {
            "2026-03-01": {"postviews": [{"href": "https://example.com/a", "title": "A", "views": 50}]},
            "2026-03-02": {"postviews": [{"href": "https://example.com/a", "title": "A", "views": 30}]},
        }}
        self._mock_all(respx_mock, top_posts_data=days_format)
        result = collect_jetpack("example.com", "token", since=SINCE)
        assert len(result["top_posts"]) == 1
        assert result["top_posts"][0]["views"] == 80  # 50 + 30 aggregated

    def test_subscriber_counts_returned(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_jetpack("example.com", "token", since=SINCE)
        assert result["email_subscribers"] == 427
        assert result["wpcom_followers"] == 52

    def test_auth_failure_returns_none(self, respx_mock):
        respx_mock.get(f"{self.BASE}/visits").mock(return_value=httpx.Response(401))
        result = collect_jetpack("example.com", "badtoken", since=SINCE)
        assert result is None


# ---------------------------------------------------------------------------
# LinkedIn (file-based — no HTTP needed)
# ---------------------------------------------------------------------------

class TestCollectLinkedin:
    def _write_csv(self, path: Path, rows: list[dict]) -> None:
        with path.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)

    def _csv_row(self, date: str = "2026-03-01", impressions: int = 500) -> dict:
        return {"Post Title": "My Post", "Published Date": date, "Impressions": str(impressions),
                "Clicks": "20", "Reactions": "10", "Comments": "3", "Shares": "2"}

    def test_no_files_returns_none(self, tmp_path):
        result = collect_linkedin(linkedin_drops_dir=tmp_path)
        assert result is None

    def test_csv_parsed_correctly(self, tmp_path):
        self._write_csv(tmp_path / "export.csv", [self._csv_row()])
        result = collect_linkedin(linkedin_drops_dir=tmp_path)
        assert result is not None
        assert result["platform"] == "linkedin"
        assert result["posts"][0]["impressions"] == 500

    def test_most_recently_modified_wins(self, tmp_path):
        old_file = tmp_path / "old.csv"
        new_file = tmp_path / "new.csv"
        self._write_csv(old_file, [self._csv_row(impressions=100)])
        time.sleep(0.01)
        self._write_csv(new_file, [self._csv_row(impressions=999)])
        result = collect_linkedin(linkedin_drops_dir=tmp_path)
        assert result["posts"][0]["impressions"] == 999

    def test_result_includes_source_file_name(self, tmp_path):
        self._write_csv(tmp_path / "my_export.csv", [self._csv_row()])
        result = collect_linkedin(linkedin_drops_dir=tmp_path)
        assert result["source_file"] == "my_export.csv"

    def test_summary_totals_computed(self, tmp_path):
        self._write_csv(tmp_path / "export.csv", [
            self._csv_row(impressions=100),
            self._csv_row(date="2026-03-02", impressions=200),
        ])
        result = collect_linkedin(linkedin_drops_dir=tmp_path)
        assert result["summary"]["total_impressions"] == 300

    def test_recent_file_no_stale_warning(self, tmp_path, caplog):
        import logging
        self._write_csv(tmp_path / "export.csv", [self._csv_row()])
        with caplog.at_level(logging.WARNING, logger="collectors.linkedin"):
            collect_linkedin(linkedin_drops_dir=tmp_path)
        assert not any("days old" in r.message for r in caplog.records)

    def test_file_under_24h_no_stale_warning(self, tmp_path, caplog):
        import logging, os
        export = tmp_path / "export.csv"
        self._write_csv(export, [self._csv_row()])
        # Set mtime to 23 hours ago — should NOT warn
        os.utime(export, (time.time() - 23 * 3600, time.time() - 23 * 3600))
        with caplog.at_level(logging.WARNING, logger="collectors.linkedin"):
            collect_linkedin(linkedin_drops_dir=tmp_path)
        assert not any("days old" in r.message for r in caplog.records)

    def test_file_over_24h_logs_stale_warning(self, tmp_path, caplog):
        import logging, os
        export = tmp_path / "export.csv"
        self._write_csv(export, [self._csv_row()])
        # Set mtime to 25 hours ago — should warn
        os.utime(export, (time.time() - 25 * 3600, time.time() - 25 * 3600))
        with caplog.at_level(logging.WARNING, logger="collectors.linkedin"):
            collect_linkedin(linkedin_drops_dir=tmp_path)
        assert any("days old" in r.message for r in caplog.records)

    def test_stale_file_logs_warning(self, tmp_path, caplog):
        import logging
        import os
        export = tmp_path / "export.csv"
        self._write_csv(export, [self._csv_row()])
        # Set mtime to 30 days ago
        stale_time = time.time() - (30 * 24 * 60 * 60)
        os.utime(export, (stale_time, stale_time))
        with caplog.at_level(logging.WARNING, logger="collectors.linkedin"):
            collect_linkedin(linkedin_drops_dir=tmp_path)
        assert any("days old" in r.message for r in caplog.records)


class TestMergeImpressionsIntoEngagement:
    """The TOP POSTS left-and-right-side merge: a post appears in both lists
    only when it is top-N by engagement AND top-N by impressions."""

    def test_full_overlap_every_engagement_row_gets_impressions(self):
        engagement = [{"url": "a", "date": "2026-03-01", "engagements": 10},
                      {"url": "b", "date": "2026-03-02", "engagements": 20}]
        impressions = [{"url": "a", "impressions": 100},
                       {"url": "b", "impressions": 200}]
        _merge_impressions_into_engagement(engagement, impressions)
        assert engagement[0]["impressions"] == 100
        assert engagement[1]["impressions"] == 200
        # Other fields are preserved.
        assert engagement[0]["engagements"] == 10
        assert engagement[1]["date"] == "2026-03-02"

    def test_partial_overlap_leaves_missing_rows_without_the_key(self):
        """A row absent from the right-side table has an unknown impressions
        count — the key is omitted so Claude's rate-rendering doesn't treat
        null as zero and emit nonsense."""
        engagement = [{"url": "a"}, {"url": "b"}]
        impressions = [{"url": "a", "impressions": 100}]  # no "b"
        _merge_impressions_into_engagement(engagement, impressions)
        assert engagement[0] == {"url": "a", "impressions": 100}
        assert engagement[1] == {"url": "b"}  # no impressions key at all
        assert "impressions" not in engagement[1]

    def test_empty_right_table_leaves_engagement_unchanged(self):
        engagement = [{"url": "a"}]
        _merge_impressions_into_engagement(engagement, [])
        assert engagement == [{"url": "a"}]

    def test_none_impressions_in_right_table_is_treated_as_unknown(self):
        """pandas-parsed rows can carry impressions=None where the cell was
        empty. Those should not become false 'impressions=None' assertions on
        the engagement row."""
        engagement = [{"url": "a"}]
        impressions = [{"url": "a", "impressions": None}]
        _merge_impressions_into_engagement(engagement, impressions)
        assert "impressions" not in engagement[0]


class TestParseLinkedinPostMeta:
    """The LinkedIn og:*-based media-type classifier (#56)."""

    def _wrap(self, meta: dict[str, str]) -> str:
        """Build the minimal HTML a real LinkedIn post page carries, with
        the og tags under test. Keeps real post HTML intentionally
        synthetic so the test asserts the classifier, not a parse quirk."""
        tags = "\n".join(
            f'<meta property="{k}" content="{v}">' for k, v in meta.items()
        )
        return f'<html><head>{tags}</head><body></body></html>'

    def test_video_detected_from_og_video(self):
        from collectors.linkedin import _parse_linkedin_post_meta
        html = self._wrap({
            "og:description": "A clip from the latest talk",
            "og:type": "video.other",
            "og:video": "https://media.licdn.com/dms/document/.../video.mp4",
        })
        text, media_type = _parse_linkedin_post_meta(html)
        assert media_type == "video"
        assert text == "A clip from the latest talk"

    def test_external_video_link_share_is_classified_as_link_not_video(self):
        """A YouTube/Vimeo/Loom share carries og:type=article AND an
        og:video pointing at the external domain. LinkedIn renders those
        as link previews with video thumbs, not as native videos — the
        W38 analysis needs them bucketed as 'link', not 'video'."""
        from collectors.linkedin import _parse_linkedin_post_meta
        html = self._wrap({
            "og:description": "Great talk on tenure",
            "og:type": "article",
            "og:video": "https://www.youtube.com/embed/abc123",
            "og:image": "https://i.ytimg.com/vi/abc123/hqdefault.jpg",
        })
        _, media_type = _parse_linkedin_post_meta(html)
        assert media_type == "link"

    def test_link_share_detected_from_og_type_article(self):
        from collectors.linkedin import _parse_linkedin_post_meta
        html = self._wrap({
            "og:description": "Great piece on tenure",
            "og:type": "article",
            "og:image": "https://external.site/preview.jpg",
        })
        _, media_type = _parse_linkedin_post_meta(html)
        assert media_type == "link"

    def test_image_detected_from_feedshare_og_image(self):
        """An image post carries og:type="article" alongside the feedshare
        og:image. The feedshare marker takes precedence over article."""
        from collectors.linkedin import _parse_linkedin_post_meta
        html = self._wrap({
            "og:description": "Photo from the event",
            "og:type": "article",
            "og:image": "https://media.licdn.com/dms/image/v2/.../feedshare-document-images/0.jpg",
        })
        _, media_type = _parse_linkedin_post_meta(html)
        assert media_type == "image"

    def test_image_detected_when_profile_photo_precedes_feedshare(self):
        """LinkedIn renders multiple og:image tags on an image post —
        profile-displayphoto first, feedshare image second. A single
        `re.search` would pick the profile URL (no feedshare), fall through
        to the article branch, and mis-classify the post as 'link'. The
        W38 signal #56 was meant to recover depends on this working."""
        from collectors.linkedin import _parse_linkedin_post_meta
        # Deliberately author profile-displayphoto FIRST, then feedshare.
        html = (
            '<html><head>'
            '<meta property="og:description" content="Photo from the event">'
            '<meta property="og:type" content="article">'
            '<meta property="og:image" content="https://media.licdn.com/dms/image/v2/profile-displayphoto/0.jpg">'
            '<meta property="og:image" content="https://media.licdn.com/dms/image/v2/feedshare-document-images/0.jpg">'
            '</head><body></body></html>'
        )
        _, media_type = _parse_linkedin_post_meta(html)
        assert media_type == "image"

    def test_text_only_when_og_image_is_the_author_profile_photo(self):
        """og:image is set on every LinkedIn post including plain text —
        it falls back to the author's profile photo. Presence alone must
        not classify a text post as 'image'."""
        from collectors.linkedin import _parse_linkedin_post_meta
        html = self._wrap({
            "og:description": "Just a text thought",
            "og:type": "profile",
            "og:image": "https://media.licdn.com/dms/image/v2/profile-displayphoto/0.jpg",
        })
        _, media_type = _parse_linkedin_post_meta(html)
        assert media_type == "text"

    def test_text_when_no_meta_tags_present(self):
        from collectors.linkedin import _parse_linkedin_post_meta
        text, media_type = _parse_linkedin_post_meta("<html></html>")
        assert text is None
        assert media_type == "text"

    def test_strips_trailing_comment_count_from_description(self):
        from collectors.linkedin import _parse_linkedin_post_meta
        html = self._wrap({
            "og:description": "A short post | 28 comments on LinkedIn",
        })
        text, _ = _parse_linkedin_post_meta(html)
        assert text == "A short post"


# ---------------------------------------------------------------------------
# Substack (file-based — no HTTP needed)
# ---------------------------------------------------------------------------

class TestCollectSubstack:
    def _write_csv(self, path: Path, rows: list[dict]) -> None:
        with path.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)

    def _csv_row(self, title: str = "My Post", date: str = "2026-03-01",
                 delivered: int = 500, open_rate: float = 0.4) -> dict:
        return {"title": title, "post_date": date, "delivered": str(delivered),
                "open_rate": str(open_rate), "likes": "10", "comments": "2", "shares": "1"}

    def test_no_files_returns_none(self, tmp_path):
        from collect import collect_substack
        result = collect_substack(substack_drops_dir=tmp_path)
        assert result is None

    def test_csv_parsed_correctly(self, tmp_path):
        from collect import collect_substack
        self._write_csv(tmp_path / "export.csv", [self._csv_row()])
        result = collect_substack(substack_drops_dir=tmp_path)
        assert result is not None
        assert result["platform"] == "substack"

    def test_recent_file_no_stale_warning(self, tmp_path, caplog):
        import logging
        from collect import collect_substack
        self._write_csv(tmp_path / "export.csv", [self._csv_row()])
        with caplog.at_level(logging.WARNING, logger="collectors.substack"):
            collect_substack(substack_drops_dir=tmp_path)
        assert not any("days old" in r.message for r in caplog.records)

    def test_stale_file_logs_warning(self, tmp_path, caplog):
        import logging
        import os
        from collect import collect_substack
        export = tmp_path / "export.csv"
        self._write_csv(export, [self._csv_row()])
        stale_time = time.time() - (30 * 24 * 60 * 60)
        os.utime(export, (stale_time, stale_time))
        with caplog.at_level(logging.WARNING, logger="collectors.substack"):
            collect_substack(substack_drops_dir=tmp_path)
        assert any("days old" in r.message for r in caplog.records)

    def test_file_under_24h_no_stale_warning(self, tmp_path, caplog):
        import logging, os
        from collect import collect_substack
        export = tmp_path / "export.csv"
        self._write_csv(export, [self._csv_row()])
        # 23 hours old — should NOT warn
        os.utime(export, (time.time() - 23 * 3600, time.time() - 23 * 3600))
        with caplog.at_level(logging.WARNING, logger="collectors.substack"):
            collect_substack(substack_drops_dir=tmp_path)
        assert not any("hours" in r.message for r in caplog.records)

    def test_file_over_24h_logs_stale_warning(self, tmp_path, caplog):
        import logging, os
        from collect import collect_substack
        export = tmp_path / "export.csv"
        self._write_csv(export, [self._csv_row()])
        # 25 hours old — should warn
        os.utime(export, (time.time() - 25 * 3600, time.time() - 25 * 3600))
        with caplog.at_level(logging.WARNING, logger="collectors.substack"):
            collect_substack(substack_drops_dir=tmp_path)
        assert any("hours" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# O'Reilly (file-based — no HTTP needed)
# ---------------------------------------------------------------------------

# Minimal O'Reilly Payment Remittance Advice .eml — mirrors the real Oracle BI
# Publisher format. "Amount Withheld" column is intentionally empty (no text node)
# which is consistent with real files. Parser must handle 7-token data rows.
OREILLY_EML_TEMPLATE = """\
From: payables@oreilly.com
To: test@example.com
Subject: O'Reilly Payment Advice: paper document number - 999999
MIME-Version: 1.0
Content-Type: text/html; charset=UTF-8

<!DOCTYPE html>
<html><head><style>.x{{}}</style></head><body>
<table>
  <tr><td>Payment Remittance Advice</td></tr>
  <tr><td>{payment_date_display}</td></tr>
</table>
<table>
  <tr><td><b>Payment Reference Number</b></td><td>{payment_ref}</td></tr>
  <tr><td><b>Paper Document Number</b></td><td>{doc_number}</td></tr>
  <tr><td><b>Payment Date</b></td><td>{payment_date_display}</td></tr>
  <tr><td><b>Payment Currency</b></td><td>{currency}</td></tr>
  <tr><td><b>Payment Amount</b></td><td>{amount}</td></tr>
</table>
<table>
  <tr><td><b>Remittance Detail</b></td></tr>
  <tr>
    <td><b>Document Reference Number</b></td>
    <td><b>Document Date</b></td>
    <td><b>Description</b></td>
    <td><b>Document Amount</b></td>
    <td><b>Document Currency</b></td>
    <td><b>Amount Withheld</b></td>
    <td><b>Discount Taken</b></td>
    <td><b>Amount Paid</b></td>
  </tr>
  <tr>
    <td>{doc_ref}</td>
    <td>{doc_date}</td>
    <td>ROYALTY STATEMENT</td>
    <td>{amount}</td>
    <td>{currency}</td>
    <td></td>
    <td>.00</td>
    <td>{amount}</td>
  </tr>
  <tr><td></td><td></td><td></td><td></td><td><b>Total</b></td><td></td><td>.00</td><td>{amount}</td></tr>
</table>
</body></html>
"""


def _write_oreilly_eml(path, payment_date="Jan 15, 2026", amount="250.00",
                       currency="USD", doc_number="210000",
                       payment_ref="123456", doc_ref="AP-1234567",
                       doc_date="14-Jan-26"):
    content = OREILLY_EML_TEMPLATE.format(
        payment_date_display=payment_date, amount=amount, currency=currency,
        doc_number=doc_number, payment_ref=payment_ref,
        doc_ref=doc_ref, doc_date=doc_date,
    )
    path.write_text(content)


class TestCollectOreilly:
    def test_no_files_returns_none(self, tmp_path):
        from collect import collect_oreilly
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        assert result is None

    def test_single_payment_parsed(self, tmp_path):
        from collect import collect_oreilly
        _write_oreilly_eml(tmp_path / "payment.eml")
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        assert result is not None
        assert result["platform"] == "oreilly"
        assert result["payment_count"] == 1
        assert result["payments"][0]["amount"] == 250.0
        assert result["payments"][0]["currency"] == "USD"
        assert result["payments"][0]["payment_date"] == "2026-01-15"

    def test_total_paid_summed_across_files(self, tmp_path):
        from collect import collect_oreilly
        _write_oreilly_eml(tmp_path / "a.eml", amount="100.00", doc_number="111111", payment_ref="111", doc_ref="AP-111")
        _write_oreilly_eml(tmp_path / "b.eml", amount="200.00", doc_number="222222", payment_ref="222", doc_ref="AP-222")
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        assert result["total_paid"] == pytest.approx(300.0)
        assert result["payment_count"] == 2

    def test_payments_sorted_by_date(self, tmp_path):
        from collect import collect_oreilly
        _write_oreilly_eml(tmp_path / "b.eml", payment_date="Mar 01, 2026", doc_number="222222", payment_ref="222", doc_ref="AP-222")
        _write_oreilly_eml(tmp_path / "a.eml", payment_date="Jan 15, 2026", doc_number="111111", payment_ref="111", doc_ref="AP-111")
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        dates = [p["payment_date"] for p in result["payments"]]
        assert dates == sorted(dates)

    def test_line_items_extracted(self, tmp_path):
        from collect import collect_oreilly
        _write_oreilly_eml(tmp_path / "payment.eml", amount="359.79", doc_ref="AP-1410830")
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        items = result["payments"][0]["line_items"]
        assert len(items) == 1
        assert items[0]["doc_ref"] == "AP-1410830"
        assert items[0]["description"] == "ROYALTY STATEMENT"
        assert items[0]["amount_paid"] == pytest.approx(359.79)

    def test_source_file_name_recorded(self, tmp_path):
        from collect import collect_oreilly
        _write_oreilly_eml(tmp_path / "my_payment.eml")
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        assert result["payments"][0]["source_file"] == "my_payment.eml"

    def test_currencies_collected(self, tmp_path):
        from collect import collect_oreilly
        _write_oreilly_eml(tmp_path / "payment.eml", currency="USD")
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        assert "USD" in result["currencies"]

    def test_withheld_amount_parsed_when_present(self, tmp_path):
        """US authors may have tax withheld — 8-token row with Amount Withheld populated."""
        from collect import collect_oreilly
        # Build an eml with a non-empty Amount Withheld cell
        content = OREILLY_EML_TEMPLATE.replace(
            "<td></td>\n    <td>.00</td>",
            "<td>25.00</td>\n    <td>.00</td>",
        )
        (tmp_path / "payment.eml").write_text(content.format(
            payment_date_display="Jan 15, 2026", amount="250.00", currency="USD",
            doc_number="210000", payment_ref="123456",
            doc_ref="AP-1234567", doc_date="14-Jan-26",
        ))
        result = collect_oreilly(oreilly_drops_dir=tmp_path)
        assert result is not None
        items = result["payments"][0]["line_items"]
        assert len(items) == 1
        assert items[0]["amount_withheld"] == pytest.approx(25.0)

    def test_recent_payment_no_staleness_warning(self, tmp_path, caplog):
        """Payment < 25 days ago — no warning about new statement."""
        import logging
        from unittest.mock import patch
        from datetime import datetime, timezone
        from collect import collect_oreilly
        # Fix "now" to 2026-03-20; payment on 2026-03-10 = 10 days ago → no warn
        fixed_now = datetime(2026, 3, 20, tzinfo=timezone.utc)
        _write_oreilly_eml(tmp_path / "payment.eml", payment_date="Mar 10, 2026")
        with patch("collectors.oreilly._utcnow", return_value=fixed_now):
            with caplog.at_level(logging.WARNING, logger="collectors.oreilly"):
                collect_oreilly(oreilly_drops_dir=tmp_path)
        assert not any("days ago" in r.message for r in caplog.records)

    def test_old_payment_logs_staleness_warning(self, tmp_path, caplog):
        """Payment ≥ 25 days ago — warn about checking email for new statement."""
        import logging
        from unittest.mock import patch
        from datetime import datetime, timezone
        from collect import collect_oreilly
        # Fix "now" to 2026-03-20; payment on 2026-01-15 = 64 days ago → warn
        fixed_now = datetime(2026, 3, 20, tzinfo=timezone.utc)
        _write_oreilly_eml(tmp_path / "payment.eml", payment_date="Jan 15, 2026")
        with patch("collectors.oreilly._utcnow", return_value=fixed_now):
            with caplog.at_level(logging.WARNING, logger="collectors.oreilly"):
                collect_oreilly(oreilly_drops_dir=tmp_path)
        assert any("days ago" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# Amazon
# ---------------------------------------------------------------------------

AMAZON_HTML = """
<html><body>
<span id="productTitle">My Book Title</span>
<span>4.5 out of 5 stars</span>
<span aria-label="123 Reviews" class="acrCustomerReviewText">123 Reviews</span>
<span>#1,234 in Books</span>
</body></html>
"""


class TestCollectAmazon:
    def test_happy_path_returns_data(self, respx_mock):
        respx_mock.get("https://www.amazon.com/dp/B0CW1MYCGK").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        result = collect_amazon(["B0CW1MYCGK"], marketplaces=["amazon.com"])
        assert result is not None
        assert result["platform"] == "amazon"
        book = result["by_marketplace"]["amazon.com"][0]
        assert book["asin"] == "B0CW1MYCGK"
        assert book["rating"] == 4.5
        assert book["best_sellers_rank"] == 1234

    def test_no_asins_returns_none(self):
        result = collect_amazon([], marketplaces=["amazon.com"])
        assert result is None

    def test_404_for_one_asin_skipped(self, respx_mock, monkeypatch):
        monkeypatch.setattr("collectors.amazon.time.sleep", lambda _: None)
        respx_mock.get("https://www.amazon.com/dp/BADASIN").mock(
            return_value=httpx.Response(404)
        )
        respx_mock.get("https://www.amazon.com/dp/B0CW1MYCGK").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        result = collect_amazon(["BADASIN", "B0CW1MYCGK"], marketplaces=["amazon.com"])
        assert result is not None
        asins = [b["asin"] for b in result["by_marketplace"]["amazon.com"]]
        assert "BADASIN" not in asins
        assert "B0CW1MYCGK" in asins

    def test_all_asins_fail_returns_none(self, respx_mock):
        respx_mock.get("https://www.amazon.com/dp/BAD1").mock(return_value=httpx.Response(404))
        result = collect_amazon(["BAD1"], marketplaces=["amazon.com"])
        assert result is None

    def test_multiple_marketplaces_all_queried(self, respx_mock):
        respx_mock.get("https://www.amazon.com/dp/B0CW1MYCGK").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        respx_mock.get("https://www.amazon.co.uk/dp/B0CW1MYCGK").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        result = collect_amazon(["B0CW1MYCGK"], marketplaces=["amazon.com", "amazon.co.uk"])
        assert "amazon.com" in result["by_marketplace"]
        assert "amazon.co.uk" in result["by_marketplace"]

    def test_captcha_page_skips_rest_of_marketplace(self, respx_mock, monkeypatch, caplog):
        """A bot-check page (not a transient fetch error) should drop the whole
        marketplace instead of filling it with all-nulls per ASIN."""
        import logging
        monkeypatch.setattr("collectors.amazon.time.sleep", lambda _: None)
        captcha_html = (
            '<html><body><form action="/errors/validateCaptcha">'
            '<input id="captchacharacters" name="field-keywords"></form></body></html>'
        )
        respx_mock.get("https://www.amazon.co.uk/dp/B0CW1MYCGK").mock(
            return_value=httpx.Response(200, text=captcha_html)
        )
        # A second ASIN that would succeed if the collector didn't bail.
        respx_mock.get("https://www.amazon.co.uk/dp/B0OTHER").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        with caplog.at_level(logging.WARNING, logger="collectors.amazon"):
            result = collect_amazon(["B0CW1MYCGK", "B0OTHER"], marketplaces=["amazon.co.uk"])
        # Whole marketplace dropped; result is None because no other marketplaces.
        assert result is None
        assert any("bot detection triggered" in r.message for r in caplog.records)

    def test_captcha_detected_even_when_served_with_503(self, respx_mock, monkeypatch, caplog):
        """Amazon sometimes serves the CAPTCHA page with HTTP 503. If we only
        checked the marker after raise_for_status(), the generic http-error
        arm would retry the next ASIN against the same blocked IP."""
        import logging
        monkeypatch.setattr("collectors.amazon.time.sleep", lambda _: None)
        captcha_html = (
            '<html><body><form action="/errors/validateCaptcha">'
            '<input id="captchacharacters" name="field-keywords"></form></body></html>'
        )
        respx_mock.get("https://www.amazon.co.uk/dp/B0A").mock(
            return_value=httpx.Response(503, text=captcha_html)
        )
        respx_mock.get("https://www.amazon.co.uk/dp/B0B").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        with caplog.at_level(logging.WARNING, logger="collectors.amazon"):
            result = collect_amazon(["B0A", "B0B"], marketplaces=["amazon.co.uk"])
        assert result is None
        assert any("bot detection triggered" in r.message for r in caplog.records)

    def test_captcha_mid_batch_discards_earlier_successes(self, respx_mock, monkeypatch, caplog):
        """When the block fires after a few successful fetches, those earlier
        ASINs are discarded too — the warning says 'dropping marketplace', the
        output must not silently include a truncated prefix. Otherwise a
        downstream rank comparison treats a short list as complete."""
        import logging
        monkeypatch.setattr("collectors.amazon.time.sleep", lambda _: None)
        captcha_html = (
            '<html><body><input id="captchacharacters"></body></html>'
        )
        respx_mock.get("https://www.amazon.co.uk/dp/B0A").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        respx_mock.get("https://www.amazon.co.uk/dp/B0B").mock(
            return_value=httpx.Response(200, text=captcha_html)
        )
        respx_mock.get("https://www.amazon.co.uk/dp/B0C").mock(
            return_value=httpx.Response(200, text=AMAZON_HTML)
        )
        with caplog.at_level(logging.WARNING, logger="collectors.amazon"):
            result = collect_amazon(["B0A", "B0B", "B0C"], marketplaces=["amazon.co.uk"])
        # amazon.co.uk is entirely absent — not partially present with B0A only.
        assert result is None
        # The warning tells the operator which ASIN triggered the block and
        # that earlier successes were dropped.
        assert any(
            "B0B" in r.message and "earlier ASINs discarded" in r.message
            for r in caplog.records
        )

    def test_captcha_detection_does_not_match_product_page_mentioning_captcha(self, respx_mock):
        """A legit product page whose body text happens to mention 'captcha'
        (e.g. a book about CAPTCHAs) must NOT be classified as a bot-check
        page — the detector keys on the specific element id, not a substring."""
        legit_with_captcha_in_copy = AMAZON_HTML.replace(
            "<span", "<span>Guide to CAPTCHAs and bot protection</span><span", 1
        )
        respx_mock.get("https://www.amazon.com/dp/B0CW1MYCGK").mock(
            return_value=httpx.Response(200, text=legit_with_captcha_in_copy)
        )
        result = collect_amazon(["B0CW1MYCGK"], marketplaces=["amazon.com"])
        assert result is not None
        assert result["by_marketplace"]["amazon.com"][0]["asin"] == "B0CW1MYCGK"


# ---------------------------------------------------------------------------
# PostHog
# ---------------------------------------------------------------------------

class TestCollectPosthog:
    HOST = "https://us.i.posthog.com"
    URL = f"{HOST}/api/projects/42/query/"
    FILTER = "www.example.com"

    def _mock_all(self, respx_mock,
                  overview=(1000, 800),
                  daily=((["2026-03-01", 500, 400], ["2026-03-02", 500, 400])),
                  top_pages=((["/", 300, 250],)),
                  top_refs=((["cate.blog", 120],)),
                  distinct_hosts=None):
        """
        Mock the four core HogQL calls, plus an optional fifth distinct-hosts
        diagnostic (fired only when no host_filter is set).
        """
        responses = [
            httpx.Response(200, json={"results": [list(overview)]}),
            httpx.Response(200, json={"results": [list(r) for r in daily]}),
            httpx.Response(200, json={"results": [list(r) for r in top_pages]}),
            httpx.Response(200, json={"results": [list(r) for r in top_refs]}),
        ]
        if distinct_hosts is not None:
            responses.append(httpx.Response(200, json={"results": distinct_hosts}))
        respx_mock.post(self.URL).mock(side_effect=responses)

    def test_happy_path(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_posthog("phx_key", "42", host=self.HOST, since=SINCE,
                                 host_filter=self.FILTER)
        assert result is not None
        assert result["platform"] == "posthog"
        assert result["page_views"] == 1000
        assert result["visitors"] == 800
        assert len(result["daily"]) == 2
        assert result["daily"][0] == {"date": "2026-03-01", "page_views": 500, "visitors": 400}
        assert result["top_pages"][0] == {"path": "/", "page_views": 300, "visitors": 250}
        assert result["top_referrers"][0] == {"referrer": "cate.blog", "page_views": 120}
        assert result["host_filter"] == [self.FILTER]

    def test_overview_failure_returns_none(self, respx_mock):
        respx_mock.post(self.URL).mock(return_value=httpx.Response(401, text="unauthorised"))
        result = collect_posthog("bad_key", "42", host=self.HOST, since=SINCE,
                                 host_filter=self.FILTER)
        assert result is None

    def test_daily_failure_returns_empty_list(self, respx_mock):
        respx_mock.post(self.URL).mock(side_effect=[
            httpx.Response(200, json={"results": [[100, 80]]}),
            httpx.Response(500, text="oops"),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),
        ])
        result = collect_posthog("k", "42", host=self.HOST, since=SINCE,
                                 host_filter=self.FILTER)
        assert result is not None
        assert result["page_views"] == 100
        assert result["daily"] == []

    def test_default_host(self, respx_mock):
        respx_mock.post("https://us.i.posthog.com/api/projects/42/query/").mock(
            side_effect=[
                httpx.Response(200, json={"results": [[0, 0]]}),      # overview
                httpx.Response(200, json={"results": []}),            # daily
                httpx.Response(200, json={"results": []}),            # top_pages
                httpx.Response(200, json={"results": []}),            # top_referrers
            ]
        )
        result = collect_posthog("k", "42", since=SINCE, host_filter=self.FILTER)
        assert result is not None
        assert result["page_views"] == 0

    def test_empty_results_still_valid(self, respx_mock):
        self._mock_all(respx_mock, overview=(0, 0), daily=(), top_pages=(), top_refs=())
        result = collect_posthog("k", "42", host=self.HOST, since=SINCE,
                                 host_filter=self.FILTER)
        assert result["page_views"] == 0
        assert result["visitors"] == 0
        assert result["daily"] == []
        assert result["top_pages"] == []
        assert result["top_referrers"] == []

    # --- host_filter behaviour -----------------------------------------

    def test_host_filter_injected_into_queries(self, respx_mock):
        """When host_filter is set, every query body must include the filter."""
        route = respx_mock.post(self.URL).mock(side_effect=[
            httpx.Response(200, json={"results": [[10, 5]]}),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),
        ])
        collect_posthog("k", "42", host=self.HOST, since=SINCE,
                        host_filter="www.example.com")
        # respx captures each call in .calls; check each request body includes the filter clause
        for call in route.calls:
            body = call.request.content.decode()
            assert "properties.$host = 'www.example.com'" in body

    def test_host_filter_list(self, respx_mock):
        respx_mock.post(self.URL).mock(side_effect=[
            httpx.Response(200, json={"results": [[10, 5]]}),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),
        ])
        result = collect_posthog("k", "42", host=self.HOST, since=SINCE,
                                 host_filter=["www.a.com", "www.b.com"])
        assert result["host_filter"] == ["www.a.com", "www.b.com"]

    def test_invalid_host_filter_dropped(self, respx_mock, caplog):
        """Values that aren't plain hostnames are dropped with a warning."""
        respx_mock.post(self.URL).mock(side_effect=[
            httpx.Response(200, json={"results": [[10, 5]]}),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),
            httpx.Response(200, json={"results": []}),  # distinct-hosts diagnostic
        ])
        with caplog.at_level("WARNING"):
            result = collect_posthog(
                "k", "42", host=self.HOST, since=SINCE,
                host_filter=["www.good.com' OR 1=1--", ""],
            )
        # Both entries invalid → no filter applied
        assert result["host_filter"] == []
        assert any("invalid hostname" in m for m in [r.getMessage() for r in caplog.records])

    def test_no_filter_multiple_hosts_warns(self, respx_mock, caplog):
        """When no host_filter is set and multiple $host values exist, warn."""
        self._mock_all(
            respx_mock,
            distinct_hosts=[["www.prod.com", 100], ["preview.example.com", 30]],
        )
        with caplog.at_level("WARNING"):
            collect_posthog("k", "42", host=self.HOST, since=SINCE)
        msgs = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        assert any("no host_filter" in m and "preview.example.com" in m for m in msgs)

    def test_no_filter_single_host_no_warning(self, respx_mock, caplog):
        """No warning when there's genuinely only one host."""
        self._mock_all(
            respx_mock,
            distinct_hosts=[["www.only.com", 500]],
        )
        with caplog.at_level("WARNING"):
            collect_posthog("k", "42", host=self.HOST, since=SINCE)
        assert not any("no host_filter" in m for m in [r.getMessage() for r in caplog.records])

    # --- defensive parsing --------------------------------------------

    def test_malformed_daily_row_skipped(self, respx_mock):
        """A row that's too short must not crash the collector."""
        self._mock_all(
            respx_mock,
            daily=([["2026-03-01", 500, 400], ["short"]]),
        )
        result = collect_posthog("k", "42", host=self.HOST, since=SINCE,
                                 host_filter=self.FILTER)
        assert len(result["daily"]) == 1
        assert result["daily"][0]["date"] == "2026-03-01"

    def test_non_json_response_returns_none(self, respx_mock):
        """A 200 with a non-JSON body (proxy error page) must not crash."""
        respx_mock.post(self.URL).mock(return_value=httpx.Response(
            200, content=b"<html>proxy 502 error</html>",
            headers={"content-type": "text/html"},
        ))
        result = collect_posthog("k", "42", host=self.HOST, since=SINCE,
                                 host_filter=self.FILTER)
        assert result is None


# ---------------------------------------------------------------------------
# GoatCounter
# ---------------------------------------------------------------------------

class TestCollectGoatcounter:
    BASE = "https://mysite.goatcounter.com/api/v0"

    def _mock_all(self, respx_mock, hits=None, total=None):
        respx_mock.get(f"{self.BASE}/stats/total").mock(
            return_value=httpx.Response(200, json=total or {"total": 1500, "total_events": 200})
        )
        respx_mock.get(f"{self.BASE}/stats/hits").mock(
            return_value=httpx.Response(200, json={"hits": hits or [
                {"path": "/", "event": False, "count": 1300},
                {"path": "/about", "event": False, "count": 200},
                {"path": "result/trike", "event": True, "count": 120},
                {"path": "result/mpr", "event": True, "count": 80},
            ]})
        )

    def test_happy_path_returns_data(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result is not None
        assert result["platform"] == "goatcounter"
        assert result["total_visitors"] == 1500
        assert result["total_events"] == 200

    def test_page_paths_in_top_paths(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_goatcounter("mysite", "token", since=SINCE)
        paths = [h["path"] for h in result["top_paths"]]
        assert "/" in paths
        assert "/about" in paths

    def test_events_separated_from_paths(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_goatcounter("mysite", "token", since=SINCE)
        events = [e["event"] for e in result["events"]]
        assert "result/trike" in events
        assert "result/mpr" in events

    def test_events_not_in_top_paths(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_goatcounter("mysite", "token", since=SINCE)
        paths = [h["path"] for h in result["top_paths"]]
        assert not any(p.startswith("result/") for p in paths)

    def test_no_events_returns_empty_list(self, respx_mock):
        self._mock_all(respx_mock, hits=[{"path": "/", "event": False, "count": 500}])
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result["events"] == []

    def test_api_error_returns_none(self, respx_mock):
        respx_mock.get(f"{self.BASE}/stats/total").mock(
            return_value=httpx.Response(401, json={"error": "unauthorized"})
        )
        result = collect_goatcounter("mysite", "badtoken", since=SINCE)
        assert result is None

    def test_period_dates_in_result(self, respx_mock):
        self._mock_all(respx_mock)
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result["period_start"] == SINCE.strftime("%Y-%m-%d")

    def test_null_hits_field_returns_empty_lists(self, respx_mock):
        """API returning {"hits": null} is handled safely (not a TypeError)."""
        respx_mock.get(f"{self.BASE}/stats/total").mock(
            return_value=httpx.Response(200, json={"total": 5, "total_events": 0})
        )
        respx_mock.get(f"{self.BASE}/stats/hits").mock(
            return_value=httpx.Response(200, json={"hits": None})
        )
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result is not None
        assert result["top_paths"] == []
        assert result["events"] == []

    def test_timeout_returns_none(self, respx_mock, monkeypatch):
        """A persistent timeout is caught and returns None after retry."""
        import collectors.goatcounter as gc
        monkeypatch.setattr(gc, "_RETRY_BACKOFF_SECONDS", 0)
        respx_mock.get(f"{self.BASE}/stats/total").mock(
            side_effect=httpx.TimeoutException("timed out")
        )
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result is None

    def test_hits_api_error_returns_none(self, respx_mock, monkeypatch):
        """Non-2xx on stats/hits (after stats/total succeeds) returns None
        after the retry on 429 also fails."""
        import collectors.goatcounter as gc
        monkeypatch.setattr(gc, "_RETRY_BACKOFF_SECONDS", 0)
        respx_mock.get(f"{self.BASE}/stats/total").mock(
            return_value=httpx.Response(200, json={"total": 5, "total_events": 0})
        )
        respx_mock.get(f"{self.BASE}/stats/hits").mock(
            return_value=httpx.Response(429, json={"error": "rate limited"})
        )
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result is None

    def test_transient_5xx_recovers_on_retry(self, respx_mock, monkeypatch):
        """A single 503 followed by a 200 succeeds — retry recovers the run."""
        import collectors.goatcounter as gc
        monkeypatch.setattr(gc, "_RETRY_BACKOFF_SECONDS", 0)
        respx_mock.get(f"{self.BASE}/stats/total").mock(
            side_effect=[
                httpx.Response(503, text="upstream busy"),
                httpx.Response(200, json={"total": 42, "total_events": 3}),
            ]
        )
        respx_mock.get(f"{self.BASE}/stats/hits").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result is not None
        assert result["total_visitors"] == 42

    def test_timeout_recovers_on_retry(self, respx_mock, monkeypatch):
        """A single timeout followed by a 200 succeeds — retry recovers."""
        import collectors.goatcounter as gc
        monkeypatch.setattr(gc, "_RETRY_BACKOFF_SECONDS", 0)
        respx_mock.get(f"{self.BASE}/stats/total").mock(
            side_effect=[
                httpx.TimeoutException("first attempt timed out"),
                httpx.Response(200, json={"total": 7, "total_events": 1}),
            ]
        )
        respx_mock.get(f"{self.BASE}/stats/hits").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        result = collect_goatcounter("mysite", "token", since=SINCE)
        assert result is not None
        assert result["total_visitors"] == 7

    def test_auth_error_not_retried(self, respx_mock, monkeypatch):
        """401/403 must NOT trigger a retry — bad token won't fix itself."""
        import collectors.goatcounter as gc
        monkeypatch.setattr(gc, "_RETRY_BACKOFF_SECONDS", 0)
        route = respx_mock.get(f"{self.BASE}/stats/total").mock(
            return_value=httpx.Response(401, json={"error": "unauthorized"})
        )
        result = collect_goatcounter("mysite", "badtoken", since=SINCE)
        assert result is None
        assert route.call_count == 1


# ---------------------------------------------------------------------------
# collect_mentions
# ---------------------------------------------------------------------------

def _hn_hit(domain: str, tag: str) -> dict:
    return {
        "objectID": f"{domain}-{tag}-1",
        "title": f"Found {domain}", "url": f"https://{domain}/post",
        "points": 10, "num_comments": 2,
        "created_at": RECENT[:10], "author": "someone",
    }


class TestCollectMentions:
    def test_empty_domains_returns_none(self):
        result = collect_mentions(domains=[], since=SINCE)
        assert result is None

    def test_single_domain_queries_hn_story_and_comment(self, respx_mock):
        hn = respx_mock.get("https://hn.algolia.com/api/v1/search_by_date")
        hn.mock(side_effect=lambda req: httpx.Response(200, json={"hits": [
            _hn_hit(req.url.params["query"], req.url.params["tags"])
        ]}))
        result = collect_mentions(domains=["example.com"], since=SINCE)
        assert hn.call_count == 2  # story + comment
        assert result is not None

    def test_multiple_domains_all_queried(self, respx_mock):
        hn = respx_mock.get("https://hn.algolia.com/api/v1/search_by_date")
        hn.mock(side_effect=lambda req: httpx.Response(200, json={"hits": [
            _hn_hit(req.url.params["query"], req.url.params["tags"])
        ]}))
        domains = ["example.com", "example.org", "example.net"]
        collect_mentions(domains=domains, since=SINCE)
        assert hn.call_count == len(domains) * 2

    def test_each_domain_used_as_hn_query(self, respx_mock):
        hn = respx_mock.get("https://hn.algolia.com/api/v1/search_by_date")
        hn.mock(side_effect=lambda req: httpx.Response(200, json={"hits": [
            _hn_hit(req.url.params["query"], req.url.params["tags"])
        ]}))
        domains = ["example.com", "example.org"]
        collect_mentions(domains=domains, since=SINCE)
        queried = {req.url.params["query"] for req, _ in hn.calls}
        assert queried == set(domains)

    def test_hn_hit_not_matching_domain_filtered(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": [
                {"objectID": "x1", "title": "Unrelated content", "url": "https://other.com/",
                 "points": 5, "num_comments": 0, "created_at": RECENT[:10], "author": "user"},
            ]})
        )
        result = collect_mentions(domains=["example.com"], since=SINCE)
        assert result["sources"]["hacker_news"] == []

    def test_no_mastodon_token_skips_mastodon(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        result = collect_mentions(
            domains=["example.com"], since=SINCE,
            mastodon_instance="hachyderm.io", mastodon_access_token="",
        )
        assert "mastodon" not in result["sources"]

    def test_mastodon_mentions_fetched_with_token(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        respx_mock.get("https://hachyderm.io/api/v1/notifications").mock(
            return_value=httpx.Response(200, json=[
                {"created_at": RECENT, "account": {"acct": "friend@m.social"},
                 "status": {"content": "<p>great post</p>", "url": ""}},
            ], headers={})
        )
        result = collect_mentions(
            domains=["example.com"], since=SINCE,
            mastodon_instance="hachyderm.io", mastodon_access_token="tok",
        )
        assert "mastodon" in result["sources"]
        assert result["sources"]["mastodon"][0]["from"] == "friend@m.social"

    def test_mastodon_mention_url_points_at_local_remote_user(self, respx_mock):
        """Remote-user mention: URL rewrites to our instance so Cate can
        interact (fav, boost, reply) while logged in. The local status id
        and the remote-URL id are deliberately different so this proves
        the local id is read from `status.id` rather than parsed from the
        remote URL."""
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        respx_mock.get("https://hachyderm.io/api/v1/notifications").mock(
            return_value=httpx.Response(200, json=[
                {"created_at": RECENT, "account": {"acct": "friend@m.social"},
                 "status": {"id": "99", "content": "<p>hi</p>",
                            "url": "https://m.social/@friend/12345"}},
            ], headers={})
        )
        result = collect_mentions(
            domains=["cate.blog"], since=SINCE,
            mastodon_instance="hachyderm.io", mastodon_access_token="tok",
        )
        assert result["sources"]["mastodon"][0]["url"] == \
            "https://hachyderm.io/@friend@m.social/99"

    def test_mastodon_mention_url_points_at_local_local_user(self, respx_mock):
        """Local-user mention (acct is a bare username with no @domain):
        URL stays on our instance with the bare handle."""
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        respx_mock.get("https://hachyderm.io/api/v1/notifications").mock(
            return_value=httpx.Response(200, json=[
                {"created_at": RECENT, "account": {"acct": "localpal"},
                 "status": {"id": "7777", "content": "<p>hi</p>",
                            "url": "https://hachyderm.io/@localpal/7777"}},
            ], headers={})
        )
        result = collect_mentions(
            domains=["cate.blog"], since=SINCE,
            mastodon_instance="hachyderm.io", mastodon_access_token="tok",
        )
        assert result["sources"]["mastodon"][0]["url"] == \
            "https://hachyderm.io/@localpal/7777"

    def test_mastodon_mention_tolerates_null_account_and_status(self, respx_mock):
        """Mastodon returns `null` (not an empty object) for the account/status
        of deleted or suspended authors, and sometimes returns the key with a
        `null` value for individual fields (an acct that failed webfinger, a
        moderated status whose content is redacted). The parser must not
        crash on any of these shapes, must not pass `None` downstream as a
        string, and the rest of the batch must still be collected."""
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        respx_mock.get("https://hachyderm.io/api/v1/notifications").mock(
            return_value=httpx.Response(200, json=[
                # Deleted author — account is null.
                {"created_at": RECENT, "account": None,
                 "status": {"id": "97", "content": "x",
                            "url": "https://m.social/@gone/97"}},
                # Deleted status — status is null.
                {"created_at": RECENT, "account": {"acct": "friend@m.social"},
                 "status": None},
                # Key present, value null — webfinger-failed acct AND
                # redacted/moderated content.
                {"created_at": RECENT, "account": {"acct": None},
                 "status": {"id": "88", "content": None,
                            "url": "https://m.social/@x/88"}},
                # Alongside a healthy one, to prove the batch isn't dropped.
                {"created_at": RECENT, "account": {"acct": "ok@m.social"},
                 "status": {"id": "77", "content": "hi",
                            "url": "https://m.social/@ok/42"}},
            ], headers={})
        )
        result = collect_mentions(
            domains=["cate.blog"], since=SINCE,
            mastodon_instance="hachyderm.io", mastodon_access_token="tok",
        )
        mastodon = result["sources"]["mastodon"]
        # All four survived — no null field aborted the batch.
        assert len(mastodon) == 4
        # Null account → acct is "", URL falls back to the status URL.
        assert mastodon[0]["from"] == ""
        assert mastodon[0]["url"] == "https://m.social/@gone/97"
        # Null status → status_id is "", URL is "" from the fallback.
        assert mastodon[1]["from"] == "friend@m.social"
        assert mastodon[1]["url"] == ""
        # Null-valued acct AND null-valued content → both coerced to ""
        # rather than left as None.
        assert mastodon[2]["from"] == ""
        assert mastodon[2]["content"] == ""
        # Healthy one still gets the local-instance URL (id 77, not 42).
        assert mastodon[3]["url"] == "https://hachyderm.io/@ok@m.social/77"

    def test_mastodon_pagination_capped(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        next_link = '<https://hachyderm.io/api/v1/notifications?max_id=99>; rel="next"'
        masto = respx_mock.get("https://hachyderm.io/api/v1/notifications")
        masto.mock(return_value=httpx.Response(200, json=[
            {"created_at": RECENT, "account": {"acct": "x@m.social"},
             "status": {"content": "hi", "url": ""}}
        ], headers={"Link": next_link}))
        collect_mentions(
            domains=["example.com"], since=SINCE,
            mastodon_instance="hachyderm.io", mastodon_access_token="tok",
        )
        assert masto.call_count <= 5

    def test_no_bluesky_password_skips_bluesky(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        result = collect_mentions(
            domains=["example.com"], since=SINCE,
            bluesky_handle="alice.bsky.social", bluesky_app_password="",
        )
        assert "bluesky" not in result["sources"]

    def test_bluesky_mentions_fetched_with_password(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        respx_mock.post("https://bsky.social/xrpc/com.atproto.server.createSession").mock(
            return_value=httpx.Response(200, json={"accessJwt": "jwt123"})
        )
        respx_mock.get("https://bsky.social/xrpc/app.bsky.notification.listNotifications").mock(
            return_value=httpx.Response(200, json={"notifications": [
                {"reason": "mention", "indexedAt": RECENT,
                 "author": {"handle": "friend.bsky.social"},
                 "record": {"text": "nice post"},
                 "uri": "at://did:plc:x/app.bsky.feed.post/abc"},
            ], "cursor": None})
        )
        result = collect_mentions(
            domains=["example.com"], since=SINCE,
            bluesky_handle="alice.bsky.social", bluesky_app_password="pass",
        )
        assert "bluesky" in result["sources"]
        assert result["sources"]["bluesky"][0]["from"] == "friend.bsky.social"

    def test_bluesky_non_mention_notifications_excluded(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        respx_mock.post("https://bsky.social/xrpc/com.atproto.server.createSession").mock(
            return_value=httpx.Response(200, json={"accessJwt": "jwt123"})
        )
        respx_mock.get("https://bsky.social/xrpc/app.bsky.notification.listNotifications").mock(
            return_value=httpx.Response(200, json={"notifications": [
                {"reason": "like", "indexedAt": RECENT, "author": {"handle": "liker.bsky.social"},
                 "record": {"text": ""}, "uri": "at://x"},
                {"reason": "follow", "indexedAt": RECENT, "author": {"handle": "follower.bsky.social"},
                 "record": {"text": ""}, "uri": "at://y"},
            ], "cursor": None})
        )
        result = collect_mentions(
            domains=["example.com"], since=SINCE,
            bluesky_handle="alice.bsky.social", bluesky_app_password="pass",
        )
        assert result["sources"]["bluesky"] == []

    def test_no_gsc_credentials_skips_gsc(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        result = collect_mentions(domains=["example.com"], since=SINCE, gsc_credentials_file="")
        assert "google_search_console" not in result["sources"]

    def test_gsc_domain_property_success(self, tmp_path, respx_mock):
        creds_file = tmp_path / "creds.json"
        creds_file.write_text("{}")
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        mock_service = MagicMock()
        mock_service.searchanalytics().query().execute.return_value = {
            "rows": [{"keys": ["engineering mgmt", "https://example.com/p"],
                      "clicks": 5, "impressions": 100, "ctr": 0.05, "position": 8.0}]
        }
        with patch("google.oauth2.service_account.Credentials") as mock_creds, \
             patch("googleapiclient.discovery.build", return_value=mock_service):
            mock_creds.from_service_account_file.return_value = MagicMock()
            result = collect_mentions(
                domains=["example.com"], since=SINCE,
                gsc_credentials_file=str(creds_file),
            )
        assert "google_search_console" in result["sources"]
        assert result["sources"]["google_search_console"][0]["query"] == "engineering mgmt"

    def test_gsc_all_properties_fail_warns_no_crash(self, tmp_path, respx_mock, caplog):
        creds_file = tmp_path / "creds.json"
        creds_file.write_text("{}")
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        mock_service = MagicMock()
        mock_service.searchanalytics().query().execute.side_effect = Exception("403 Forbidden")
        import logging
        with patch("google.oauth2.service_account.Credentials") as mock_creds, \
             patch("googleapiclient.discovery.build", return_value=mock_service), \
             caplog.at_level(logging.WARNING, logger="collectors.mentions"):
            mock_creds.from_service_account_file.return_value = MagicMock()
            result = collect_mentions(
                domains=["example.com"], since=SINCE,
                gsc_credentials_file=str(creds_file),
            )
        assert result is not None
        assert result["sources"]["google_search_console"] == []
        assert any("no accessible property" in r.message for r in caplog.records)

    def test_gsc_queries_all_domains(self, tmp_path, respx_mock):
        creds_file = tmp_path / "creds.json"
        creds_file.write_text("{}")
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            return_value=httpx.Response(200, json={"hits": []})
        )
        queried_sites: list[str] = []

        def fake_query(siteUrl, body):
            queried_sites.append(siteUrl)
            m = MagicMock()
            m.execute.return_value = {"rows": []}
            return m

        mock_service = MagicMock()
        mock_service.searchanalytics().query.side_effect = fake_query

        domains = ["example.com", "example.org", "example.net"]
        with patch("google.oauth2.service_account.Credentials") as mock_creds, \
             patch("googleapiclient.discovery.build", return_value=mock_service):
            mock_creds.from_service_account_file.return_value = MagicMock()
            collect_mentions(domains=domains, since=SINCE, gsc_credentials_file=str(creds_file))

        # sc-domain:<domain> is tried first for each domain
        queried_domain_names = {s.replace("sc-domain:", "").replace("https://", "").replace("http://", "").rstrip("/")
                                 for s in queried_sites}
        for d in domains:
            assert d in queried_domain_names

    def test_all_sources_fail_returns_none(self, respx_mock):
        respx_mock.get("https://hn.algolia.com/api/v1/search_by_date").mock(
            side_effect=httpx.ConnectError("connection failed")
        )
        result = collect_mentions(domains=["example.com"], since=SINCE)
        assert result is None


# ---------------------------------------------------------------------------
# LinkedIn API collector
# ---------------------------------------------------------------------------

_LI_BASE = "https://api.linkedin.com"


def _li_post_element(
    urn: str = "urn:li:share:1",
    text: str = "Hello LinkedIn",
    created_ms: int = 1_775_000_000_000,  # ~2026-03-29 (after SINCE=2026-02-20)
    permalink: str | None = None,
) -> dict:
    return {
        "urn": urn,
        "snapshotData": {
            "urn": urn,
            "commentary": text,
            "created": {"time": created_ms},
            "permalink": permalink or f"https://www.linkedin.com/posts/{urn.split(':')[-1]}",
        },
    }


def _li_analytics_element(metric_type: str, value: int) -> dict:
    return {"type": metric_type, "value": value}


class TestCollectLinkedinApi:
    def test_no_token_returns_none(self):
        result = collect_linkedin_api("")
        assert result is None

    def test_happy_path_returns_data(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": [_li_post_element()]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberCreatorPostAnalytics").mock(
            return_value=httpx.Response(200, json={"elements": [
                _li_analytics_element("IMPRESSION", 500),
                _li_analytics_element("REACTION", 10),
                _li_analytics_element("COMMENT", 3),
                _li_analytics_element("RESHARE", 2),
                _li_analytics_element("LINK_CLICK", 20),
                _li_analytics_element("MEMBERS_REACHED", 400),
            ]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result is not None
        assert result["platform"] == "linkedin"
        assert result["source"] == "api"
        assert len(result["posts"]) == 1
        post = result["posts"][0]
        assert post["text"] == "Hello LinkedIn"
        assert post["impressions"] == 500
        assert post["reactions"] == 10
        assert post["comments"] == 3
        assert post["shares"] == 2
        assert post["clicks"] == 20
        assert post["members_reached"] == 400

    def test_summary_totals_computed(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": [_li_post_element()]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberCreatorPostAnalytics").mock(
            return_value=httpx.Response(200, json={"elements": [
                _li_analytics_element("IMPRESSION", 300),
                _li_analytics_element("REACTION", 5),
            ]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result["summary"]["total_impressions"] == 300
        assert result["summary"]["total_reactions"] == 5
        assert result["summary"]["post_count"] == 1

    def test_posts_before_since_excluded(self, respx_mock):
        # created_ms for 2024-01-01 — well before SINCE (2026-02-20)
        old_ms = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": [
                _li_post_element(urn="urn:li:share:1", created_ms=int(datetime(2026, 3, 1, tzinfo=timezone.utc).timestamp() * 1000)),
                _li_post_element(urn="urn:li:share:2", created_ms=old_ms),
            ]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberCreatorPostAnalytics").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert len(result["posts"]) == 1
        assert result["posts"][0]["urn"] == "urn:li:share:1"

    def test_pagination_followed(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            side_effect=[
                httpx.Response(200, json={"elements": [_li_post_element("urn:li:share:1")] * 50}),
                httpx.Response(200, json={"elements": [_li_post_element("urn:li:share:2")]}),
                httpx.Response(200, json={"elements": []}),
            ]
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberCreatorPostAnalytics").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert len(result["posts"]) == 51  # 50 + 1 from second page

    def test_401_returns_none(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(401, json={"message": "Unauthorized"})
        )
        result = collect_linkedin_api("bad_token", since=SINCE)
        assert result is None

    def test_403_returns_none(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(403, json={"message": "Forbidden"})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result is None

    def test_network_error_returns_none(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            side_effect=httpx.ConnectError("connection failed")
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result is None

    def test_analytics_failure_for_one_post_still_returns_post(self, respx_mock, monkeypatch):
        """If per-post analytics fail after all retries, post included with zero metrics."""
        monkeypatch.setattr("collectors.linkedin_api.time.sleep", lambda s: None)
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": [_li_post_element()]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberCreatorPostAnalytics").mock(
            return_value=httpx.Response(429, json={"message": "Rate limit exceeded"})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result is not None
        assert len(result["posts"]) == 1
        assert result["posts"][0]["impressions"] == 0

    def test_analytics_429_retried_and_succeeds(self, respx_mock, monkeypatch):
        """429 on first analytics attempt is retried; metrics populated on second attempt."""
        sleep_calls: list[float] = []
        monkeypatch.setattr("collectors.linkedin_api.time.sleep", lambda s: sleep_calls.append(s))
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": [_li_post_element()]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberCreatorPostAnalytics").mock(
            side_effect=[
                httpx.Response(429, json={"message": "Rate limit"}),
                httpx.Response(200, json={"elements": [_li_analytics_element("IMPRESSION", 100)]}),
            ]
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result["posts"][0]["impressions"] == 100
        assert len(sleep_calls) == 1

    def test_analytics_retry_after_header_respected(self, respx_mock, monkeypatch):
        """Retry-After header value is used as the sleep delay."""
        sleep_calls: list[float] = []
        monkeypatch.setattr("collectors.linkedin_api.time.sleep", lambda s: sleep_calls.append(s))
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": [_li_post_element()]})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberCreatorPostAnalytics").mock(
            side_effect=[
                httpx.Response(429, headers={"Retry-After": "5"}, json={}),
                httpx.Response(200, json={"elements": []}),
            ]
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        collect_linkedin_api("tok", since=SINCE)
        assert sleep_calls == [5.0]

    def test_changelogs_included_in_result(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": [
                {"type": "SHARE_CREATE", "timestamp": 1_740_000_000_000},
            ]})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result is not None
        assert len(result["changelogs"]) == 1

    def test_changelogs_failure_does_not_crash(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            side_effect=httpx.ConnectError("failed")
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result is not None
        assert result["changelogs"] == []

    def test_empty_posts_returns_valid_result(self, respx_mock):
        respx_mock.get(f"{_LI_BASE}/rest/memberSnapshotData").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        respx_mock.get(f"{_LI_BASE}/rest/memberChangeLogs").mock(
            return_value=httpx.Response(200, json={"elements": []})
        )
        result = collect_linkedin_api("tok", since=SINCE)
        assert result is not None
        assert result["posts"] == []
        assert result["summary"]["post_count"] == 0


# ---------------------------------------------------------------------------
# collect_all
# ---------------------------------------------------------------------------

class TestCollectAll:
    def test_missing_mastodon_instance_skips(self):
        result = collect_all({"mastodon_handle": "cate"}, platform="mastodon", since=SINCE)
        assert "mastodon" not in result

    def test_missing_bluesky_handle_skips(self):
        result = collect_all({}, platform="bluesky", since=SINCE)
        assert "bluesky" not in result

    def test_missing_buttondown_key_skips(self):
        result = collect_all({}, platform="buttondown", since=SINCE)
        assert "buttondown" not in result

    def test_missing_jetpack_token_skips(self):
        result = collect_all({"jetpack_site": "example.com"}, platform="jetpack", since=SINCE)
        assert "jetpack" not in result

    def test_missing_amazon_asins_skips(self):
        result = collect_all({}, platform="amazon", since=SINCE)
        assert "amazon" not in result

    def test_missing_posthog_key_skips(self):
        result = collect_all({"posthog_project_id": "42"}, platform="posthog", since=SINCE)
        assert "posthog" not in result

    def test_missing_monitored_domains_skips_mentions(self):
        result = collect_all({}, platform="mentions", since=SINCE)
        assert "mentions" not in result

    def test_missing_goatcounter_site_skips(self):
        result = collect_all({"goatcounter_token": "tok"}, platform="goatcounter", since=SINCE)
        assert "goatcounter" not in result

    def test_missing_goatcounter_token_skips(self):
        result = collect_all({"goatcounter_site": "mysite"}, platform="goatcounter", since=SINCE)
        assert "goatcounter" not in result

    def test_missing_calendly_token_skips(self):
        result = collect_all({}, platform="calendly", since=SINCE)
        assert "calendly" not in result

    def test_collector_returning_none_absent_from_results(self, monkeypatch):
        monkeypatch.setattr("collectors._dispatch.collect_mastodon", lambda *a, **kw: None)
        config = {"mastodon_instance": "hachyderm.io", "mastodon_handle": "cate"}
        result = collect_all(config, platform="mastodon", since=SINCE)
        assert "mastodon" not in result

    def test_platform_filter_runs_only_one_collector(self, monkeypatch):
        called = []
        monkeypatch.setattr("collectors._dispatch.collect_mastodon", lambda *a, **kw: called.append("mastodon") or {})
        monkeypatch.setattr("collectors._dispatch.collect_bluesky", lambda *a, **kw: called.append("bluesky") or {})
        config = {
            "mastodon_instance": "hachyderm.io", "mastodon_handle": "cate",
            "bluesky_handle": "x.bsky.social",
        }
        collect_all(config, platform="mastodon", since=SINCE)
        assert called == ["mastodon"]

    def test_linkedin_api_used_when_token_configured(self, monkeypatch):
        """When linkedin_access_token is set, collect_linkedin_api is called instead of collect_linkedin."""
        api_called = []
        file_called = []
        monkeypatch.setattr(
            "collectors._dispatch.collect_linkedin_api",
            lambda tok, **kw: api_called.append(tok) or {"platform": "linkedin", "posts": []},
        )
        monkeypatch.setattr(
            "collectors._dispatch.collect_linkedin",
            lambda **kw: file_called.append(True) or {"platform": "linkedin", "posts": []},
        )
        config = {"linkedin_access_token": "my_token"}
        result = collect_all(config, platform="linkedin", since=SINCE)
        assert api_called == ["my_token"]
        assert file_called == []
        assert "linkedin" in result

    def test_linkedin_file_drop_used_when_no_token(self, monkeypatch):
        """When linkedin_access_token is absent, collect_linkedin (file-drop) is called."""
        api_called = []
        file_called = []
        monkeypatch.setattr(
            "collectors._dispatch.collect_linkedin_api",
            lambda tok, **kw: api_called.append(tok) or {"platform": "linkedin", "posts": []},
        )
        monkeypatch.setattr(
            "collectors._dispatch.collect_linkedin",
            lambda **kw: file_called.append(True) or {"platform": "linkedin", "posts": []},
        )
        config = {}
        collect_all(config, platform="linkedin", since=SINCE)
        assert api_called == []
        assert file_called == [True]

    def test_linkedin_api_none_result_absent_from_results(self, monkeypatch):
        """If collect_linkedin_api returns None, linkedin is absent from results."""
        monkeypatch.setattr(
            "collectors._dispatch.collect_linkedin_api",
            lambda tok, **kw: None,
        )
        config = {"linkedin_access_token": "tok"}
        result = collect_all(config, platform="linkedin", since=SINCE)
        assert "linkedin" not in result


# ---------------------------------------------------------------------------
# collect_calendly
# ---------------------------------------------------------------------------

USER_URI = "https://api.calendly.com/users/abc123"
ET_URI_INTRO = "https://api.calendly.com/event_types/intro"
ET_URI_CONSULT = "https://api.calendly.com/event_types/consult"


def _calendly_mock(respx_mock):
    """Wire up standard Calendly API mock responses."""
    respx_mock.get("https://api.calendly.com/users/me").mock(
        return_value=httpx.Response(200, json={"resource": {"uri": USER_URI}})
    )
    respx_mock.get("https://api.calendly.com/event_types").mock(
        return_value=httpx.Response(200, json={
            "collection": [
                {"uri": ET_URI_INTRO, "name": "Intro call"},
                {"uri": ET_URI_CONSULT, "name": "Consultation"},
            ]
        })
    )


@pytest.mark.respx(base_url="https://api.calendly.com")
class TestCollectCalendly:
    def test_returns_expected_keys(self, respx_mock):
        _calendly_mock(respx_mock)
        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            return_value=httpx.Response(200, json={"collection": []})
        )
        result = collect_calendly("tok", since=SINCE)
        assert result is not None
        assert result["platform"] == "calendly"
        assert "total_bookings" in result
        assert "total_canceled" in result
        assert "bookings_by_type" in result

    def test_aggregates_active_bookings_by_type(self, respx_mock):
        _calendly_mock(respx_mock)
        active = [
            {"event_type": ET_URI_INTRO},
            {"event_type": ET_URI_INTRO},
            {"event_type": ET_URI_CONSULT},
        ]

        def side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        result = collect_calendly("tok", since=SINCE)
        assert result["total_bookings"] == 3
        by_name = {e["event_type"]: e for e in result["bookings_by_type"]}
        assert by_name["Intro call"]["active"] == 2
        assert by_name["Consultation"]["active"] == 1

    def test_aggregates_canceled_bookings(self, respx_mock):
        _calendly_mock(respx_mock)
        canceled = [{"event_type": ET_URI_INTRO}]

        def side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "canceled":
                return httpx.Response(200, json={"collection": canceled})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        result = collect_calendly("tok", since=SINCE)
        assert result["total_canceled"] == 1
        by_name = {e["event_type"]: e for e in result["bookings_by_type"]}
        assert by_name["Intro call"]["canceled"] == 1

    def test_unknown_event_type_uri_uses_id_fragment(self, respx_mock):
        respx_mock.get("https://api.calendly.com/users/me").mock(
            return_value=httpx.Response(200, json={"resource": {"uri": USER_URI}})
        )
        respx_mock.get("https://api.calendly.com/event_types").mock(
            return_value=httpx.Response(200, json={"collection": []})
        )
        unknown_uri = "https://api.calendly.com/event_types/mystery-type"

        def side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "active":
                return httpx.Response(200, json={"collection": [{"event_type": unknown_uri}]})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        result = collect_calendly("tok", since=SINCE)
        assert result["total_bookings"] == 1
        assert result["bookings_by_type"][0]["event_type"] == "mystery-type"

    def test_empty_calendar_returns_zeros(self, respx_mock):
        _calendly_mock(respx_mock)
        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            return_value=httpx.Response(200, json={"collection": []})
        )
        result = collect_calendly("tok", since=SINCE)
        assert result["total_bookings"] == 0
        assert result["total_canceled"] == 0
        assert result["bookings_by_type"] == []

    def test_network_error_returns_none(self, respx_mock):
        respx_mock.get("https://api.calendly.com/users/me").mock(
            side_effect=httpx.ConnectError("connection failed")
        )
        result = collect_calendly("tok", since=SINCE)
        assert result is None

    def test_auth_error_returns_none(self, respx_mock):
        respx_mock.get("https://api.calendly.com/users/me").mock(
            return_value=httpx.Response(401, json={"message": "Unauthorized"})
        )
        result = collect_calendly("tok", since=SINCE)
        assert result is None

    def test_lead_gen_event_surfaced_separately(self, respx_mock):
        _calendly_mock(respx_mock)
        active = [
            {"event_type": ET_URI_INTRO},
            {"event_type": ET_URI_INTRO},
            {"event_type": ET_URI_CONSULT},
        ]

        def side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        result = collect_calendly("tok", since=SINCE, lead_gen_event="Intro call")
        assert result["lead_gen_event"] == "Intro call"
        assert result["lead_gen_bookings"] == 2

    def test_lead_gen_event_missing_returns_zero(self, respx_mock):
        _calendly_mock(respx_mock)
        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            return_value=httpx.Response(200, json={"collection": []})
        )
        result = collect_calendly("tok", since=SINCE, lead_gen_event="Nonexistent Event")
        assert result["lead_gen_bookings"] == 0

    def test_active_events_fetched_without_max_start_time(self, respx_mock):
        """Active events have no max_start_time so future-scheduled bookings are counted."""
        _calendly_mock(respx_mock)
        active_request = None

        def side_effect(request):
            nonlocal active_request
            params = dict(request.url.params)
            if params.get("status") == "active":
                active_request = request
                return httpx.Response(200, json={"collection": []})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        collect_calendly("tok", since=SINCE)
        assert active_request is not None
        assert "max_start_time" not in dict(active_request.url.params)

    def test_upcoming_booking_counted(self, respx_mock):
        """A booking whose session start is in the future is still counted as active."""
        _calendly_mock(respx_mock)
        future_event = [{"event_type": ET_URI_INTRO}]

        def side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "active":
                return httpx.Response(200, json={"collection": future_event})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        result = collect_calendly("tok", since=SINCE)
        assert result["total_bookings"] == 1

    def test_no_lead_gen_event_omits_field(self, respx_mock):
        _calendly_mock(respx_mock)
        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            return_value=httpx.Response(200, json={"collection": []})
        )
        result = collect_calendly("tok", since=SINCE)
        assert "lead_gen_bookings" not in result
        assert "lead_gen_event" not in result

    def test_lead_gen_event_filters_total_bookings(self, respx_mock):
        """When lead_gen_event is set, total_bookings counts only that event type."""
        _calendly_mock(respx_mock)
        active = [
            {"event_type": ET_URI_INTRO},
            {"event_type": ET_URI_INTRO},
            {"event_type": ET_URI_CONSULT},  # different event — should be excluded
        ]

        def side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        result = collect_calendly("tok", since=SINCE, lead_gen_event="Intro call")
        # total_bookings should only count the Intro call events, not the Consult
        assert result["total_bookings"] == 2
        assert result["lead_gen_bookings"] == 2
        assert len(result["bookings_by_type"]) == 1
        assert result["bookings_by_type"][0]["event_type"] == "Intro call"

    def test_lead_gen_event_no_filter_without_setting(self, respx_mock):
        """Without lead_gen_event, total_bookings counts all event types."""
        _calendly_mock(respx_mock)
        active = [
            {"event_type": ET_URI_INTRO},
            {"event_type": ET_URI_CONSULT},
        ]

        def side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(side_effect=side_effect)
        result = collect_calendly("tok", since=SINCE)
        assert result["total_bookings"] == 2  # both event types counted


class TestCalendlyAttributionClassifier:
    """`_classify_attribution` buckets free-text 'How did you hear about me?'
    answers (#57). No PII leaves the classifier — only the channel label."""

    def test_linkedin_wins_over_named_person(self):
        """'Cate's LinkedIn' is LinkedIn (the channel), not Cate (the person)
        — the issue's explicit grouping rule."""
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("Cate's LinkedIn") == "LinkedIn"
        assert _classify_attribution("From Jean's LinkedIn repost") == "LinkedIn"

    def test_oreilly_wins_over_newsletter(self):
        """'O'Reilly newsletter' bu is a course-side origin — O'Reilly, not
        generic Newsletter — the issue's channel-first grouping."""
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("O'Reilly newsletter") == "O'Reilly"
        # Curly apostrophe (U+2019) from copy-paste must also match.
        assert _classify_attribution("O’Reilly course") == "O'Reilly"

    def test_direct_platform_matches(self):
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("LinkedIn") == "LinkedIn"
        assert _classify_attribution("The newsletter") == "Newsletter"
        assert _classify_attribution("Buttondown subscriber") == "Newsletter"
        assert _classify_attribution("Substack post") == "Newsletter"
        assert _classify_attribution("O'Reilly course") == "O'Reilly"
        assert _classify_attribution("oreilly") == "O'Reilly"

    def test_named_people_without_channel(self):
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("From Cate directly") == "Cate"
        assert _classify_attribution("Jean recommended") == "Jean"

    def test_named_people_do_not_false_match_substrings(self):
        """A bare `in` check mis-bucketed 'educator', 'advocate', 'communicate',
        'dedicate' and 'jeans' to Cate/Jean. Word-boundary matching pins it."""
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("An educator recommended you") == "Word of mouth"
        assert _classify_attribution("A dedicated friend of mine") == "Word of mouth"
        assert _classify_attribution("I bought jeans") == "Other"
        assert _classify_attribution("Vacate your assumptions") == "Other"

    def test_word_of_mouth_catch_all(self):
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("A friend recommended you") == "Word of mouth"
        assert _classify_attribution("my colleague") == "Word of mouth"
        assert _classify_attribution("word of mouth") == "Word of mouth"
        assert _classify_attribution("referral from someone") == "Word of mouth"

    def test_unmatched_is_other(self):
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("Google search") == "Other"
        assert _classify_attribution("Saw a talk") == "Other"

    def test_empty_or_whitespace_or_none_is_unknown(self):
        """Whitespace-only answers are the same shape as empty — a user hit
        submit without typing. Must not fall through to 'Other'."""
        from collectors.calendly import _classify_attribution
        assert _classify_attribution(None) == "Unknown"
        assert _classify_attribution("") == "Unknown"
        assert _classify_attribution("   ") == "Unknown"
        assert _classify_attribution("\t\n") == "Unknown"

    def test_linkedin_learning_buckets_as_oreilly_not_linkedin(self):
        """LinkedIn Learning is a course-adjacent LMS, not the social network.
        A 'linkedin' substring match would over-count LinkedIn attribution
        and under-count the course-side origin."""
        from collectors.calendly import _classify_attribution
        assert _classify_attribution("Found you through LinkedIn Learning") == "O'Reilly"
        assert _classify_attribution("linkedin learning course") == "O'Reilly"
        # The plain social-network reference still goes to LinkedIn.
        assert _classify_attribution("Saw your LinkedIn post") == "LinkedIn"

    def test_word_of_mouth_terms_do_not_false_match_substrings(self):
        """Same bug class as the Cate/Jean word-boundary fix: `"friend" in s`
        matched 'boyfriend' / 'girlfriend', `"recommend" in s` matched
        'unrecommended'."""
        from collectors.calendly import _classify_attribution
        # "boyfriend" and "girlfriend" do not count as a word-of-mouth referral.
        assert _classify_attribution("My boyfriend works at your company") == "Other"
        assert _classify_attribution("Through my girlfriend's network") == "Other"
        # Negative/compound recommend forms don't count either.
        assert _classify_attribution("I would not recommend you") == "Word of mouth"  # 'recommend' still matches here — the sentiment is a separate concern
        assert _classify_attribution("Unrecommended on Reddit") == "Other"
        # The genuine terms still match.
        assert _classify_attribution("A friend told me") == "Word of mouth"
        assert _classify_attribution("Friends recommended you") == "Word of mouth"
        assert _classify_attribution("my colleague") == "Word of mouth"
        assert _classify_attribution("colleagues") == "Word of mouth"


class TestCalendlyAttributionQuestionMatching:
    """`_is_attribution_question` pins the start of the question text so a
    general-info prompt like 'Any questions you want me to hear about before
    the call?' is NOT treated as an attribution question (round-two review
    on PR #61)."""

    def test_canonical_hear_about_question_matches(self):
        from collectors.calendly import _is_attribution_question
        assert _is_attribution_question("How did you hear about me?")
        assert _is_attribution_question("Where did you hear about this?")
        # Leading whitespace tolerated.
        assert _is_attribution_question("  How did you hear about us?")

    def test_canonical_find_me_question_matches(self):
        from collectors.calendly import _is_attribution_question
        assert _is_attribution_question("How did you find me?")
        assert _is_attribution_question("Where did you find us?")

    def test_canonical_brought_you_question_matches(self):
        from collectors.calendly import _is_attribution_question
        assert _is_attribution_question("What brought you here?")

    def test_canonical_referred_questions_match(self):
        from collectors.calendly import _is_attribution_question
        assert _is_attribution_question("Who referred you?")
        assert _is_attribution_question("Referred by:")

    def test_hear_about_embedded_in_general_question_does_not_match(self):
        """Pre-fix regex matched this and would run the answer through the
        classifier, polluting the rollup."""
        from collectors.calendly import _is_attribution_question
        assert not _is_attribution_question("Any questions you want me to hear about before the call?")
        assert not _is_attribution_question("What topics would you like me to hear about?")

    def test_feedback_find_question_does_not_match(self):
        """'Did you find me helpful?' is a feedback prompt, not attribution.
        Pre-fix `\\bfind\\b.{0,20}\\b(me|us|you)\\b` matched it."""
        from collectors.calendly import _is_attribution_question
        assert not _is_attribution_question("Did you find me helpful?")
        assert not _is_attribution_question("Can we help you find us before the call?")

    def test_empty_or_none_does_not_match(self):
        from collectors.calendly import _is_attribution_question
        assert not _is_attribution_question(None)
        assert not _is_attribution_question("")


@pytest.mark.respx(base_url="https://api.calendly.com")
class TestCalendlyAttributionEndToEnd:
    """`collect_calendly` fetches invitees per active event and surfaces
    the attribution channel + a rollup. Canceled events are counted but
    not attributed (#57)."""

    EVENT_URI_1 = "https://api.calendly.com/scheduled_events/evt1"
    EVENT_URI_2 = "https://api.calendly.com/scheduled_events/evt2"

    def test_attribution_channel_surfaced_per_booking(self, respx_mock):
        _calendly_mock(respx_mock)
        active = [
            {"event_type": ET_URI_INTRO, "uri": self.EVENT_URI_1,
             "start_time": "2026-09-14T10:00:00.000000Z"},
            {"event_type": ET_URI_INTRO, "uri": self.EVENT_URI_2,
             "start_time": "2026-09-15T11:00:00.000000Z"},
        ]

        def events_side_effect(request):
            params = dict(request.url.params)
            if params.get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            side_effect=events_side_effect
        )
        # Event 1: a LinkedIn referral. Event 2: a word-of-mouth one.
        respx_mock.get(f"{self.EVENT_URI_1}/invitees").mock(
            return_value=httpx.Response(200, json={"collection": [{
                "questions_and_answers": [
                    {"question": "How did you hear about me?",
                     "answer": "From Cate's LinkedIn"},
                ],
            }]})
        )
        respx_mock.get(f"{self.EVENT_URI_2}/invitees").mock(
            return_value=httpx.Response(200, json={"collection": [{
                "questions_and_answers": [
                    {"question": "How did you hear about me?",
                     "answer": "A friend recommended you"},
                ],
            }]})
        )

        result = collect_calendly("tok", since=SINCE)
        assert result["attribution_by_channel"] == {"LinkedIn": 1, "Word of mouth": 1}
        # The output stays rollup-only — no per-booking list, no PII fields,
        # no uncapped list for `_trim_data` to worry about.
        assert "bookings" not in result

    def test_booking_with_null_questions_and_answers_is_unknown(self, respx_mock):
        """Calendly returns `questions_and_answers: null` when there are no
        questions. `.get(key, [])` would return None (default only fires on
        missing keys, not null values), and `for qa in None:` would raise
        TypeError and drop the whole event's attribution."""
        _calendly_mock(respx_mock)
        active = [{"event_type": ET_URI_INTRO, "uri": self.EVENT_URI_1,
                   "start_time": "2026-09-14T10:00:00Z"}]

        def events_side_effect(request):
            if dict(request.url.params).get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            side_effect=events_side_effect
        )
        respx_mock.get(f"{self.EVENT_URI_1}/invitees").mock(
            return_value=httpx.Response(200, json={"collection": [
                {"questions_and_answers": None},
            ]})
        )
        result = collect_calendly("tok", since=SINCE)
        assert result["attribution_by_channel"] == {"Unknown": 1}

    def test_booking_with_no_matching_question_is_unknown(self, respx_mock):
        """An invitee with q&a but no 'hear about me' question → Unknown.
        No PII leaks even though the raw q&a exists in the payload."""
        _calendly_mock(respx_mock)
        active = [{"event_type": ET_URI_INTRO, "uri": self.EVENT_URI_1,
                   "start_time": "2026-09-14T10:00:00Z"}]

        def events_side_effect(request):
            if dict(request.url.params).get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            side_effect=events_side_effect
        )
        respx_mock.get(f"{self.EVENT_URI_1}/invitees").mock(
            return_value=httpx.Response(200, json={"collection": [{
                "questions_and_answers": [
                    {"question": "Any dietary requirements?", "answer": "None"},
                ],
            }]})
        )
        result = collect_calendly("tok", since=SINCE)
        assert result["attribution_by_channel"] == {"Unknown": 1}
        # The raw q&a stays out of the result — no PII flows past the collector.
        import json
        assert "dietary" not in json.dumps(result).lower()

    def test_invitees_fetch_failure_degrades_gracefully(self, respx_mock):
        """A failing invitees call for one event drops that one booking's
        attribution to Unknown (via None), not the whole collector."""
        _calendly_mock(respx_mock)
        active = [{"event_type": ET_URI_INTRO, "uri": self.EVENT_URI_1,
                   "start_time": "2026-09-14T10:00:00Z"}]

        def events_side_effect(request):
            if dict(request.url.params).get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            side_effect=events_side_effect
        )
        respx_mock.get(f"{self.EVENT_URI_1}/invitees").mock(
            return_value=httpx.Response(500, json={"message": "server error"})
        )
        result = collect_calendly("tok", since=SINCE)
        # Booking still counted; attribution bucketed as Unknown so the rollup
        # continues to sum to total_bookings.
        assert result["total_bookings"] == 1
        assert result["attribution_by_channel"] == {"Unknown": 1}
        assert sum(result["attribution_by_channel"].values()) == result["total_bookings"]

    def test_event_without_uri_does_not_fire_bogus_request(self, respx_mock, caplog):
        """Active events whose payload lacks `uri` must short-circuit — a
        bare `client.get('/invitees')` would spam logs with 'failed for ' on
        every CI run."""
        import logging
        _calendly_mock(respx_mock)
        active = [{"event_type": ET_URI_INTRO}]  # no uri

        def events_side_effect(request):
            if dict(request.url.params).get("status") == "active":
                return httpx.Response(200, json={"collection": active})
            return httpx.Response(200, json={"collection": []})

        respx_mock.get("https://api.calendly.com/scheduled_events").mock(
            side_effect=events_side_effect
        )
        with caplog.at_level(logging.WARNING, logger="collectors.calendly"):
            result = collect_calendly("tok", since=SINCE)
        assert result["attribution_by_channel"] == {"Unknown": 1}
        # No "invitees fetch failed for " noise.
        assert not any(
            "invitees fetch failed" in r.message for r in caplog.records
        )


# ---------------------------------------------------------------------------
# Upcoming
# ---------------------------------------------------------------------------

def _buttondown_newsletters_mock(respx_mock, newsletters):
    respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
        return_value=httpx.Response(200, json={"results": newsletters})
    )


def _buttondown_scheduled_mock(respx_mock, emails, api_key=None):
    """Mock scheduled emails endpoint. If api_key given, match on Authorization header."""
    def handler(request):
        if api_key and request.headers.get("authorization") != f"Token {api_key}":
            return httpx.Response(401)
        return httpx.Response(200, json={"results": emails})
    respx_mock.get("https://api.buttondown.email/v1/emails").mock(side_effect=handler)


class TestCollectUpcoming:
    def _newsletter(self, name="My Newsletter", api_key="nl-key-1"):
        return {"id": "nl-1", "name": name, "api_key": api_key}

    def _scheduled_email(self, subject="Upcoming Issue", date="2026-03-15T10:00:00Z"):
        return {"subject": subject, "publish_date": date, "body": "<p>Hello</p>"}

    def test_returns_none_when_no_sources_configured(self, respx_mock):
        result = collect_upcoming()
        assert result is None

    def test_collects_scheduled_emails_from_all_newsletters(self, respx_mock):
        newsletters = [
            {"id": "nl-1", "name": "Newsletter A", "api_key": "key-a"},
            {"id": "nl-2", "name": "Newsletter B", "api_key": "key-b"},
        ]
        _buttondown_newsletters_mock(respx_mock, newsletters)

        def scheduled_handler(request):
            auth = request.headers.get("authorization", "")
            if auth == "Token key-a":
                return httpx.Response(200, json={"results": [self._scheduled_email("Issue A")]})
            elif auth == "Token key-b":
                return httpx.Response(200, json={"results": [self._scheduled_email("Issue B")]})
            return httpx.Response(401)

        respx_mock.get("https://api.buttondown.email/v1/emails").mock(side_effect=scheduled_handler)

        result = collect_upcoming(buttondown_api_key="master-key")
        assert result is not None
        emails = result["sources"]["buttondown"]
        assert len(emails) == 2
        subjects = {e["subject"] for e in emails}
        assert subjects == {"Issue A", "Issue B"}

    def test_includes_newsletter_name_in_each_email(self, respx_mock):
        _buttondown_newsletters_mock(respx_mock, [self._newsletter("Example Newsletter", "dri-key")])
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [self._scheduled_email()]})
        )
        result = collect_upcoming(buttondown_api_key="master-key")
        email = result["sources"]["buttondown"][0]
        assert email["newsletter"] == "Example Newsletter"

    def test_strips_html_from_content(self, respx_mock):
        _buttondown_newsletters_mock(respx_mock, [self._newsletter()])
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": [self._scheduled_email()]})
        )
        result = collect_upcoming(buttondown_api_key="master-key")
        email = result["sources"]["buttondown"][0]
        assert "<p>" not in email["content"]
        assert "Hello" in email["content"]

    def test_no_scheduled_emails_returns_empty_list(self, respx_mock):
        _buttondown_newsletters_mock(respx_mock, [self._newsletter()])
        respx_mock.get("https://api.buttondown.email/v1/emails").mock(
            return_value=httpx.Response(200, json={"results": []})
        )
        result = collect_upcoming(buttondown_api_key="master-key")
        assert result["sources"]["buttondown"] == []

    def test_no_newsletters_returns_empty_list(self, respx_mock):
        _buttondown_newsletters_mock(respx_mock, [])
        result = collect_upcoming(buttondown_api_key="master-key")
        assert result["sources"]["buttondown"] == []

    def test_one_newsletter_failure_doesnt_stop_others(self, respx_mock):
        newsletters = [
            {"id": "nl-1", "name": "Good Newsletter", "api_key": "good-key"},
            {"id": "nl-2", "name": "Bad Newsletter", "api_key": "bad-key"},
        ]
        _buttondown_newsletters_mock(respx_mock, newsletters)

        def handler(request):
            auth = request.headers.get("authorization", "")
            if auth == "Token good-key":
                return httpx.Response(200, json={"results": [self._scheduled_email("Good Issue")]})
            return httpx.Response(500)

        respx_mock.get("https://api.buttondown.email/v1/emails").mock(side_effect=handler)

        result = collect_upcoming(buttondown_api_key="master-key")
        assert result is not None
        emails = result["sources"]["buttondown"]
        assert len(emails) == 1
        assert emails[0]["subject"] == "Good Issue"

    def test_newsletters_api_failure_logs_error(self, respx_mock):
        respx_mock.get("https://api.buttondown.email/v1/newsletters").mock(
            return_value=httpx.Response(401)
        )
        result = collect_upcoming(buttondown_api_key="bad-key")
        assert result is None

    def test_skips_buttondown_when_no_key(self, respx_mock):
        result = collect_upcoming(buttondown_api_key="")
        assert result is None
