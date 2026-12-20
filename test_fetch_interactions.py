import json
import os
import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import fetch_interactions as fetch


def page(ids, cursor=""):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    tweets = [{"id": i, "createdAt": now, "text": "post"} for i in ids]
    response = Mock(status=200)
    response.read.return_value = json.dumps({
        "status": "success", "data": {"tweets": tweets},
        "next_cursor": cursor, "has_next_page": bool(cursor),
    }).encode()
    return response


@patch.dict(os.environ, {"XRANK_INTERACTIONS_PROVIDER": "blipbird",
                         "BLIPBIRD_API_KEY": "test", "TWITTER_API_KEY": "old"}, clear=True)
@patch.object(fetch.http.client, "HTTPSConnection")
class InteractionTests(unittest.TestCase):
    def test_opaque_cursor_and_post_limit(self, connect):
        conn = connect.return_value
        conn.getresponse.side_effect = [page(["1"], "a+b&c="), page(["2", "3"], "next")]
        posts = fetch.get_user_tweets("desk", "42", 2, max_tweets=2)
        self.assertEqual([p["post_id"] for p in posts], ["1", "2"])
        self.assertEqual(connect.call_count, 2)
        self.assertEqual(connect.call_args.args[0], "api.blipbird.com")
        url = urlsplit(conn.request.call_args.args[1])
        self.assertEqual(parse_qs(url.query), {
            "userId": ["42"], "includeReplies": ["true"], "cursor": ["a+b&c="]})
        self.assertEqual(conn.request.call_args.kwargs["headers"]["X-API-Key"], "test")

    def test_error_and_stuck_cursor_are_not_empty_users(self, connect):
        conn = connect.return_value
        for response in (page(["2"], "x"), Mock(status=410, read=Mock(return_value=b"gone"))):
            conn.getresponse.side_effect = [page(["1"], "x"), response]
            with self.assertRaises(fetch.TimelineError):
                fetch.get_user_tweets("desk", "42", 2)

    def test_default_and_missing_credential(self, connect):
        del os.environ["BLIPBIRD_API_KEY"]
        with self.assertRaises(fetch.TimelineError):
            fetch.get_user_tweets("desk", "42", 2)
        connect.assert_not_called()
        del os.environ["XRANK_INTERACTIONS_PROVIDER"]
        connect.return_value.getresponse.return_value = page([])
        fetch.get_user_tweets("desk", "42", 2)
        self.assertEqual(connect.call_args.args[0], "api.twitterapi.io")
        self.assertEqual(connect.return_value.request.call_args.kwargs["headers"]["X-API-Key"], "old")
