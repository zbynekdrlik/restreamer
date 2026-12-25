#!/usr/bin/env python3
"""#476: give the CI endpoint its stream key from YouTube, found by the stream's title.

The test channel keeps an older stream whose key is fixed to 2160p. The box and
the E2E test use the variable one that replaced it, so a fixed key means the
wrong stream was found. The YouTube key in the GitHub secrets is the old one.
The key is never printed.

usage: e2e_youtube_key.py <stream title> <endpoint id>
env: YOUTUBE_REFRESH_TOKEN, YOUTUBE_CLIENT_ID, YOUTUBE_CLIENT_SECRET
"""

from __future__ import annotations

import json
import os
import sys
import urllib.parse
import urllib.request

TOKEN_URL = "https://oauth2.googleapis.com/token"
STREAMS_URL = "https://www.googleapis.com/youtube/v3/liveStreams"
RESTREAMER = "http://127.0.0.1:8910/api/v1"


def pick_key(items: list[dict], title: str) -> str:
    """The key of the one RTMP stream titled `title`; ValueError when it is not usable."""
    found = [s["cdn"] for s in items if s["snippet"]["title"] == title and s["cdn"]["ingestionType"] == "rtmp"]
    if len(found) != 1:
        raise ValueError(f"expected one RTMP stream titled '{title}' on the test channel, found {len(found)}")
    cdn = found[0]
    fixed = [cdn[k] for k in ("resolution", "frameRate") if cdn[k] != "variable"]
    if fixed:
        raise ValueError(f"the key of '{title}' is fixed to {' '.join(fixed)}; the E2E test uses the variable one (#476)")
    return cdn["ingestionInfo"]["streamName"]


def request(url: str, method: str = "GET", data: bytes | None = None, headers: dict | None = None) -> dict:
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else {}


def list_streams() -> list[dict]:
    form = {
        "grant_type": "refresh_token",
        "refresh_token": os.environ["YOUTUBE_REFRESH_TOKEN"],
        "client_id": os.environ["YOUTUBE_CLIENT_ID"],
        "client_secret": os.environ["YOUTUBE_CLIENT_SECRET"],
    }
    token = request(TOKEN_URL, "POST", urllib.parse.urlencode(form).encode())["access_token"]
    items: list[dict] = []
    query = {"part": "snippet,cdn", "mine": "true", "maxResults": "50"}
    while True:
        page = request(f"{STREAMS_URL}?{urllib.parse.urlencode(query)}", headers={"Authorization": f"Bearer {token}"})
        items += page.get("items", [])
        if "nextPageToken" not in page:
            return items
        query["pageToken"] = page["nextPageToken"]


def main() -> None:
    title, endpoint_id = sys.argv[1], int(sys.argv[2])
    try:
        key = pick_key(list_streams(), title)
    except ValueError as e:
        sys.exit(f"FAILED (#476): {e}")
    body = json.dumps({"stream_key": key}).encode()
    request(f"{RESTREAMER}/endpoints/{endpoint_id}", "PUT", body, {"Content-Type": "application/json"})
    print(f"Endpoint {endpoint_id} has the variable key of the YouTube stream '{title}'")


if __name__ == "__main__":
    main()
