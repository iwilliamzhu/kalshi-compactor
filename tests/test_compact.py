"""Compaction tests against an in-memory fake S3. Run: python -m pytest tests -q"""
import io
import json
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
import pytest

import compactor.compact as C
from compactor.compact import compact, game_of, history_key, manifest_key, sports_day

D, GM, TT = "2026-12-04", "KXNBAGAME-26DEC04PHIATL", "KXNBATEAMTOTAL-26DEC04PHIATL"
OTHER = "KXNBAGAME-26DEC04SASDAL"     # a different game


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        self.objects[Key] = bytes(Body)

    def upload_file(self, Filename, Bucket, Key):
        self.objects[Key] = open(Filename, "rb").read()

    def head_object(self, Bucket, Key):
        return {"ContentLength": len(self.objects[Key])}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key])}

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None, MaxKeys=None):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        return {"Contents": [{"Key": k} for k in keys[:MaxKeys]]}

    def delete_objects(self, Bucket, Delete):
        for o in Delete["Objects"]:
            self.objects.pop(o["Key"], None)


def put(s3, key, df):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    s3.objects[key] = buf.getvalue()


def hist(s3, event, channel="orderbook_delta", date=D):
    """The history file holding `event` (one file per game: all its series together)."""
    return pd.read_parquet(io.BytesIO(s3.objects[history_key(channel, "nba", date, game_of(event))]))


def delta_file(s3, n, rows):
    put(s3, f"kalshi/live/sport=nba/channel=orderbook_delta/date={D}/{1000 + n}.parquet", pd.DataFrame(rows))


def row(mkt, clock, price="0.4200", delta="-16.00", kts="2026-12-04T18:00:30.377Z"):
    return {"ts": f"2026-12-04T18:00:{clock % 60:02d}.391206+00:00", "market_ticker": mkt, "side": "yes",
            "price": price, "delta": delta, "clock": clock, "kalshi_ts": kts, "event_ticker": mkt.rsplit("-", 1)[0]}


@pytest.fixture
def s3():
    return FakeS3()


def test_splits_by_game_types_columns_and_writes_manifest(s3):
    delta_file(s3, 1, [row(f"{GM}-PHI", 1), row(f"{TT}-PHI112", 2, kts=""), row(f"{OTHER}-SAS", 4)])
    delta_file(s3, 2, [row(f"{GM}-ATL", 3, price="0.5800", delta="0.01")])
    put(s3, f"kalshi/live/sport=nba/channel=orderbook_delta/date=2026-12-05/9.parquet",   # today: untouched
        pd.DataFrame([row(f"{GM}-PHI", 9)]))
    res = compact(s3, "b", before="2026-12-05")
    assert res["rows"] == 4 and res["games"] == 2 and res["failed_groups"] == 0
    assert history_key("orderbook_delta", "nba", D, "26DEC04PHIATL") == \
        "kalshi/history/sport=nba/channel=orderbook_delta/date=2026-12-04/game=26DEC04PHIATL/part-0.parquet"
    g = hist(s3, GM)                                                          # both series of the game, one file
    assert g.market_ticker.tolist() == [f"{GM}-PHI", f"{TT}-PHI112", f"{GM}-ATL"]   # chronological source order
    assert g.event_ticker.tolist() == [GM, TT, GM]
    assert g.price.dtype == "float64" and g.delta.tolist() == [-16.0, -16.0, 0.01]
    assert g.clock.dtype == "int64" and str(g.ts.dtype).startswith("datetime64")
    assert g.kalshi_ts.isna().tolist() == [False, True, False]
    assert hist(s3, OTHER).market_ticker.tolist() == [f"{OTHER}-SAS"]
    m = json.loads(s3.objects[manifest_key("orderbook_delta", "nba", D)])
    assert m["rows"] == 4 and m["games"] == {"26DEC04PHIATL": 3, "26DEC04SASDAL": 1}
    assert m["events"] == {GM: 2, TT: 1, OTHER: 1} and len(m["sources"]) == 2
    assert any("date=2026-12-05" in k for k in s3.objects)                    # today's file still there


def test_rerun_with_manifest_does_not_rebuild_or_duplicate(s3):
    delta_file(s3, 1, [row(f"{GM}-PHI", 1)])
    compact(s3, "b", before="2026-12-05")
    before = s3.objects[history_key("orderbook_delta", "nba", D, game_of(GM))]
    res = compact(s3, "b", before="2026-12-05")
    assert res["rows"] == 0 and s3.objects[history_key("orderbook_delta", "nba", D, game_of(GM))] == before


def test_delete_after_manifest_and_resume_deletion(s3):
    delta_file(s3, 1, [row(f"{GM}-PHI", 1)])
    delta_file(s3, 2, [row(f"{GM}-PHI", 2)])
    compact(s3, "b", before="2026-12-05", delete=False)
    assert sum("kalshi/live/" in k for k in s3.objects) == 2
    res = compact(s3, "b", before="2026-12-05", delete=True)       # manifest exists -> just finish deleting
    assert res["deleted"] == 2 and not any(k.startswith("kalshi/live/") for k in s3.objects)
    assert len(hist(s3, GM)) == 2


def test_bad_value_fails_group_without_upload_or_delete(s3):
    delta_file(s3, 1, [row(f"{GM}-PHI", 1, price="n/a")])
    res = compact(s3, "b", before="2026-12-05", delete=True)
    assert res["failed_groups"] == 1 and "price" in res["failures"][0]
    assert not any(k.startswith("kalshi/history/") for k in s3.objects)
    assert any(k.startswith("kalshi/live/") for k in s3.objects)


def test_one_failing_group_does_not_block_others(s3):
    delta_file(s3, 1, [row(f"{GM}-PHI", 1, price="n/a")])
    put(s3, f"kalshi/live/sport=nba/channel=trade/date={D}/1.parquet", pd.DataFrame(
        {"ts": ["2026-12-04T18:00:01+00:00"], "market_ticker": [f"{GM}-PHI"], "trade_id": ["t"],
         "yes_price": ["0.53"], "no_price": ["0.47"], "count": ["10"], "taker_side": ["yes"]}))
    res = compact(s3, "b", before="2026-12-05")
    assert res["failed_groups"] == 1 and len(hist(s3, GM, "trade")) == 1


def test_new_column_mid_day_is_refused_not_dropped(s3):
    delta_file(s3, 1, [row(f"{GM}-PHI", 1)])
    delta_file(s3, 2, [{**row(f"{GM}-PHI", 2), "new_field": "x"}])
    res = compact(s3, "b", before="2026-12-05")
    assert res["failed_groups"] == 1 and "new_field" in res["failures"][0]


def test_missing_column_becomes_null(s3):
    r2 = row(f"{GM}-PHI", 2)
    del r2["kalshi_ts"]
    delta_file(s3, 1, [row(f"{GM}-PHI", 1)])
    delta_file(s3, 2, [r2])
    compact(s3, "b", before="2026-12-05")
    assert hist(s3, GM).kalshi_ts.isna().tolist() == [False, True]


def test_bounded_buffers_flush_in_row_groups(s3, monkeypatch):
    monkeypatch.setattr(C, "ROW_GROUP_ROWS", 3)
    for n in range(5):
        delta_file(s3, n, [row(f"{GM}-PHI", n * 2), row(f"{GM}-ATL", n * 2 + 1)])
    compact(s3, "b", before="2026-12-05")
    assert len(hist(s3, GM)) == 10


def test_sports_day_central_rollover():
    u = lambda s: datetime.fromisoformat(s).replace(tzinfo=timezone.utc)
    assert sports_day(u("2026-12-05T07:30")) == "2026-12-04"   # 1:30am CT
    assert sports_day(u("2026-12-05T11:00")) == "2026-12-05"   # 5am CST
    assert sports_day(u("2026-06-14T10:00")) == "2026-06-14"   # 5am CDT


def test_column_empty_in_first_file_then_filled(s3):
    """market_lifecycle `result` is None until a market settles: first file's column is null-typed."""
    put(s3, f"kalshi/live/sport=nba/channel=market_lifecycle/date={D}/1.parquet", pd.DataFrame(
        {"ts": ["2026-12-04T18:00:01+00:00"], "market_ticker": [f"{GM}-PHI"], "market_status": ["open"], "result": [None]}))
    put(s3, f"kalshi/live/sport=nba/channel=market_lifecycle/date={D}/2.parquet", pd.DataFrame(
        {"ts": ["2026-12-05T04:00:01+00:00"], "market_ticker": [f"{GM}-PHI"], "market_status": ["settled"], "result": ["yes"]}))
    res = compact(s3, "b", before="2026-12-05")
    assert res["failed_groups"] == 0
    r = hist(s3, GM, "market_lifecycle").result
    assert r.isna().tolist() == [True, False] and r.iloc[1] == "yes"


def test_day_spanning_recorder_upgrade_compacts(s3):
    """Old files (strings, no kalshi_ts/sid/seq) + new files (typed, ns timestamps, sid/seq) in one day."""
    delta_file(s3, 1, [{k: v for k, v in row(f"{GM}-PHI", 1).items() if k != "kalshi_ts"}])
    new = pd.DataFrame([{"ts": pd.Timestamp("2026-12-04T19:00:00.123456789Z"), "market_ticker": f"{GM}-PHI",
                         "side": "yes", "price": "0.4300", "delta": "2.00", "clock": 5,
                         "kalshi_ts": pd.Timestamp("2026-12-04T19:00:00.120Z"), "sid": 1, "seq": 9,
                         "event_ticker": GM}]).astype({"sid": "Int64", "seq": "Int64", "clock": "Int64"})
    put(s3, f"kalshi/live/sport=nba/channel=orderbook_delta/date={D}/2000.parquet", new)
    res = compact(s3, "b", before="2026-12-05")
    assert res["failed_groups"] == 0, res["failures"]
    g = hist(s3, GM)
    assert len(g) == 2 and g.kalshi_ts.isna().tolist() == [True, False]
    assert g.seq.isna().tolist() == [True, False] and g.seq.iloc[1] == 9
    assert g.ts.iloc[1] == pd.Timestamp("2026-12-04T19:00:00.123456Z")     # truncated to µs


def test_recorder_gap_files_are_not_compacted(s3):
    put(s3, f"kalshi/recorder/channel=gap/date={D}/1.parquet", pd.DataFrame([{"ts": "x", "sid": 1}]))
    res = compact(s3, "b", before="2026-12-05")
    assert res.get("files", 0) == 0 and any(k.startswith("kalshi/recorder/") for k in s3.objects)
