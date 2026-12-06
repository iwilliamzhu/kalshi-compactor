"""Trade recovery against a fake S3 and a fake Kalshi REST client."""
import io
import json

import pandas as pd
import pyarrow.parquet as pq

from compactor.compact import compact, game_of, history_key
from compactor.trades import day_window, recover_day, recovery_key
from tests.test_compact import FakeS3, put

D, EV = "2026-12-04", "KXNBASPREAD-26DEC04PHIATL"


class FakeRest:
    def __init__(self, trades):
        self.trades_by_market = trades
        self.calls = 0

    def event_markets(self, event):
        return [{"ticker": t, "volume_fp": "10"} for t in self.trades_by_market] + [{"ticker": f"{event}-ZERO", "volume_fp": "0"}]

    def trades(self, ticker, min_ts, max_ts):
        assert ticker.endswith("ZERO") is False      # zero-volume markets are skipped
        self.calls += 1
        return self.trades_by_market[ticker]


def rest_trade(tid, mkt, t, price="0.40"):
    return {"trade_id": tid, "ticker": mkt, "yes_price_dollars": price, "no_price_dollars": f"{1 - float(price):.2f}",
            "count_fp": "5.00", "taker_side": "yes", "created_time": t}


def recorded(tid, mkt, ts):
    return {"ts": ts, "market_ticker": mkt, "trade_id": tid, "yes_price": "0.40", "no_price": "0.60",
            "count": "5.00", "taker_side": "yes", "event_ticker": EV}


def hist(s3):
    return pq.read_table(io.BytesIO(s3.objects[history_key("trade", "nba", D, game_of(EV))])).to_pandas()


def setup(s3):
    m = f"{EV}-ATL5"
    put(s3, f"kalshi/live/sport=nba/channel=trade/date={D}/1.parquet", pd.DataFrame(
        [recorded("a", m, "2026-12-05T00:10:00.100+00:00"), recorded("c", m, "2026-12-05T00:12:00.100+00:00")]))
    compact(s3, "b", before="2026-12-05")
    return FakeRest({m: [rest_trade("a", m, "2026-12-05T00:10:00.050Z"),
                         rest_trade("b", m, "2026-12-05T00:11:00.000Z", "0.42"),
                         rest_trade("c", m, "2026-12-05T00:12:00.020Z")]})


def test_fills_kalshi_time_and_adds_missed_trades():
    s3 = FakeS3()
    rest = setup(s3)
    r = recover_day(s3, "b", "nba", D, rest)
    assert r["status"] == "recovered" and r["added"] == 1 and r["kalshi_ts_filled"] == 2 and r["missing_from_rest"] == 0
    h = hist(s3)
    assert h.trade_id.tolist() == ["a", "b", "c"]                         # sorted by Kalshi time
    assert h.source.tolist() == ["ws", "rest", "ws"]
    assert h.ts.isna().tolist() == [False, True, False]                   # never received -> no receive time
    assert h.kalshi_ts.iloc[0] == pd.Timestamp("2026-12-05T00:10:00.050Z")
    assert h.yes_price.iloc[1] == 0.42
    m = json.loads(s3.objects[recovery_key("nba", D)])
    assert m["totals"]["added"] == 1


def test_rerun_is_skipped_and_idempotent():
    s3 = FakeS3()
    rest = setup(s3)
    recover_day(s3, "b", "nba", D, rest)
    before = s3.objects[history_key("trade", "nba", D, game_of(EV))]
    assert recover_day(s3, "b", "nba", D, rest)["status"] == "already recovered"
    del s3.objects[recovery_key("nba", D)]                                # even without the marker:
    r = recover_day(s3, "b", "nba", D, rest)
    assert r["added"] == 0 and len(hist(s3)) == 3
    assert s3.objects[history_key("trade", "nba", D, game_of(EV))] == before


def test_event_with_no_recorded_trades_gets_a_file():
    s3 = FakeS3()
    m = f"{EV}-ATL5"
    put(s3, f"kalshi/live/sport=nba/channel=orderbook_delta/date={D}/1.parquet", pd.DataFrame(
        [{"ts": "2026-12-05T00:00:00+00:00", "market_ticker": m, "side": "yes", "price": "0.4", "delta": "1",
          "clock": 1, "kalshi_ts": "2026-12-05T00:00:00Z", "event_ticker": EV}]))
    compact(s3, "b", before="2026-12-05")
    rest = FakeRest({m: [rest_trade("x", m, "2026-12-05T00:11:00.000Z")]})
    r = recover_day(s3, "b", "nba", D, rest)
    assert r["added"] == 1 and hist(s3).source.tolist() == ["rest"]


def test_day_window_is_5am_central():
    s, e = day_window("2026-12-04")
    assert pd.Timestamp(s, unit="s", tz="UTC") == pd.Timestamp("2026-12-04T11:00Z")   # 5am CST
    assert e - s == 86400


def test_game_with_several_series_recovers_into_one_file():
    s3 = FakeS3()
    sp, tot = f"{EV}-ATL5", "KXNBATOTAL-26DEC04PHIATL-220"
    put(s3, f"kalshi/live/sport=nba/channel=trade/date={D}/1.parquet", pd.DataFrame(
        [recorded("a", sp, "2026-12-05T00:10:00.100+00:00"),
         {**recorded("t", tot, "2026-12-05T00:13:00.100+00:00"), "event_ticker": "KXNBATOTAL-26DEC04PHIATL"}]))
    compact(s3, "b", before="2026-12-05")

    class TwoSeries(FakeRest):
        def event_markets(self, event):
            return [{"ticker": t, "volume_fp": "1"} for t in self.trades_by_market if t.startswith(event + "-")]
    rest = TwoSeries({sp: [rest_trade("a", sp, "2026-12-05T00:10:00.050Z")],
                      tot: [rest_trade("t", tot, "2026-12-05T00:13:00.050Z"),
                            rest_trade("u", tot, "2026-12-05T00:14:00.000Z")]})
    r = recover_day(s3, "b", "nba", D, rest)
    assert r["games"] == 1 and r["added"] == 1 and r["kalshi_ts_filled"] == 2
    h = hist(s3)
    assert h.trade_id.tolist() == ["a", "t", "u"]
    assert h.event_ticker.tolist() == [EV, "KXNBATOTAL-26DEC04PHIATL", "KXNBATOTAL-26DEC04PHIATL"]
