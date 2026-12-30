#!/usr/bin/env python3
"""자동 매매 봇 테스트 — 가짜 한국투자증권으로 주문 흐름 확인 (네트워크 없음)"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'core'))
from datetime import datetime, date, timedelta, timezone
import pandas as pd
import pytest

import bot
from kis import KISError, round_px

ET = timezone(timedelta(hours=-4))


class FakeKIS:
    def __init__(self, hold=(), prices=None, fills=(), cash=10000.0, reject_loc=False, reject_moc=False):
        self.hold = [dict(h) for h in hold]; self.prices = prices or {}; self._fills = list(fills)
        self._cash = cash; self.orders = []; self.cancels = []; self.reject_loc = reject_loc; self.reject_moc = reject_moc
        self.open = []

    def ready(self): return True
    def balance(self): return [dict(h) for h in self.hold]
    def open_orders(self): return list(self.open)
    def price(self, s, ex): return self.prices.get(s)
    def buying_power(self, s, ex, px): return self._cash
    def fills(self, a, b): return list(self._fills)

    def order(self, side, sym, ex, qty, px, dvsn):
        if dvsn == '34' and self.reject_loc: raise KISError('LOC 불가')
        if dvsn == '33' and self.reject_moc: raise KISError('MOC 불가')
        self.orders.append((side, sym, qty, px, dvsn)); return str(len(self.orders))

    def cancel(self, odno, sym, ex, qty): self.cancels.append(odno)

    def daytime_order(self, side, sym, ex, qty, px):
        self.orders.append((side, sym, qty, px, 'DAY')); return str(len(self.orders))


@pytest.fixture
def live(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path); os.makedirs('data/ohlcv')
    pd.DataFrame([{'symbol': 'AAA', 'name': 'A', 'exchange': 'NASDAQ'}, {'symbol': 'BBB', 'name': 'B', 'exchange': 'NYSE'}]).to_csv('data/ohlcv/universe.csv', index=False)
    monkeypatch.setattr(bot, 'MODE', 'live'); monkeypatch.setattr(bot, 'PAUSE', False)
    monkeypatch.setattr(bot.time, 'sleep', lambda s: None)
    return tmp_path


def signals(rows, day='2026-10-22'):
    pd.DataFrame(rows).to_csv(f'data/signal_{day}.csv', index=False)


NOW = datetime(2026, 10, 22, 15, 46, tzinfo=ET)    # 목요일


class TestPreclose:
    def test_buys_loc_with_cap_and_sizing(self, live, monkeypatch):
        monkeypatch.setattr(bot, 'SIZING', 'pct')
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'},
                 {'strategy': '3', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'},
                 {'strategy': '1', 'ticker': 'BBB', 'date': '2026-10-22', 'scan_type': 'afterclose', 'price_1530': ''}])
        k = FakeKIS(prices={'AAA': 2.10}, cash=10000.0)
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == [('buy', 'AAA', 460, 2.17, '34')]        # 계좌 10000 의 10% = 1000 / 한도 2.17(2.10×1.03 올림) = 460주, 마감 뒤 신호(BBB)는 안 삼

    def test_loc_rejected_falls_back_to_limit(self, live, monkeypatch):
        monkeypatch.setattr(bot, 'SIZING', 'pct')
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        k = FakeKIS(prices={'AAA': 2.00}, reject_loc=True)
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == [('buy', 'AAA', 485, 2.02, '00')]

    def test_split_cash_equally_by_signal_count(self, live):
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'},
                 {'strategy': '3', 'ticker': 'BBB', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '4.00'}])
        k = FakeKIS(prices={'AAA': 2.00, 'BBB': 4.00}, cash=1000.0)
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == [('buy', 'AAA', 243, 2.06, '34'), ('buy', 'BBB', 121, 4.12, '34')]   # 1000 ÷ 2 = 500씩 (한도가 +3%), 남은 2.96 으로 AAA 1주 더

    def test_split_one_signal_uses_all_cash(self, live):
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        k = FakeKIS(prices={'AAA': 2.00}, cash=72.0)
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == [('buy', 'AAA', 34, 2.06, '34')]                # 72 전부 → 34주

    def test_split_drops_unaffordable_and_redistributes(self, live):
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'},
                 {'strategy': '1', 'ticker': 'BBB', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '50.00'}])
        k = FakeKIS(prices={'AAA': 2.00, 'BBB': 50.00}, cash=60.0)
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == [('buy', 'AAA', 29, 2.06, '34')]                # 30씩이면 BBB(51.5) 못 삼 → 빼고 AAA 에 60 전부

    def test_split_refills_slot_when_expensive_dropped(self, live, monkeypatch):
        monkeypatch.setattr(bot, 'MAX_NEW', 2)
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'},
                 {'strategy': '1', 'ticker': 'BBB', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '50.00'},
                 {'strategy': '1', 'ticker': 'CCC', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '3.00'}])
        k = FakeKIS(prices={'AAA': 2.00, 'BBB': 50.00, 'CCC': 3.00}, cash=40.0)
        bot.run_preclose(bot.Broker(k), NOW)
        assert [o[1] for o in k.orders] == ['AAA', 'CCC']                   # BBB 가 비싸서 빠지면 다음 신호 CCC 가 그 자리를 채움
        assert sum(o[2] * o[3] for o in k.orders) > 40 - 3.09               # 남는 돈이 1주 값보다 적게

    def test_split_uses_only_cash_keeps_holdings(self, live):
        hold = [{'symbol': 'ZZZ', 'qty': 10, 'sellable': 10, 'avg': 5.0, 'price': 5.0, 'excg': 'NASD'}]
        k = FakeKIS(hold=hold, fills=[{'date': '20261022', 'symbol': 'ZZZ', 'side': 'buy', 'qty': 10, 'price': 5.0}], prices={'AAA': 2.0, 'BBB': 2.0}, cash=40.0)
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'},
                 {'strategy': '1', 'ticker': 'BBB', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == [('buy', 'AAA', 10, 2.06, '34'), ('buy', 'BBB', 9, 2.06, '34')]      # 현금 40 ÷ 2 = 20씩(+남은 돈으로 1주), ZZZ 는 그대로

    def test_day2_exit_moc_and_slots(self, live):
        # AAA: 화(10-20) 종가 매수 → 수=1일, 목=2일 → 목요일 마감에 MOC. BBB: 수(10-21) 매수 → 목=1일 → 보유
        hold = [{'symbol': 'AAA', 'qty': 100, 'sellable': 100, 'avg': 2.0, 'price': 2.05, 'excg': 'NASD'},
                {'symbol': 'BBB', 'qty': 50, 'sellable': 50, 'avg': 4.0, 'price': 4.1, 'excg': 'NYSE'}]
        fills = [{'date': '20261020', 'symbol': 'AAA', 'side': 'buy', 'qty': 100, 'price': 2.0},
                 {'date': '20261021', 'symbol': 'BBB', 'side': 'buy', 'qty': 50, 'price': 4.0}]
        k = FakeKIS(hold=hold, fills=fills, prices={'AAA': 2.05, 'BBB': 4.1})
        k.open = [{'odno': '9', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 100, 'price': 2.1, 'excg': 'NASD'}]
        signals([{'strategy': '1', 'ticker': 'BBB', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '4.1'}])
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.cancels == ['9']                                        # 걸어 둔 익절 주문 취소 후
        assert ('sell', 'AAA', 100, 0, '33') in k.orders                 # 2일째 → 만기 MOC
        assert not any(o[1] == 'BBB' and o[0] == 'sell' for o in k.orders)   # 1일째 → 계속 보유
        assert not any(o[0] == 'buy' for o in k.orders)                  # BBB 이미 보유 → 안 삼

    def test_day2_exit_even_when_tp_order_locks_shares(self, live):
        # 익절 주문이 걸려 있으면 증권사는 sellable=0 으로 줌 → 그래도 취소하고 만기 매도해야 함
        hold = [{'symbol': 'AAA', 'qty': 19, 'sellable': 0, 'avg': 1.75, 'price': 1.64, 'excg': 'NASD'}]
        k = FakeKIS(hold=hold, fills=[{'date': '20261020', 'symbol': 'AAA', 'side': 'buy', 'qty': 19, 'price': 1.75}], prices={'AAA': 1.64})
        k.open = [{'odno': '7', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 19, 'price': 1.84, 'excg': 'NASD'}]
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.cancels == ['7'] and ('sell', 'AAA', 19, 0, '33') in k.orders

    def test_moc_rejected_falls_back(self, live):
        hold = [{'symbol': 'AAA', 'qty': 10, 'sellable': 10, 'avg': 2.0, 'price': 2.0, 'excg': 'NASD'}]
        k = FakeKIS(hold=hold, fills=[{'date': '20261020', 'symbol': 'AAA', 'side': 'buy', 'qty': 10, 'price': 2.0}], prices={'AAA': 2.0}, reject_moc=True)
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == [('sell', 'AAA', 10, 1.94, '00')]

    def test_outside_window_does_nothing(self, live):
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        k = FakeKIS(prices={'AAA': 2.0})
        bot.run_preclose(bot.Broker(k), datetime(2026, 10, 22, 15, 51, tzinfo=ET))
        assert k.orders == []

    def test_pause_and_drawdown_block_buys(self, live, monkeypatch):
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        monkeypatch.setattr(bot, 'PAUSE', True)
        k = FakeKIS(prices={'AAA': 2.0}); bot.run_preclose(bot.Broker(k), NOW); assert k.orders == []
        monkeypatch.setattr(bot, 'PAUSE', False); monkeypatch.setattr(bot, 'START_EQ', 30000.0)
        k = FakeKIS(prices={'AAA': 2.0}, cash=10000); bot.run_preclose(bot.Broker(k), NOW); assert k.orders == []   # −67% < −60% 한도

    def test_live_check_never_stops(self, live, monkeypatch):
        monkeypatch.setattr(bot, 'START_DATE', '2026-10-01')
        pd.DataFrame([{'ticker': f'T{i}', 'signal_date': '2026-10-05', 'scan_type': 'preclose', 'result_pct': '-1'} for i in range(20)]).to_csv('data/closed_positions.csv', index=False)
        assert bot.live_check()[0] is True

    def test_max_positions(self, live, monkeypatch):
        monkeypatch.setattr(bot, 'MAX_POS', 1)
        hold = [{'symbol': 'ZZZ', 'qty': 1, 'sellable': 1, 'avg': 2.0, 'price': 2.0, 'excg': 'NASD'}]
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        k = FakeKIS(hold=hold, fills=[{'date': '20261022', 'symbol': 'ZZZ', 'side': 'buy', 'qty': 1, 'price': 2.0}], prices={'AAA': 2.0})
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == []

    def test_no_double_buy_when_order_pending(self, live):
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        k = FakeKIS(prices={'AAA': 2.0})
        k.open = [{'odno': '5', 'symbol': 'AAA', 'side': 'buy', 'qty_left': 100, 'price': 2.06, 'excg': 'NASD'}]
        bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == []

    def test_dry_mode_sends_nothing(self, live, monkeypatch):
        monkeypatch.setattr(bot, 'MODE', 'dry')
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        k = FakeKIS(prices={'AAA': 2.0}); bot.run_preclose(bot.Broker(k), NOW)
        assert k.orders == []


class TestMonitor:
    def test_take_profit_orders(self, live):
        hold = [{'symbol': 'AAA', 'qty': 100, 'sellable': 100, 'avg': 2.0, 'price': 2.0, 'excg': 'NASD'},
                {'symbol': 'BBB', 'qty': 10, 'sellable': 10, 'avg': 0.8, 'price': 0.8, 'excg': 'NYSE'}]
        k = FakeKIS(hold=hold)
        k.open = [{'odno': '1', 'symbol': 'BBB', 'side': 'sell', 'qty_left': 10, 'price': 0.84, 'excg': 'NYSE'}]
        bot.place_take_profits(bot.Broker(k))
        assert k.orders == [('sell', 'AAA', 100, 2.1, '00')]             # BBB 는 이미 걸려 있음

    def test_take_profit_gap_up_sells_near_market(self, live):
        hold = [{'symbol': 'AAA', 'qty': 2, 'sellable': 2, 'avg': 2.70, 'price': 3.9, 'excg': 'NASD'}]
        k = FakeKIS(hold=hold, prices={'AAA': 3.92})
        bot.place_take_profits(bot.Broker(k))
        assert k.orders == [('sell', 'AAA', 2, 3.88, '00')]           # 목표(2.84)보다 위 → 현재가 −1%

    def test_take_profit_never_below_target(self, live):
        hold = [{'symbol': 'AAA', 'qty': 5, 'sellable': 5, 'avg': 1.30, 'price': 1.37, 'excg': 'NASD'}]
        k = FakeKIS(hold=hold, prices={'AAA': 1.37})
        bot.place_take_profits(bot.Broker(k))
        assert k.orders == [('sell', 'AAA', 5, 1.36, '00')]            # 1.37×0.99=1.356 → 목표 1.36 아래로는 안 감

    def test_take_profit_retried_when_missing(self, live):
        hold = [{'symbol': 'AAA', 'qty': 2, 'sellable': 2, 'avg': 2.0, 'price': 2.0, 'excg': 'NASD'}]
        k = FakeKIS(hold=hold, prices={'AAA': 2.0})
        bot.place_take_profits(bot.Broker(k)); k.open = [{'odno': '1', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 2, 'price': 2.1, 'excg': 'NASD'}]
        bot.place_take_profits(bot.Broker(k))
        assert k.orders == [('sell', 'AAA', 2, 2.1, '00')]             # 이미 걸려 있으면 다시 안 검

    def test_stop_loss(self, live):
        hold = [{'symbol': 'AAA', 'qty': 100, 'sellable': 0, 'avg': 2.0, 'price': 1.59, 'excg': 'NASD'},
                {'symbol': 'BBB', 'qty': 10, 'sellable': 10, 'avg': 4.0, 'price': 3.4, 'excg': 'NYSE'}]
        k = FakeKIS(hold=hold, prices={'AAA': 1.59, 'BBB': 3.4})
        k.open = [{'odno': '7', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 100, 'price': 2.1, 'excg': 'NASD'}]
        sold = []
        orig = k.order
        def order(side, sym, ex, qty, px, dvsn):
            r = orig(side, sym, ex, qty, px, dvsn); k.hold = [h for h in k.hold if h['symbol'] != sym]; return r
        k.order = order
        bot.check_stops(bot.Broker(k))
        assert k.cancels == ['7'] and k.orders == [('sell', 'AAA', 100, 1.54, '00')]   # −20.5% → 취소 후 현재가 −3%; BBB(−15%)는 유지

    def test_round_px(self):
        assert round_px(2.163, up=True) == 2.17 and round_px(2.169) == 2.16 and round_px(0.51234) == 0.5123


class TestLiveRecord:
    def test_order_recorded_then_closed(self, live, monkeypatch):
        signals([{'strategy': '1', 'ticker': 'AAA', 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': '2.00'}])
        k = FakeKIS(prices={'AAA': 2.00}, cash=100.0)
        bot.run_preclose(bot.Broker(k), NOW)
        d = pd.read_csv('data/live_trades.csv', dtype=str)
        assert list(d.symbol) == ['AAA'] and d.status[0] == 'ordered' and 95 < float(d.weight_pct[0]) <= 100
        k2 = FakeKIS(fills=[{'date': '20261022', 'symbol': 'AAA', 'side': 'buy', 'qty': 48, 'price': 2.00},
                            {'date': '20261023', 'symbol': 'AAA', 'side': 'sell', 'qty': 48, 'price': 2.10}])
        monkeypatch.setattr(bot, 'now_et', lambda: datetime(2026, 10, 23, 16, 30, tzinfo=ET))
        bot.run_record(bot.Broker(k2))
        d = pd.read_csv('data/live_trades.csv', dtype=str)
        assert d.status[0] == 'closed' and d.result[0] == '익절' and abs(float(d.ret_pct[0]) - 5.0) < 0.01
        assert d.qty[0] == '48' and abs(float(d.pnl_usd[0]) - 4.8) < 0.01   # 2026-10-27 사용자 결정: 금액·수량 공개 기록
        a = pd.read_csv('data/live_account.csv'); assert list(a.columns) == ['date', 'equity_usd', 'cash_usd', 'stock_usd', 'usdkrw', 'krw_total'] and len(a) == 1

    def test_unfilled_and_holding(self, live, monkeypatch):
        bot.live_record_order('2026-10-22', 'AAA', 50.0, 2.06); bot.live_record_order('2026-10-22', 'BBB', 50.0, 4.12)
        k = FakeKIS(hold=[{'symbol': 'BBB', 'qty': 10, 'sellable': 10, 'avg': 4.0, 'price': 4.2, 'excg': 'NYSE'}], prices={'BBB': 4.2},
                    fills=[{'date': '20261022', 'symbol': 'BBB', 'side': 'buy', 'qty': 10, 'price': 4.0}])
        monkeypatch.setattr(bot, 'now_et', lambda: datetime(2026, 10, 23, 16, 30, tzinfo=ET))
        bot.run_record(bot.Broker(k))
        d = pd.read_csv('data/live_trades.csv', dtype=str).set_index('symbol')
        assert d.at['AAA', 'status'] == 'unfilled' and d.at['BBB', 'status'] == 'holding' and abs(float(d.at['BBB', 'cur_pct']) - 5.0) < 0.01

    def test_sell_then_rebuy_same_symbol_not_mixed(self, live, monkeypatch):
        # 2026-11-25 SUPX: 11/23 산 2주를 11/25 장중 손절, 같은 날 마감에 19주 다시 사서 11/27 익절
        bot.live_record_order('2026-11-23', 'SUPX', 12.5, 3.13); bot.live_record_order('2026-11-25', 'SUPX', 92.8, 2.455)
        k = FakeKIS(fills=[{'date': '20261123', 'symbol': 'SUPX', 'side': 'buy', 'qty': 2, 'price': 3.13},
                           {'date': '20261125', 'symbol': 'SUPX', 'side': 'buy', 'qty': 19, 'price': 2.455},
                           {'date': '20261125', 'symbol': 'SUPX', 'side': 'sell', 'qty': 2, 'price': 2.47},
                           {'date': '20261127', 'symbol': 'SUPX', 'side': 'sell', 'qty': 19, 'price': 2.57}])
        monkeypatch.setattr(bot, 'now_et', lambda: datetime(2026, 11, 27, 16, 30, tzinfo=ET))
        bot.run_record(bot.Broker(k))
        d = pd.read_csv('data/live_trades.csv', dtype=str)
        a, b2 = d.iloc[0], d.iloc[1]
        assert a.qty == '2' and a.result == '손절' and abs(float(a.sell_px) - 2.47) < 1e-6
        assert b2.qty == '19' and b2.result == '익절' and abs(float(b2.sell_px) - 2.57) < 1e-6 and abs(float(b2.sell_usd) - 48.83) < 0.01

    def test_buy_at_close_then_sold_after_hours_same_day(self, live, monkeypatch):
        # 2026-12-18 BVC: 마감에 48주 사고 같은 날 장후 +15% 에 팔림 → 끝난 거래로 기록돼야 함
        bot.live_record_order('2026-12-18', 'BVC', 77.3, 3.31)
        k = FakeKIS(fills=[{'date': '20261218', 'symbol': 'BVC', 'side': 'sell', 'qty': 48, 'price': 3.81},
                           {'date': '20261218', 'symbol': 'BVC', 'side': 'buy', 'qty': 48, 'price': 3.31}])
        monkeypatch.setattr(bot, 'now_et', lambda: datetime(2026, 12, 18, 21, 0, tzinfo=ET))
        bot.run_record(bot.Broker(k))
        r = pd.read_csv('data/live_trades.csv', dtype=str).iloc[0]
        assert r.status == 'closed' and r.result == '익절' and abs(float(r.sell_px) - 3.81) < 1e-6 and r.qty == '48'


class TestExtHours:
    H = [{'symbol': 'AAA', 'qty': 10, 'sellable': 10, 'avg': 2.00, 'price': 2.0, 'excg': 'NASD'},
         {'symbol': 'BBB', 'qty': 5, 'sellable': 0, 'avg': 4.00, 'price': 4.0, 'excg': 'NYSE'}]
    EST = timezone(timedelta(hours=-5))

    def test_sessions(self):
        E = self.EST
        assert bot.ext_session(datetime(2026, 12, 11, 16, 10, tzinfo=E)) == 'after'      # 금 장후
        assert bot.ext_session(datetime(2026, 12, 14, 4, 5, tzinfo=E)) == 'pre'          # 월 장전
        assert bot.ext_session(datetime(2026, 12, 13, 20, 5, tzinfo=E)) == 'day'         # 일 20:05 ET = 한국 월 10:05
        assert bot.ext_session(datetime(2026, 12, 11, 20, 5, tzinfo=E)) is None          # 한국 토요일
        assert bot.ext_session(datetime(2026, 12, 14, 12, 0, tzinfo=E)) is None          # 본장
        assert bot.ext_session(datetime(2026, 12, 24, 20, 5, tzinfo=E)) is None          # 한국 12/25 = 미국 휴장

    def test_after_and_pre_place_ext_limit(self, live):
        for t in (datetime(2026, 12, 11, 16, 10, tzinfo=self.EST), datetime(2026, 12, 14, 4, 5, tzinfo=self.EST)):
            k = FakeKIS(hold=self.H)
            bot.run_ext(bot.Broker(k), t)
            assert k.orders == [('sell', 'AAA', 10, 2.30, '00')]          # 팔 수 없는 BBB 는 건너뜀, 같은 종목 두 번 안 검

    def test_day_session_uses_daytime_api_and_skips_pending(self, live):
        k = FakeKIS(hold=self.H); k.hold[1]['sellable'] = 5
        k.open = [{'odno': '9', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 10, 'price': 2.3, 'excg': 'NASD'}]
        bot.run_ext(bot.Broker(k), datetime(2026, 12, 13, 20, 5, tzinfo=self.EST))
        assert k.orders == [('sell', 'BBB', 5, 4.60, 'DAY')]

    def test_not_in_session_does_nothing(self, live):
        k = FakeKIS(hold=self.H)
        bot.run_ext(bot.Broker(k), datetime(2026, 12, 14, 12, 0, tzinfo=self.EST))
        assert k.orders == []

    def test_open_cancels_ext_then_places_tp(self, live):
        for px in (2.30, 2.40):      # 지금 기준(+15%) 주문도, 기준을 바꾸기 전에 걸린 +20% 주문도 지워야 함 (2026-12-14 SDOT)
            k = FakeKIS(hold=[dict(self.H[0], sellable=0)], prices={'AAA': 2.02})
            k.open = [{'odno': '7', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 10, 'price': px, 'excg': 'NASD'}]
            b = bot.Broker(k)
            assert bot.cancel_ext_sells(b) == {'7'} and k.cancels == ['7']
            k.open = []; k.hold[0]['sellable'] = 10
            bot.place_take_profits(b)
            assert k.orders == [('sell', 'AAA', 10, 2.10, '00')]

    def test_open_keeps_normal_tp_order(self, live):
        k = FakeKIS(hold=[dict(self.H[0], sellable=0)])
        k.open = [{'odno': '7', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 10, 'price': 2.10, 'excg': 'NASD'}]
        assert bot.cancel_ext_sells(bot.Broker(k)) == set() and k.cancels == []

    def test_retry_only_touches_orders_seen_at_open(self, live):
        k = FakeKIS(hold=[dict(self.H[0], sellable=0)])
        k.open = [{'odno': '9', 'symbol': 'AAA', 'side': 'sell', 'qty_left': 10, 'price': 2.60, 'excg': 'NASD'}]   # 봇이 갭 상승 때 새로 건 높은 매도
        assert bot.cancel_ext_sells(bot.Broker(k), {'7'}) == set() and k.cancels == []


class TestExpireEarly:
    def test_sells_only_day2_holdings_now(self, live):
        hold = [{'symbol': 'OLD', 'qty': 10, 'sellable': 0, 'avg': 2.0, 'price': 1.9, 'excg': 'NASD'},
                {'symbol': 'NEW', 'qty': 5, 'sellable': 0, 'avg': 4.0, 'price': 4.1, 'excg': 'NYSE'}]
        k = FakeKIS(hold=hold, prices={'OLD': 1.9, 'NEW': 4.1},
                    fills=[{'date': '20261214', 'symbol': 'OLD', 'side': 'buy', 'qty': 10, 'price': 2.0},
                           {'date': '20261215', 'symbol': 'NEW', 'side': 'buy', 'qty': 5, 'price': 4.0}])
        k.open = [{'odno': '3', 'symbol': 'OLD', 'side': 'sell', 'qty_left': 10, 'price': 2.10, 'excg': 'NASD'},
                  {'odno': '4', 'symbol': 'NEW', 'side': 'sell', 'qty_left': 5, 'price': 4.20, 'excg': 'NYSE'}]
        b = bot.Broker(k); orig = k.balance
        k.balance = lambda: [h for h in orig() if not (h['symbol'] == 'OLD' and any(o[1] == 'OLD' for o in k.orders))]   # 첫 매도 주문 뒤 다 팔린 것으로
        import time as _t; real = _t.sleep; _t.sleep = lambda *_: None
        try:
            assert bot.expire_early(b, date(2026, 12, 16)) == ['OLD']      # 12/14 매수 → 12/16 이 2거래일째. NEW(12/15 매수)는 아직
        finally:
            _t.sleep = real
        assert k.cancels == ['3'] and k.orders == [('sell', 'OLD', 10, 1.84, '00')]   # 익절 주문 지우고 현재가 −3% 로, NEW 는 그대로


# ─── 2026-12-30: 한국투자 조회가 시간 초과로 실패해도 작업이 죽지 않는다 (규칙은 그대로) ────────────────
def test_ext_retries_balance_read_then_places_order(live):
    class Flaky(FakeKIS):
        n = 0
        def balance(self):
            Flaky.n += 1
            if Flaky.n <= 2:
                raise KISError('inquire-balance 요청 실패(ConnectTimeout)')
            return super().balance()
    k = Flaky(hold=[{'symbol': 'AAA', 'qty': 10, 'sellable': 10, 'avg': 2.0, 'price': 2.0, 'excg': 'NASD'}], prices={'AAA': 2.0})
    bot.run_ext(bot.Broker(k), datetime(2026, 12, 14, 4, 5, tzinfo=timezone(timedelta(hours=-5))))     # 장전
    assert [(o[0], o[1], o[2], o[3]) for o in k.orders] == [('sell', 'AAA', 10, bot.ext_target(2.0))]


def test_ext_gives_up_after_repeated_read_failures(live):
    class Dead(FakeKIS):
        def balance(self): raise KISError('inquire-balance 요청 실패(ConnectTimeout)')
    k = Dead()
    with pytest.raises(KISError):
        bot.run_ext(bot.Broker(k), datetime(2026, 12, 14, 4, 5, tzinfo=timezone(timedelta(hours=-5))))
    assert k.orders == []                                                        # 주문은 하나도 안 나감


def test_monitor_survives_take_profit_failure_at_open(live, monkeypatch):
    calls = {'tp': 0, 'stops': 0}
    def tp(b):
        calls['tp'] += 1
        if calls['tp'] == 1:
            raise KISError('inquire-balance 요청 실패(ConnectTimeout)')
        return []
    clock = {'t': datetime(2026, 12, 14, 9, 30, 30, tzinfo=timezone(timedelta(hours=-5)))}
    monkeypatch.setattr(bot, 'now_et', lambda: clock['t'])
    def su(t):
        if t > clock['t']:
            clock['t'] = t
        if calls['stops'] >= 2:                                                  # 두 번 확인한 뒤에는 15:40 으로 넘겨 끝낸다
            clock['t'] = clock['t'].replace(hour=15, minute=40, second=5)
    monkeypatch.setattr(bot, 'sleep_until', su)
    monkeypatch.setattr(bot, 'place_take_profits', tp)
    monkeypatch.setattr(bot, 'check_stops', lambda b: calls.__setitem__('stops', calls['stops'] + 1) or [])
    monkeypatch.setattr(bot, 'expire_early', lambda b, d: [])
    monkeypatch.setattr(bot, 'cancel_ext_sells', lambda b, only=None: set())
    bot.run_monitor(bot.Broker(FakeKIS()))
    assert calls['tp'] >= 2 and calls['stops'] >= 2                              # 첫 실패 뒤에도 감시가 이어지고 익절 주문을 다시 건다
