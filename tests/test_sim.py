#!/usr/bin/env python3
"""시뮬레이션(core/sim_realistic.py)이 봇(core/bot.py)과 똑같이 움직이는지 확인 — 네트워크 없음"""
import os, sys, random
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'core'))
from datetime import datetime, date, timedelta, timezone
import numpy as np, pandas as pd
import pytest

import bot
import sim_realistic as S
from kis import round_px
from test_bot import FakeKIS, signals as write_signals

ET = timezone(timedelta(hours=-4))
D0, D1, D2, D3 = date(2026, 10, 19), date(2026, 10, 20), date(2026, 10, 21), date(2026, 10, 22)   # 월~목 (평범한 주)


def mk(rows):
    """rows: [(date, 'HH:MM', o, h, l, c)] → Bars"""
    df = pd.DataFrame([dict(t=datetime(d.year, d.month, d.day, int(hm[:2]), int(hm[3:])), o=o, h=h, l=l, c=c, v=1000) for d, hm, o, h, l, c in rows])
    return df


def flat(d, px, times=('09:30', '09:31', '12:00', '15:39', '15:45', '15:59', '16:00')):
    return [(d, t, px, px, px, px) for t in times]


def path(rows, avg=2.00, d0=D0, **kw):
    return S.position_path(S.Bars(mk(rows), d0), d0, avg, **kw)


# ─── 주문 가격이 봇과 같은가 ─────────────────────────────────────────────────
def test_target_prices_match_bot():
    random.seed(1)
    for _ in range(2000):
        avg = round(random.uniform(0.3, 40), random.choice([2, 3, 4]))
        rows = flat(D0, avg) + [(D1, '04:10', avg, avg * 3, avg, avg * 3)]            # 장전에 크게 튐 → +15% 지정가에 체결
        r = path(rows, avg=avg)
        assert r['kind'] == 'ext_pre' and r['px'] == bot.ext_target(avg)
        rows = flat(D0, avg) + [(D1, '09:30', avg, avg, avg, avg), (D1, '09:31', avg, avg * 1.2, avg, avg * 1.2)]
        r = path(rows, avg=avg, ext=False)
        assert r['kind'] == 'tp' and r['px'] == round_px(avg * (1 + bot.TP) + 1e-9)   # place_take_profits 와 같은 식


# ─── 매수 수량이 봇과 같은가 (봇의 실제 함수를 돌려서 비교) ───────────────────
def test_plan_buys_matches_bot(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path); os.makedirs('data/ohlcv')
    monkeypatch.setattr(bot, 'MODE', 'live'); monkeypatch.setattr(bot, 'PAUSE', False); monkeypatch.setattr(bot, 'SIZING', 'split')
    monkeypatch.setattr(bot, 'START_EQ', 0); monkeypatch.setattr(bot.time, 'sleep', lambda s: None)
    monkeypatch.setattr(bot, 'live_record_order', lambda *a, **k: None)
    random.seed(7); names = [f'S{chr(65 + i)}{chr(65 + j)}' for i in range(5) for j in range(5)]
    pd.DataFrame([{'symbol': n, 'name': n, 'exchange': 'NASDAQ'} for n in names]).to_csv('data/ohlcv/universe.csv', index=False)
    now = datetime(2026, 10, 22, 15, 46, tzinfo=ET)
    for trial in range(400):
        k = random.randint(1, 14); syms = random.sample(names, k)
        px = {s: round(random.choice([random.uniform(1, 4), random.uniform(1, 12), random.uniform(5, 60)]), 2) for s in syms}
        two = set(random.sample(syms, random.randint(0, min(3, k))))
        rows = []
        for s in syms:
            for st in (['1', '3'] if s in two else [random.choice(['1', '3'])]):
                rows.append({'strategy': st, 'ticker': s, 'date': '2026-10-22', 'scan_type': 'preclose', 'price_1530': f'{px[s]:.2f}'})
        random.shuffle(rows); write_signals(rows)
        nh = random.randint(0, 9); held = random.sample(names, nh)
        cash = round(random.choice([random.uniform(3, 60), random.uniform(50, 800), random.uniform(500, 5000)]), 2)
        hold = [{'symbol': h, 'qty': 3, 'sellable': 3, 'avg': 2.0, 'price': 2.0, 'excg': 'NASD'} for h in held]
        kis = FakeKIS(hold=hold, prices=dict(px), cash=cash, fills=[{'date': '20261022', 'symbol': h, 'side': 'buy', 'qty': 3, 'price': 2.0} for h in held])
        bot.run_preclose(bot.Broker(kis), now)
        real = [(o[1], o[2], o[3]) for o in kis.orders if o[0] == 'buy']
        order = [(s, px[s]) for s, _ in bot.todays_signals('2026-10-22')]            # 봇이 보는 순서
        mine, _ = S.plan_buys(order, set(held), cash)
        assert [(s, q, l) for s, q, l, _ in mine] == real, (trial, cash, held, px)


# ─── 한 종목이 언제·얼마에 팔리는가 ──────────────────────────────────────────
def test_tp_needs_trade_through_and_fills_at_limit():
    base = flat(D0, 2.00)
    assert path(base + [(D1, '09:30', 2.00, 2.00, 2.00, 2.00), (D1, '10:00', 2.00, 2.10, 2.00, 2.05)] + flat(D2, 2.0), ext=False)['kind'] != 'tp'   # 2.10 에 닿기만 함
    r = path(base + [(D1, '09:30', 2.00, 2.00, 2.00, 2.00), (D1, '10:00', 2.00, 2.11, 2.00, 2.05)])
    assert (r['kind'], r['px'], r['time']) == ('tp', 2.10, datetime(2026, 10, 20, 10, 0))


def test_first_minute_counts_only_if_it_closes_above():
    base = flat(D0, 2.00)
    r = path(base + [(D1, '09:30', 2.00, 2.30, 2.00, 2.02), (D1, '09:31', 2.02, 2.02, 2.02, 2.02)] + flat(D2, 2.0), ext=False)
    assert r['kind'] == 'exp'                                  # 09:30 봉 안에서만 잠깐 튄 것은 체결로 안 봄(주문이 30초에 들어감)
    r = path(base + [(D1, '09:30', 2.00, 2.30, 2.00, 2.20)])
    assert (r['kind'], r['px']) == ('tp', 2.10)


def test_gap_up_sells_near_open_never_below_target():
    base = flat(D0, 2.00)
    r = path(base + [(D1, '09:30', 2.60, 2.70, 2.50, 2.60)], ext=False)
    assert (r['kind'], r['px']) == ('gap', 2.57)               # 2.60 × 0.99 = 2.574 → 2.57
    r = path(base + [(D1, '09:30', 2.11, 2.12, 2.00, 2.00)], ext=False)
    assert (r['kind'], r['px']) == ('gap', 2.10)               # 2.11 × 0.99 = 2.08 < 목표 → 목표가


def test_stop_checked_each_minute_until_1539():
    base = flat(D0, 2.00)
    r = path(base + [(D1, '09:30', 1.95, 1.95, 1.90, 1.90), (D1, '11:00', 1.70, 1.70, 1.58, 1.60), (D1, '11:01', 1.60, 1.65, 1.55, 1.62)], slip=0.01)
    assert r['kind'] == 'sl' and r['time'] == datetime(2026, 10, 20, 11, 1) and abs(r['px'] - 1.60 * (1 - 0.01 * S.SLIP_SL_X)) < 1e-9
    r = path(base + [(D1, '09:30', 1.95, 1.95, 1.90, 1.90), (D1, '11:00', 1.70, 1.70, 1.50, 1.61)] + flat(D2, 1.61), slip=0.01)
    assert r['kind'] == 'exp'                                  # 장중에 −25% 까지 갔어도 그 분의 끝이 −20% 위면 손절 아님
    # 15:39 봉에서 −25% 로 끝나도 그날은 더 확인하지 않는다(15:40 에 감시 끝) → 다음 날 09:31 첫 확인에서 손절
    r = path(base + [(D1, '09:30', 1.95, 1.95, 1.90, 1.90), (D1, '15:39', 1.70, 1.70, 1.50, 1.50), (D1, '15:45', 1.5, 1.5, 1.5, 1.5)] + flat(D2, 1.50), slip=0.01)
    assert r['kind'] == 'sl' and r['time'] == datetime(2026, 10, 21, 9, 31) and abs(r['px'] - 1.50 * (1 - 0.01 * S.SLIP_SL_X)) < 1e-9
    # 15:38 봉에서 −25% 로 끝나면 15:39 확인에서 그날 손절
    r = path(base + [(D1, '09:30', 1.95, 1.95, 1.90, 1.90), (D1, '15:38', 1.70, 1.70, 1.50, 1.50)], slip=0.01)
    assert r['kind'] == 'sl' and r['time'] == datetime(2026, 10, 20, 15, 39)


def test_expiry_at_1540_on_second_day_uses_price_then():
    rows = flat(D0, 2.00) + flat(D1, 2.00) + [(D2, '09:30', 2.0, 2.0, 2.0, 2.0), (D2, '15:39', 1.98, 1.98, 1.96, 1.96), (D2, '15:41', 2.2, 2.3, 2.2, 2.3)]
    r = path(rows, slip=0.01)
    assert r['kind'] == 'exp' and r['time'] == datetime(2026, 10, 21, 15, 40) and abs(r['px'] - 1.96 * 0.99) < 1e-9   # 15:41 의 급등은 이미 판 뒤
    rows = flat(D0, 2.00) + [(D1, '09:30', 2.0, 2.0, 2.0, 2.0), (D1, '15:50', 2.0, 2.2, 2.0, 2.2)]
    r = path(rows)
    assert (r['kind'], r['time']) == ('tp', datetime(2026, 10, 20, 15, 50))       # 첫날은 15:40 뒤에도 +5% 주문이 살아 있음


def test_ext_sessions_plus15():
    base = flat(D0, 2.00)                                       # +15% = 2.30
    assert path(base + [(D0, '16:05', 2.0, 2.5, 2.0, 2.5)] + flat(D1, 2.0) + flat(D2, 2.0))['kind'] == 'exp'   # 16:09 전에는 주문이 아직 없음
    r = path(base + [(D0, '16:20', 2.0, 2.31, 2.0, 2.1)])
    assert (r['kind'], r['px'], r['time']) == ('ext_after', 2.30, datetime(2026, 10, 19, 16, 20))
    assert path(base + [(D0, '17:00', 2.0, 2.5, 2.0, 2.5)] + flat(D1, 2.0) + flat(D2, 2.0))['kind'] == 'exp'   # 17:00 부터는 한국투자 장후가 끝남
    assert path(base + [(D0, '19:00', 2.0, 2.5, 2.0, 2.5)] + flat(D1, 2.0) + flat(D2, 2.0))['kind'] == 'exp'   # 17:00~주간거래 시작 사이에는 걸린 주문이 없음
    assert path(base + [(D1, '04:02', 2.0, 2.5, 2.0, 2.0)] + flat(D1, 2.0) + flat(D2, 2.0))['kind'] == 'exp'   # 04:03 전
    r = path(base + [(D1, '04:03', 2.0, 2.31, 2.0, 2.0)])
    assert (r['kind'], r['px']) == ('ext_pre', 2.30)
    assert path(base + [(D1, '08:00', 2.0, 2.30, 2.0, 2.0)] + flat(D1, 2.0) + flat(D2, 2.0))['kind'] == 'exp'  # 닿기만 함
    r = path(base + [(D1, '08:00', 2.0, 2.31, 2.0, 2.0)] + flat(D1, 2.0) + flat(D2, 2.0), ext_strict=True)
    assert r['kind'] == 'exp'                                   # 까다로운 기준: 그 분의 끝도 지정가 위여야


def test_early_close_day_no_expiry():
    d0, e1, e2, e3 = date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30)   # 화, 수, (목 휴장) 금=조기 마감, 월
    rows = flat(d0, 2.00) + flat(e1, 2.00) + [(e2, '09:30', 2.0, 2.0, 2.0, 2.0), (e2, '12:59', 2.0, 2.0, 2.0, 2.0)] + flat(e3, 1.90)
    r = path(rows, d0=d0, early={'2026-11-27'}, slip=0.0)
    assert r['kind'] == 'exp' and r['time'] == datetime(2026, 11, 30, 15, 40) and r['px'] == 1.90
    r = path(rows, d0=d0, early=set(), slip=0.0)
    assert r['time'] == datetime(2026, 11, 27, 15, 40)          # 조기 마감일이 아니었다면 금요일에 만기


def test_reverse_split_is_not_a_gain():
    rows = flat(D0, 2.00) + [(D1, '04:10', 20.0, 20.5, 19.9, 20.0)] + flat(D1, 20.0) + flat(D2, 20.0)   # 다음 날 10:1 병합 → 가격만 10배
    b = S.Bars(mk(rows), D0, [(D1, 10.0, 1.0)])
    r = S.position_path(b, D0, 2.00, slip=0.0)
    assert r['kind'] == 'exp' and abs(r['px'] - 2.00) < 1e-9
    assert S.position_path(S.Bars(mk(rows), D0), D0, 2.00)['kind'] == 'ext_pre'     # 보정이 없으면 가짜 급등으로 잡힘


# ─── 계좌: 판 돈을 언제 다시 쓰는가 ──────────────────────────────────────────
def run(sig_rows, data, start=100.0, **kw):
    sig = pd.DataFrame(sig_rows, columns=['date', 'ticker', 'n', 'strategy', 'px1530', 'src'])
    minutes = {k: S.Bars(mk(v), datetime.strptime(k[1], '%Y-%m-%d').date()) for k, v in data.items()}
    return S.simulate(sig, minutes, {}, start_usd=start, fee=0.0, slip=0.0, **kw)


def test_cash_reuse_timing():
    a = flat(D0, 2.00) + flat(D1, 2.00) + flat(D2, 2.00)                         # AAA: 월 매수 → 수 15:40 만기
    b = flat(D2, 4.00) + flat(D3, 4.00)                                          # BBB: 수요일 신호
    T, E, s = run([('2026-10-19', 'AAA', 1, '1', 2.0, 't'), ('2026-10-21', 'BBB', 1, '1', 4.0, 't')], {('AAA', '2026-10-19'): a, ('BBB', '2026-10-21'): b})
    A, B = T.iloc[0], T.iloc[1]
    assert A.status == 'bought' and A.qty == 48 and A.exit == 'exp'              # 100 ÷ 2.06 = 48주 (수량은 한도가 기준)
    assert B.status in ('bought', 'holding') and B.qty == 24                               # 15:40 에 판 돈(96)+남은 돈(4)=100 → 100 ÷ 4.12 = 24주
    # 같은 날 15:50 에 익절된 돈은 그날 15:46 매수에 못 씀
    a2 = flat(D0, 2.00) + [(D1, '09:30', 2.0, 2.0, 2.0, 2.0), (D1, '15:45', 2.0, 2.0, 2.0, 2.0), (D1, '15:50', 2.0, 2.2, 2.0, 2.2), (D1, '16:00', 2.2, 2.2, 2.2, 2.2)]
    b2 = flat(D1, 4.00) + flat(D2, 4.00) + flat(D3, 4.0)
    T, E, s = run([('2026-10-19', 'AAA', 1, '1', 2.0, 't'), ('2026-10-20', 'BBB', 1, '1', 4.0, 't')], {('AAA', '2026-10-19'): a2, ('BBB', '2026-10-20'): b2})
    assert T.iloc[0].exit == 'tp' and T.iloc[1].status == 'skipped' and '1주도' in T.iloc[1].why      # 남은 4달러로는 4.12 한도에 1주도 못 삼
    # 산 날 장후에 +15% 로 팔린 돈은 다음 날 매수에 쓰임
    a3 = flat(D0, 2.00) + [(D0, '16:30', 2.0, 2.4, 2.0, 2.4)]
    T, E, s = run([('2026-10-19', 'AAA', 1, '1', 2.0, 't'), ('2026-10-20', 'BBB', 1, '1', 4.0, 't')], {('AAA', '2026-10-19'): a3, ('BBB', '2026-10-20'): b2})
    assert T.iloc[0].exit == 'ext_after' and T.iloc[1].status in ('bought', 'holding') and T.iloc[1].qty == 27     # 4 + 48×2.30 = 114.4 → ÷ 4.12 = 27주


def test_held_symbol_not_bought_again_and_unfilled_keeps_cash():
    a = flat(D0, 2.00) + flat(D1, 2.00) + flat(D2, 2.00)
    T, E, s = run([('2026-10-19', 'AAA', 1, '1', 2.0, 't'), ('2026-10-20', 'AAA', 1, '1', 2.0, 't')], {('AAA', '2026-10-19'): a, ('AAA', '2026-10-20'): a[7:]})
    assert T.iloc[1].status == 'skipped' and T.iloc[1].why == '이미 보유 중'
    up = [(D0, '09:30', 2.0, 2.0, 2.0, 2.0), (D0, '15:45', 2.0, 2.0, 2.0, 2.0), (D0, '16:00', 2.1, 2.1, 2.1, 2.1)]     # 종가 2.10 > 한도 2.06
    T, E, s = run([('2026-10-19', 'AAA', 1, '1', 2.0, 't')], {('AAA', '2026-10-19'): up})
    assert T.iloc[0].status == 'unfilled' and abs(s['final_usd'] - 100.0) < 1e-9


def test_fees_and_equity_add_up():
    a = flat(D0, 2.00) + [(D1, '09:30', 2.0, 2.0, 2.0, 2.0), (D1, '10:00', 2.0, 2.2, 2.0, 2.2)]
    sig = pd.DataFrame([('2026-10-19', 'AAA', 1, '1', 2.0, 't')], columns=['date', 'ticker', 'n', 'strategy', 'px1530', 'src'])
    T, E, s = S.simulate(sig, {('AAA', '2026-10-19'): S.Bars(mk(a), D0)}, {}, start_usd=100.0, fee=0.0028, slip=0.0)
    q = int((100 / 1.0028) // 2.06)                              # 주문가능금액 = 현금 ÷ (1+수수료)
    want = 100 - q * 2.00 * 1.0028 + q * 2.10 * (1 - 0.0028)
    assert T.iloc[0].qty == q and abs(s['final_usd'] - want) < 1e-9
    assert abs(T.iloc[0].ret_pct - ((2.10 * (1 - 0.0028)) / (2.00 * 1.0028) - 1) * 100) < 1e-9


# ─── 2026-12-30 추가: 실제 체결과 대조해서 고친 규칙들 ───────────────────────
def mkv(rows):
    """rows: [(date, 'HH:MM', o, h, l, c, v)] → Bars 용 DataFrame"""
    return pd.DataFrame([dict(t=datetime(d.year, d.month, d.day, int(hm[:2]), int(hm[3:])), o=o, h=h, l=l, c=c, v=v) for d, hm, o, h, l, c, v in rows])


def pathv(rows, avg=2.00, d0=D0, **kw):
    return S.position_path(S.Bars(mkv(rows), d0), d0, avg, **kw)


def flatv(d, px, v=1000, times=('09:30', '09:31', '12:00', '15:39', '15:45', '15:59', '16:00')):
    return [(d, t, px, px, px, px, v) for t in times]


def test_limit_fills_only_when_traded_above_it():
    # 실제: 2026-12-18 TVGN 장전 +15%(1.62) — 고가 1.6293(지정가보다 1센트도 안 높음)에서 체결됐다
    base = flat(D0, 1.405)
    r = path(base + [(D1, '07:07', 1.62, 1.62, 1.62, 1.62)], avg=1.405)
    assert r is None or r['kind'] != 'ext_pre'                                   # 딱 닿기만 한 것은 체결로 안 봄
    r = path(base + [(D1, '07:10', 1.6293, 1.6293, 1.61, 1.61)], avg=1.405)
    assert r['kind'] == 'ext_pre' and r['px'] == 1.62


def test_big_position_sells_only_as_much_as_traded_above_limit():
    base = flatv(D0, 2.00)
    thin = [(D1, '07:15', 2.40, 2.40, 2.40, 2.40, 200)]                          # 장전에 200주가 +20% 에 거래됨 (지정가 2.30)
    tail = flatv(D1, 2.00) + flatv(D2, 2.00)
    r = pathv(base + thin + tail, qty=None)
    assert r['kind'] == 'ext_pre' and r['left'] == 0                             # 수량을 모르면(아주 작은 주문) 전부 체결
    r = pathv(base + thin + tail, qty=100)
    assert r['kind'] == 'ext_pre' and r['left'] == 0 and r['px'] == 2.30         # 100주는 200주 거래로 다 팔림
    r = pathv(base + thin + tail, qty=1000, slip=0.01)                           # 1000주: 200주만 +15% 에, 나머지 800주는 2일째 15:40 만기
    assert r['left'] == 0 and r['kind'] == 'exp' and r['time'] == datetime(2026, 10, 21, 15, 40)
    f = {k: (px, q) for _, px, q, k in r['fills']}
    assert abs(f['ext_pre'][1] - 0.2) < 1e-9 and f['ext_pre'][0] == 2.30 and abs(f['exp'][1] - 0.8) < 1e-9
    assert abs(r['px'] - (0.2 * 2.30 + 0.8 * 2.00 * 0.99)) < 1e-9
    # 걸친 봉: 지정가 위 가격 폭만큼만 센다 (2.20~2.40 중 2.30 위 = 절반 → 1000주 중 500주)
    r = pathv(base + [(D1, '07:15', 2.20, 2.40, 2.20, 2.40, 1000)] + tail, qty=1000, slip=0.01)
    f = {k: q for _, px, q, k in r['fills']}
    assert abs(f['ext_pre'] - 0.5) < 1e-9


def test_gap_rule_only_on_0930_bar_and_remainder_rests_at_gap_price():
    base = flatv(D0, 2.00)
    # 09:30 봉 없이 09:47 에 첫 거래가 +10% → 봇은 09:30:30 에 +5%(2.10) 지정가를 걸어 둔 상태 → 2.10 에 체결(갭 규칙 아님)
    r = pathv(base + [(D1, '09:47', 2.20, 2.20, 2.20, 2.20, 500)] + flatv(D2, 2.0), ext=False)
    assert r['kind'] == 'tp' and r['px'] == 2.10
    # 09:30 시가가 +10% → 현재가 −1%(2.17) 에 바로 매도. 수량이 그 분의 거래량보다 많으면 남은 것은 2.17 에 걸린 채(2.10 아님)
    rows = base + [(D1, '09:30', 2.20, 2.20, 2.18, 2.18, 300), (D1, '09:31', 2.15, 2.15, 2.12, 2.12, 5000), (D1, '15:39', 2.12, 2.12, 2.12, 2.12, 100)] + flatv(D2, 2.05)
    r = pathv(rows, ext=False, qty=1000, slip=0.01)
    f = {k: (px, q) for _, px, q, k in r['fills']}
    assert f['gap'] == (2.17, 0.3) and abs(f['exp'][1] - 0.7) < 1e-9 and abs(f['exp'][0] - 2.05 * 0.99) < 1e-9   # 2.12~2.15 는 2.17 아래라 안 팔리고, 다음 날(2.05)은 목표 아래 → 만기
    r = pathv(rows, ext=False, qty=300)
    assert r['kind'] == 'gap' and r['left'] == 0


def test_entry_price_cross_vs_no_cross():
    # 종가 경매(16:00 봉)가 있으면 공식 종가, 없으면 마지막 거래가. need_cross=True 면 경매 없는 날은 안 사진 것으로
    sig = dict(date='2026-10-19', ticker='AAA', n=1, strategy='1', px1530=2.0, src='t')
    with_cross = S.Bars(mkv([(D0, '09:30', 2, 2, 2, 2, 100), (D0, '15:45', 2, 2, 2, 2, 100), (D0, '15:59', 2.02, 2.02, 2.02, 2.02, 100), (D0, '16:00', 2.05, 2.05, 2.05, 2.05, 900)]), D0)
    no_cross = S.Bars(mkv([(D0, '09:30', 2, 2, 2, 2, 100), (D0, '15:45', 2, 2, 2, 2, 100), (D0, '15:59', 2.02, 2.02, 2.02, 2.02, 100)]), D0)
    r = S.solo(sig, with_cross, {('AAA', D0): 2.04}, set())
    assert r['cross'] and r['entry'] == 2.04
    r = S.solo(sig, with_cross, {}, set())
    assert r['entry'] == 2.05                                                    # 공식 종가가 없으면 경매 체결가(16:00 봉의 첫 가격)
    r = S.solo(sig, no_cross, {('AAA', D0): 2.02}, set())
    assert not r['cross'] and r['entry'] == 2.02 and r['solo'] == 'filled'
    r = S.solo(sig, no_cross, {}, set(), need_cross=True)
    assert r['solo'] == 'unfilled'


def test_early_close_day_regular_session_ends_at_1300():
    # 2026-11-27(금) 13:00 폐장: 13:00 뒤의 거래는 장후 → +5% 지정가 체결로 보지 않는다
    d0, d1, d2 = date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30)
    rows = flat(d0, 2.0) + [(d1, '09:30', 2.0, 2.0, 2.0, 2.0), (d1, '14:00', 2.2, 2.2, 2.2, 2.2)] + flat(d2, 2.0)
    r = S.position_path(S.Bars(mk(rows), d0), d0, 2.0, early={'2026-11-27'}, ext=False, slip=0.01)
    assert r['kind'] == 'exp' and r['time'] == datetime(2026, 11, 30, 15, 40)


def test_partial_fill_cash_flows_into_account():
    # 100달러로 2.00 짜리를 삼(48주). 다음 날 장전에 10주만 +15% 에 팔리고, 나머지는 2일째 15:40 에 만기
    a = flatv(D0, 2.00) + [(D1, '07:00', 2.40, 2.40, 2.40, 2.40, 10)] + flatv(D1, 2.00) + flatv(D2, 2.00)
    sig = pd.DataFrame([('2026-10-19', 'AAA', 1, '1', 2.0, 't')], columns=['date', 'ticker', 'n', 'strategy', 'px1530', 'src'])
    T, E, s = S.simulate(sig, {('AAA', '2026-10-19'): S.Bars(mkv(a), D0)}, {}, set(), start_usd=100.0, fee=0.0, slip=0.0)
    r = T.iloc[0]
    assert r.qty == 48 and r.status == 'bought'
    want = 100 - 48 * 2.00 + 10 * 2.30 + 38 * 2.00
    assert abs(s['final_usd'] - want) < 1e-9
    e1 = E[E.date == '2026-10-20'].iloc[0]                                       # 화요일 저녁: 현금 4+23, 주식 38주
    assert abs(e1.cash_usd - 27.0) < 1e-9 and abs(e1.stock_usd - 76.0) < 1e-9 and e1.n_pos == 1


# ─── 한국 낮 주간거래(야간 거래소) +15% ──────────────────────────────────────
def test_daytime_session_window_summer_and_winter():
    tail = flat(D1, 2.0) + flat(D2, 2.0)
    base = flat(D0, 2.00)                                       # 2026-10-19(월) — 서머타임: 한국 10:04 = 뉴욕 전날 21:04
    assert path(base + [(D0, '20:30', 2.0, 2.5, 2.0, 2.5)] + tail)['kind'] == 'exp'      # 여름에는 한국투자 주간거래가 21:00 에 열림
    assert path(base + [(D0, '21:03', 2.0, 2.5, 2.0, 2.5)] + tail)['kind'] == 'exp'      # 주문은 한국 10:03:40 에 들어감
    r = path(base + [(D0, '21:04', 2.0, 2.31, 2.0, 2.0)] + tail)
    assert (r['kind'], r['px'], r['time']) == ('ext_day', 2.30, datetime(2026, 10, 19, 21, 4))
    r = path(base + [(D1, '02:10', 2.0, 2.31, 2.0, 2.0)] + tail)                         # 자정을 넘긴 뒤
    assert (r['kind'], r['time']) == ('ext_day', datetime(2026, 10, 20, 2, 10))
    assert path(base + [(D1, '04:00', 2.0, 2.5, 2.0, 2.5)] + tail)['kind'] == 'exp'      # 04:00 에 주간거래 끝, 장전 주문은 04:03 부터
    assert path(base + [(D0, '22:00', 2.0, 2.5, 2.0, 2.5)] + tail, ext=False)['kind'] == 'exp'
    w0, w1, w2 = date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 16)              # 겨울: 한국 10:04 = 뉴욕 전날 20:04
    wt = flat(w1, 2.0) + flat(w2, 2.0)
    assert path(flat(w0, 2.0) + [(w0, '20:03', 2.0, 2.5, 2.0, 2.5)] + wt, d0=w0)['kind'] == 'exp'
    assert path(flat(w0, 2.0) + [(w0, '20:04', 2.0, 2.5, 2.0, 2.5)] + wt, d0=w0)['kind'] == 'ext_day'


def test_daytime_session_only_before_us_trading_days():
    # 금요일에 산 것: 금요일 밤(한국 토요일)에는 주문이 없고, 일요일 밤(한국 월요일)에 걸린다
    f0, sun, m1, t2 = date(2026, 10, 23), date(2026, 10, 25), date(2026, 10, 26), date(2026, 10, 27)
    tail = flat(m1, 2.0) + flat(t2, 2.0)
    assert path(flat(f0, 2.0) + [(f0, '22:00', 2.0, 2.5, 2.0, 2.5)] + tail, d0=f0)['kind'] == 'exp'
    r = path(flat(f0, 2.0) + [(sun, '22:00', 2.0, 2.5, 2.0, 2.5)] + tail, d0=f0)
    assert (r['kind'], r['time']) == ('ext_day', datetime(2026, 10, 25, 22, 0))
    # 추수감사절(목 휴장) 전날 수요일에 산 것: 수요일 밤(한국 목요일 = 미국 휴장일)에는 주문이 없고, 목요일 밤(한국 금요일)에 걸린다
    w0, thu, fri, mon = date(2026, 11, 25), date(2026, 11, 26), date(2026, 11, 27), date(2026, 11, 30)
    tail = [(fri, '09:30', 2.0, 2.0, 2.0, 2.0), (fri, '12:59', 2.0, 2.0, 2.0, 2.0)] + flat(mon, 2.0)
    assert path(flat(w0, 2.0) + [(w0, '22:00', 2.0, 2.5, 2.0, 2.5)] + tail, d0=w0, early={'2026-11-27'})['kind'] == 'exp'
    r = path(flat(w0, 2.0) + [(thu, '22:00', 2.0, 2.5, 2.0, 2.5)] + tail, d0=w0, early={'2026-11-27'})
    assert (r['kind'], r['time']) == ('ext_day', datetime(2026, 11, 26, 22, 0))


def test_overnight_minutes_come_from_overnight_venue_only():
    M = pd.DataFrame([dict(t=datetime(2026, 12, 14, 21, 0), o=2, h=2, l=2, c=2, v=100, sym='AAA', sd='2026-12-14'),       # 통합 시세의 야간 봉 → 버림(다른 거래소 섞임)
                      dict(t=datetime(2026, 12, 14, 15, 59), o=2, h=2, l=2, c=2, v=100, sym='AAA', sd='2026-12-14'),
                      dict(t=datetime(2026, 12, 15, 4, 0), o=2, h=2, l=2, c=2, v=100, sym='AAA', sd='2026-12-14')])       # 04:00 은 장전 → 남김
    B = pd.DataFrame([dict(t=datetime(2026, 12, 14, 22, 0), o=3, h=3, l=3, c=3, v=50, sym='AAA', sd='2026-12-14'),
                      dict(t=datetime(2026, 12, 14, 10, 0), o=9, h=9, l=9, c=9, v=50, sym='AAA', sd='2026-12-14')])      # 야간 시간대가 아님 → 버림
    X = S.merge_overnight(M, B).sort_values('t')
    assert list(X['t'].dt.strftime('%d %H:%M')) == ['14 15:59', '14 22:00', '15 04:00'] and list(X['h']) == [2, 3, 2]
    assert len(S.merge_overnight(M, None)) == 2                                  # 야간 거래소 자료가 없으면 야간 봉은 아예 없음


# ─── 매수가 = 종가 경매 체결가(틱 기록) · 실제 주문 한도 ──────────────────────
def _prints_csv(tmp_path, rows):
    p = tmp_path / 'close_prints.csv'
    pd.DataFrame(rows, columns=S.PRINT_COLS).to_csv(p, index=False)
    return str(p)


def test_close_print_pick(tmp_path):
    p = _prints_csv(tmp_path, [
        # 실제 사례(IPXG 2026-12-01): Arca 의 'M'은 마지막 큰 체결가(7.22), 상장 거래소 경매 체결은 25주 7.13 → 7.13
        ('2026-12-01', 'IPXG', '16:00:00.130', '7.22', '350', '@M', 'P'), ('2026-12-01', 'IPXG', '16:00:00.291', '7.13', '25', '@6I', 'Q'), ('2026-12-01', 'IPXG', '16:00:00.291', '7.13', '25', '@M', 'Q'),
        # 경매 체결이 둘(다른 거래소의 작은 것 + 상장 거래소의 큰 것) → 상장 거래소 것
        ('2026-07-30', 'CVLG', '16:00:00.536', '36.83', '150', ' 6X', 'T'), ('2026-07-30', 'CVLG', '16:00:03.073', '36.85', '55418', ' 6', 'N'),
        # 경매가 없던 날: 상장 거래소의 공식 종가('M')만 — Arca·다른 거래소 것은 쓰지 않는다
        ('2026-06-05', 'SORA', '16:00:00.131', '2.41', '215', '@M', 'P'), ('2026-06-05', 'SORA', '16:00:00.659', '2.29', '1', '@M', 'Q'),
        ('2026-01-02', 'NONE', '', '', '', '', '')])                      # 기록 없음(빈 줄) → 결과에 없음
    P = S.load_close_prints(p)
    assert P[('IPXG', '2026-12-01')] == (7.13, '6', 25)
    assert P[('CVLG', '2026-07-30')] == (36.85, '6', 55418)
    assert P[('SORA', '2026-06-05')] == (2.29, 'M', 1)
    assert ('NONE', '2026-01-02') not in P


def test_solo_uses_auction_print_and_real_limit():
    sig = dict(date='2026-10-19', ticker='AAA', n=1, strategy='1', px1530=2.0, src='t')
    bars = S.Bars(mkv([(D0, '09:30', 2, 2, 2, 2, 100), (D0, '15:45', 2, 2, 2, 2, 100), (D0, '15:59', 2.10, 2.10, 2.10, 2.10, 100)]), D0)   # 16:00 봉 없음, 마지막 거래 2.10
    try:
        S.PRINTS[('AAA', '2026-10-19')] = (2.03, '6', 25)               # 작은 경매 체결(1분 기록에 안 잡힘)
        r = S.solo(sig, bars, {}, set())
        assert r['solo'] == 'filled' and r['entry'] == 2.03 and r['cross'] and r['cross_sz'] == 25 and r['limit'] == 2.06
        assert S.solo(sig, bars, {}, set(), need_cross=True)['solo'] == 'unfilled'      # 100주 미만 경매 → 큰 주문은 못 산 것으로 보는 가정
        S.PRINTS[('AAA', '2026-10-19')] = (2.07, '6', 500)              # 종가가 추정 한도(2.06)보다 높음 → 안 사짐
        assert S.solo(sig, bars, {}, set())['solo'] == 'unfilled'
        S.REAL_LIMIT[('AAA', '2026-10-19')] = 2.08                      # 실제로 낸 주문의 한도가 2.08 이었다면 사진 것
        r = S.solo(sig, bars, {}, set())
        assert r['solo'] == 'filled' and r['entry'] == 2.07 and r['limit'] == 2.08
        S.PRINTS[('AAA', '2026-10-19')] = (2.00, 'M', 10)               # 경매가 없던 날: 공식 종가에 산 것으로(가정) — need_cross 면 못 산 것
        r = S.solo(sig, bars, {}, set())
        assert r['solo'] == 'filled' and r['entry'] == 2.00 and not r['cross']
        assert S.solo(sig, bars, {}, set(), need_cross=True)['solo'] == 'unfilled'
    finally:
        S.PRINTS.clear(); S.REAL_LIMIT.clear()


def test_real_limits_loader(tmp_path):
    import json
    t = tmp_path / 'lt.csv'; f = tmp_path / 'facts.json'
    pd.DataFrame([dict(order_date='2026-11-18', symbol='SGLD', limit_px='2.53', status='unfilled'), dict(order_date='2026-12-15', symbol='SONM', limit_px='', status='closed')]).to_csv(t, index=False)
    json.dump({'2026-12-15|SONM': dict(buy=[dict(cap=1.33, px=1.31, qty=11)])}, open(f, 'w'))
    L = S.load_real_limits(str(f), str(t))
    assert L == {('SGLD', '2026-11-18'): 2.53, ('SONM', '2026-12-15'): 1.33}


def test_fidelity_counts(tmp_path):
    import json
    # 실제 거래 둘: A 는 다음 날 목표가(2.10)에 익절, B 는 목표가 위 거래가 한 번 있었지만(1분 기록) 실제로는 만기까지 감
    f = tmp_path / 'facts.json'; t = tmp_path / 'lt.csv'
    json.dump({'2026-10-19|AAA': dict(buy=[dict(cap=2.06, px=2.0, qty=1)], buy_px=2.0, closed=True, kind='익절 +5%', ret_pct=5.0,
                                      sell=[dict(et='2026-10-20 09:30', px=2.10, kind='익절 +5%', qty=1)]),
               '2026-10-19|BBB': dict(buy=[dict(cap=2.06, px=2.0, qty=1)], buy_px=2.0, closed=True, kind='만기', ret_pct=-5.0,
                                      sell=[dict(et='2026-10-21 15:40', px=1.90, kind='만기', qty=1)])}, open(f, 'w'))
    pd.DataFrame([dict(order_date='2026-10-19', symbol='AAA', limit_px='', status='closed'), dict(order_date='2026-10-19', symbol='BBB', limit_px='', status='closed'),
                  dict(order_date='2026-10-19', symbol='CCC', limit_px='2.06', status='unfilled')]).to_csv(t, index=False)
    a = S.Bars(mkv([(D0, '15:45', 2, 2, 2, 2, 100), (D1, '09:30', 2, 2, 2, 2, 100), (D1, '10:00', 2.05, 2.12, 2.05, 2.11, 500)]), D0)
    b = S.Bars(mkv([(D0, '15:45', 2, 2, 2, 2, 100), (D1, '09:30', 2, 2, 2, 2, 100), (D1, '09:56', 2.2, 2.2, 2.2, 2.2, 1000), (D2, '15:39', 1.9, 1.9, 1.9, 1.9, 100)]), D0)
    try:
        S.PRINTS.update({('AAA', '2026-10-19'): (2.0, '6', 300), ('BBB', '2026-10-19'): (2.0, '6', 300), ('CCC', '2026-10-19'): (2.10, '6', 300)})
        S.REAL_LIMIT.update(S.load_real_limits(str(f), str(t)))
        r = S.fidelity({('AAA', '2026-10-19'): a, ('BBB', '2026-10-19'): b}, str(f), str(t))
    finally:
        S.PRINTS.clear(); S.REAL_LIMIT.clear()
    assert (r['buy_n'], r['buy_px_ok']) == (2, 2)
    assert (r['order_n'], r['order_fill_ok']) == (3, 3)                # 체결 2 + 미체결 1(종가 2.10 > 한도 2.06) 모두 설명됨
    assert (r['tp_n'], r['tp_ok']) == (1, 1)
    assert r['other_n'] == 1 and len(r['tp_miss']) == 1 and r['tp_miss'][0]['key'] == '2026-10-19|BBB' and r['tp_miss'][0]['when'] == '2026-10-20 09:56'
