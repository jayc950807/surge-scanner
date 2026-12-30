#!/usr/bin/env python3
"""앱 화면에 실제로 찍히는 숫자가 원본 기록(한국투자 체결 내역·잔고·기간 손익 파일)에서 다시 계산한 값과 같은지 — 저장소의 data/ 로 화면을 그려서 확인한다.
체결 내역 파일이 없으면(새 저장소) 건너뛴다. 네트워크 없음."""
import os, re, sys, json
import pytest
import pandas as pd

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(ROOT, 'core'))
pytest.importorskip('streamlit')
from streamlit.testing.v1 import AppTest

NEED = ['data/live_fills.csv', 'data/live_realized.csv', 'data/live_balance.json', 'data/live_trade_facts.json', 'data/live_summary.json', 'data/sim_realistic.json']
pytestmark = pytest.mark.skipif(not all(os.path.exists(os.path.join(ROOT, f)) for f in NEED), reason='실제 계좌 기록 파일이 없음')


def screen(view, sub=None):
    cwd = os.getcwd(); os.chdir(ROOT)
    try:
        at = AppTest.from_file(os.path.join(ROOT, 'core', 'app.py'), default_timeout=120)
        at.session_state['view'] = view
        if sub:
            at.session_state['perf_sub'] = sub
        at.run()
        assert not at.exception, [str(e.value)[:300] for e in at.exception]
        txt = '\n'.join(re.sub(r'<[^>]+>', ' ', m.value) for m in at.markdown)
        return re.sub(r'\s+', ' ', txt)
    finally:
        os.chdir(cwd)


def usd(x):
    return f'+${x:,.2f}' if x > 0 else (f'−${-x:,.2f}' if x < 0 else '$0.00')


@pytest.fixture(scope='module')
def raw():
    """원본에서 직접 다시 계산(앱·live_facts 의 요약값을 쓰지 않는다)"""
    fl = pd.read_csv(os.path.join(ROOT, 'data/live_fills.csv')); rz = pd.read_csv(os.path.join(ROOT, 'data/live_realized.csv'))
    bal = json.load(open(os.path.join(ROOT, 'data/live_balance.json'))); F = json.load(open(os.path.join(ROOT, 'data/live_trade_facts.json')))
    buys = float((fl[fl.side == 'buy'].qty * fl[fl.side == 'buy'].price).sum()); sells = float((fl[fl.side == 'sell'].qty * fl[fl.side == 'sell'].price).sum())
    open_cost = sum(h['qty'] * h['avg'] for h in bal.get('holdings', []))
    cash = float(bal['usd_cash']); stock = float(bal.get('usd_stock') or 0)
    gross = sells - (buys - open_cost); cost = float(rz.cost.sum()); fee = buys * 0.0025
    net = gross - cost - fee + (stock - open_cost)
    return dict(fl=fl, F=F, bal=bal, cash=cash, stock=stock, total=cash + stock, gross=gross, cost=cost, fee=fee, net=net, principal=cash + stock - net)


def test_account_card_equals_broker_records(raw):
    for view, sub in (('오늘', None), ('현황', '실제 매매')):
        t = screen(view, sub)
        assert f'${raw["total"]:,.2f}' in t and f'{raw["bal"]["krw_total"]:,.0f}원' in t
        assert f'넣은 돈 ${raw["principal"]:,.2f}' in t
        assert f'{usd(round(raw["net"], 2))} ({raw["net"] / raw["principal"] * 100:+.1f}%)' in t
    assert f'판 돈 − 산 돈 {usd(round(raw["gross"], 2))}' in t                                   # 현황: 손익을 나눠 보여 주는 줄
    assert f'{usd(-round(round(raw["cost"], 2) + round(raw["fee"], 2), 2))}' in t
    assert abs(round(raw['gross'], 2) - round(raw['cost'], 2) - round(raw['fee'], 2) - round(raw['net'], 2)) < 0.011      # 화면의 세 줄이 서로 맞아떨어짐
    # 한국투자가 직접 계산한 값과도 같아야 한다
    tot = json.load(open(os.path.join(ROOT, 'data/live_realized.json')))
    if not raw['bal'].get('holdings'):
        assert abs(float(tot['excc_dfrm_amt']) - raw['gross']) < 0.005 and abs(float(tot['smtl_fee1']) - raw['cost']) < 0.005


def test_summaries_add_up(raw):
    import live_view as V
    t = screen('현황', '실제 매매')
    closed = [v for v in raw['F'].values() if v.get('closed')]
    ex = lambda v: sum(s['qty'] * s['px'] for s in v['sell']) - sum(b['qty'] * b['px'] for b in v['buy'])
    assert f'전체 {len(closed)}건 · 이익 {sum(1 for v in closed if ex(v) > 0)}건 {usd(round(sum(ex(v) for v in closed), 2))}' in t
    groups = {}
    for v in closed:
        groups.setdefault(V.group_of(v['kind']), []).append(ex(v))
    assert sum(len(x) for x in groups.values()) == len(closed)
    for g, xs in groups.items():
        m = re.search(re.escape(g) + r'(?: \([^)]*\))? (\d+)건 · 이익 (\d+)건 ([+−]\$[\d,.]+)', t)
        assert m, g
        assert int(m.group(1)) == len(xs) and int(m.group(2)) == sum(1 for x in xs if x > 0) and m.group(3) == usd(round(sum(xs), 2)), (g, m.groups())
    # 신호 종류별: 한 거래는 한 곳에만 → 건수의 합이 전체
    ns = [int(x) for x in re.findall(r'(?:1\. 급락반등만|2\. 과매도만|둘 다|전략 기록 없음) (\d+)건', t)]
    assert sum(ns) == len(closed)


def test_trade_list_rows_match_fills(raw):
    t = screen('현황', '실제 매매')
    closed = sorted([v for v in raw['F'].values() if v.get('closed')], key=lambda v: max(s['kr'] for s in v['sell']), reverse=True)[:10]
    for v in closed:                                       # 화면의 최근 10줄: 수량·손익이 체결 내역 그대로
        g = sum(s['qty'] * s['px'] for s in v['sell']) - sum(b['qty'] * b['px'] for b in v['buy'])
        assert f'{v["symbol"]} · {v["qty"]}주' in t and usd(round(g, 2)) in t, v['symbol']
    # 체결 내역의 매수·매도 수량이 거래 기록과 같다(빠진 체결 없음)
    fl = raw['fl']
    assert int(fl[fl.side == 'buy'].qty.sum()) == sum(v['qty'] for v in raw['F'].values())
    assert int(fl[fl.side == 'sell'].qty.sum()) == sum(v['sold'] for v in raw['F'].values())


def test_simulation_screen_consistent():
    J = json.load(open(os.path.join(ROOT, 'data/sim_realistic.json'))); T = pd.read_csv(os.path.join(ROOT, 'data/sim_realistic.csv')); E = pd.read_csv(os.path.join(ROOT, 'data/sim_equity.csv'))
    t = screen('현황', '시뮬레이션')
    assert f'{J["final_krw"]:,.0f}원' in t
    assert abs(float(E['equity_krw'].iloc[-1]) - J['final_krw']) < 1.5                                   # 그래프의 마지막 값 = 결과 금액
    assert J['n_signals'] == len(T) == J['n_bought'] + J['n_unfilled'] + J['n_skipped'] + J['n_no_data']
    assert sum(J['exits'].values()) == J['n_done'] and J['n_done'] + J['n_holding'] == J['n_bought']
    assert f'신호 {J["n_signals"]}건 = 산 것 {J["n_bought"]} + 종가가 한도보다 높아 안 사진 것 {J["n_unfilled"]} + 건너뛴 것 {J["n_skipped"]}' in t
    fd = J.get('fidelity')
    if fd:                                                 # 실제 계좌와 맞춰 본 줄: 매수가·체결 여부는 전부 맞아야 한다(다르면 시뮬레이션의 가정이 틀린 것)
        assert fd['buy_px_ok'] == fd['buy_n'] and fd['order_fill_ok'] == fd['order_n'] and fd['tp_ok'] == fd['tp_n'], fd
        assert f'{fd["buy_px_ok"]} / {fd["buy_n"]}건 같음' in t and f'{len(fd["tp_miss"])} / {fd["other_n"]}건' in t


def test_record_screen_one_row_per_signal():
    T = pd.read_csv(os.path.join(ROOT, 'data/sim_realistic.csv'))
    t = screen('기록')
    assert f'{len(T)}건 중 20건' in t
    assert not T.duplicated(['signal_date', 'ticker']).any()
