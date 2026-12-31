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
    import streamlit as st
    st.cache_data.clear()                                  # 앱의 데이터 캐시(60초)가 다른 폴더로 그린 화면과 섞이지 않게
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
    kt, fx = bal.get('krw_total'), bal.get('usdkrw')
    if kt and fx and abs(kt / fx - stock - cash) > max(0.5, 0.002 * kt / fx):      # 결제 전 거래가 있는 날: 예수금에는 이미 쓴 돈이 남아 있다 → 한국투자 총자산 기준
        cash = round(kt / fx - stock, 2)
    gross = sells - (buys - open_cost); cost = float(rz.cost.sum()); fee = buys * 0.0025
    net = gross - cost - fee + (stock - open_cost)
    # 대조 요약(체결 내역 기준)보다 새로운 매매가 봇 기록에 있나 — 있으면 계좌 칸은 봇의 마지막 기록으로 그려진다(test_account_card_follows_bot_record_when_newer 가 검사)
    lt = pd.read_csv(os.path.join(ROOT, 'data/live_trades.csv'), dtype=str, keep_default_na=False)
    new_open = [r.symbol for r in lt.itertuples() if r.status == 'holding' and not (F.get(f'{r.order_date}|{r.symbol}') and not F[f'{r.order_date}|{r.symbol}'].get('closed'))]
    new_closed = [r.symbol for r in lt.itertuples() if r.status == 'closed' and not (F.get(f'{r.order_date}|{r.symbol}') or {}).get('closed')]
    return dict(fl=fl, F=F, bal=bal, cash=cash, stock=stock, total=cash + stock, gross=gross, cost=cost, fee=fee, net=net, principal=cash + stock - net,
                new_open=new_open, new_closed=new_closed)


def test_account_card_equals_broker_records(raw):
    if raw['new_open'] or raw['new_closed']:
        pytest.skip(f'대조 요약 뒤에 사고판 것이 있음({raw["new_open"] + raw["new_closed"]}) — 계좌 칸은 봇 기록 기준')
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
    if raw['new_closed']:
        pytest.skip(f'대조 요약 뒤에 끝난 거래가 있음({raw["new_closed"]})')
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
    if raw['new_closed']:
        pytest.skip(f'대조 요약 뒤에 끝난 거래가 있음({raw["new_closed"]})')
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


# ─── 대조 요약보다 봇 기록이 새로울 때: 계좌 칸과 보유 종목 칸이 같은 값을 보여야 한다 ───────
# 2026-12-31 실제로 있었던 일: HOST 를 산 뒤에도 계좌 칸이 전날 요약(주식 $0 · 현금 전부)으로 남아 "1종목이 들어 있다면서 주식은 0" 이 됐다.
def _copy_data(tmp_path):
    import shutil, glob
    os.makedirs(tmp_path / 'data' / 'ohlcv')
    for f in glob.glob(os.path.join(ROOT, 'data', '*.*')):
        if f.endswith(('.csv', '.json', '.txt')):
            shutil.copy(f, tmp_path / 'data')
    u = os.path.join(ROOT, 'data', 'ohlcv', 'universe.csv')
    if os.path.exists(u):
        shutil.copy(u, tmp_path / 'data' / 'ohlcv')


def test_account_card_follows_bot_record_when_newer(tmp_path):
    _copy_data(tmp_path)
    lt = pd.read_csv(tmp_path / 'data/live_trades.csv', dtype=str, keep_default_na=False)
    lt = lt[~lt['status'].isin(['holding', 'ordered'])]                       # 지금 저장소 상태와 무관하게: 보유 없음에서 시작
    new = {c: '' for c in lt.columns}
    new.update(order_date='2030-01-02', symbol='TESTX', status='holding', buy_date='2030-01-02', buy_px='2.0000', qty='10', buy_usd='20.00', value_usd='21.00', pnl_usd='1.00', cur_pct='5.00', updated='2030-01-02')
    pd.concat([lt, pd.DataFrame([new])], ignore_index=True).to_csv(tmp_path / 'data/live_trades.csv', index=False)
    ac = pd.read_csv(tmp_path / 'data/live_account.csv', dtype=str, keep_default_na=False)
    row = {c: '' for c in ac.columns}; row.update(date='2030-01-02', equity_usd='26.00', cash_usd='5.00', stock_usd='21.00', usdkrw='1300.00', krw_total='33800')
    pd.concat([ac, pd.DataFrame([row])], ignore_index=True).to_csv(tmp_path / 'data/live_account.csv', index=False)
    open(tmp_path / 'data/live_updated.txt', 'w').write('2030-01-03 10:00')
    F = json.load(open(tmp_path / 'data/live_trade_facts.json')); F = {k: v for k, v in F.items() if v.get('closed')}      # 대조 요약에는 새 매수가 아직 없다
    json.dump(F, open(tmp_path / 'data/live_trade_facts.json', 'w'), ensure_ascii=False)
    S = json.load(open(tmp_path / 'data/live_summary.json')); S.update(usd_stock=0.0, n_open=0); json.dump(S, open(tmp_path / 'data/live_summary.json', 'w'))
    import streamlit as st
    st.cache_data.clear()
    cwd = os.getcwd(); os.chdir(tmp_path)
    try:
        at = AppTest.from_file(os.path.join(ROOT, 'core', 'app.py'), default_timeout=120); at.session_state['view'] = '오늘'; at.run()
        assert not at.exception, [str(e.value)[:300] for e in at.exception]
        t = re.sub(r'\s+', ' ', '\n'.join(re.sub(r'<[^>]+>', ' ', m.value) for m in at.markdown))
    finally:
        os.chdir(cwd); st.cache_data.clear()
    assert '봇의 마지막 기록' in t
    assert '주식 $21.00' in t and '주식 $0.00' not in t                       # 계좌 칸의 주식 = 보유 종목 칸의 평가 금액
    assert 'TESTX · 10주 $21.00' in t
    m = re.search(r'현금 \$([\d.]+)', t); cash = float(m.group(1))
    assert 5.00 <= cash <= 5.05                                               # 주문가능금액 $5.00 을 예수금 기준으로(+0.55% 안팎)
    assert f'${21 + cash:,.2f}' in t                                          # 합계 = 주식 + 현금
    assert re.search(r'지금 계좌의 8\d%가 주식 1종목에 들어가 있어요', t)
    assert '계좌 확인(한국투자) 1/3 10:00' in t                               # 머리말의 확인 시각도 봇 기록 시각


def test_account_stock_always_equals_holdings_shown(tmp_path):
    """대조 요약에 같은 보유 종목이 있어도, 그 뒤에 봇이 시세를 다시 읽었으면 계좌 칸의 '주식'은 보유 종목 칸의 평가 금액과 같아야 한다."""
    _copy_data(tmp_path)
    lt = pd.read_csv(tmp_path / 'data/live_trades.csv', dtype=str, keep_default_na=False)
    lt = lt[~lt['status'].isin(['holding', 'ordered'])]
    new = {c: '' for c in lt.columns}
    new.update(order_date='2030-01-02', symbol='TESTX', status='holding', buy_date='2030-01-02', buy_px='2.0000', qty='10', buy_usd='20.00', value_usd='21.00', pnl_usd='1.00', cur_pct='5.00', updated='2030-01-02')
    pd.concat([lt, pd.DataFrame([new])], ignore_index=True).to_csv(tmp_path / 'data/live_trades.csv', index=False)
    F = json.load(open(tmp_path / 'data/live_trade_facts.json')); F = {k: v for k, v in F.items() if v.get('closed')}
    F['2030-01-02|TESTX'] = dict(order_date='2030-01-02', symbol='TESTX', qty=10, buy_px=2.0, buy_amt=20.0, buy_fee=0.05, closed=False, sell=[], sold=0, sell_amt=0.0, sell_cost=0.0,
                                 buy=[dict(kr='2030-01-03 05:46', et='2030-01-02 15:46', qty=10, px=2.0, cap=2.06, media='OpenAPI')])
    json.dump(F, open(tmp_path / 'data/live_trade_facts.json', 'w'), ensure_ascii=False)
    S = json.load(open(tmp_path / 'data/live_summary.json'))
    S.update(usd_total=25.0, usd_cash=5.0, usd_stock=20.0, n_open=1, unrealized=0.0, net_pnl=3.0, principal=22.0, krw_total=32500.0, usdkrw=1300.0, checked_kst='2030-01-03 06:30')
    json.dump(S, open(tmp_path / 'data/live_summary.json', 'w'))
    B = json.load(open(tmp_path / 'data/live_balance.json')); B.update(checked_kst='2030-01-03 06:30', holdings=[dict(symbol='TESTX', qty=10, avg=2.0, price=2.0)], usd_stock=20.0, usd_cash=5.0)
    json.dump(B, open(tmp_path / 'data/live_balance.json', 'w'))
    import streamlit as st

    def draw(stamp):
        open(tmp_path / 'data/live_updated.txt', 'w').write(stamp)
        st.cache_data.clear(); cwd = os.getcwd(); os.chdir(tmp_path)
        try:
            at = AppTest.from_file(os.path.join(ROOT, 'core', 'app.py'), default_timeout=120); at.session_state['view'] = '오늘'; at.run()
            assert not at.exception, [str(e.value)[:300] for e in at.exception]
            return re.sub(r'\s+', ' ', '\n'.join(re.sub(r'<[^>]+>', ' ', m.value) for m in at.markdown))
        finally:
            os.chdir(cwd); st.cache_data.clear()
    t = draw('2030-01-03 06:30')                                   # 대조가 봇 기록만큼 새로움 → 한국투자 잔고 값 그대로
    assert '한국투자 값 그대로' in t and '$25.00' in t and '주식 $20.00' in t and 'TESTX · 10주 $20.00' in t and '32,500원' in t
    t = draw('2030-01-03 10:00')                                   # 그 뒤 봇이 시세를 다시 읽음(주가 2.10) → 주식·합계·번 돈이 같이 움직임
    assert '주식 시세는 1/3 10:00' in t and '주식 $21.00' in t and 'TESTX · 10주 $21.00' in t and '$26.00' in t and '현금 $5.00' in t
    assert '+$4.00' in t                                           # 번 돈 3.00 + 시세 변화 1.00
