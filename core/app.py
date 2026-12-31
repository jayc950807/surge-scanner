#!/usr/bin/env python3
"""
Surge Scanner 대시보드 — 세 화면 (표시 전용: 주문·탐지 코드는 여기 없다)
- 오늘: 지금 계좌(한국투자 값 그대로) · 보유 종목 · 다음 일정(한국 시간) · 오늘 신호 · 최근 봇이 한 일 · 문제 알림
- 현황: 실제 매매(체결 내역 기준 손익·수수료·기록·자세히 보기) / 시뮬레이션(지금 봇 규칙 그대로 — core/sim_realistic.py 결과)
- 기록: 신호별 결과(지금 규칙으로 따라간 값 + 실제로 산 결과) · 최근 신호 · 규칙
숫자의 원본: data/live_*.json·csv (core/live_facts.py 가 한국투자에서 조회만 해서 저장), data/sim_*.csv·json, data/signal_*.csv
실행: streamlit run app.py
"""
import os, json, glob, time
from datetime import datetime, timedelta, timezone

import pandas as pd
import numpy as np
import streamlit as st
import altair as alt

import live_view as V

try:
    from shared_config import STRATEGY_CONFIG, STRATEGY_NAMES, ACTIVE_STRATEGIES, COST_PCT, KST, is_us_dst
except Exception:  # 단독 실행 대비
    KST = timezone(timedelta(hours=9))
    ACTIVE_STRATEGIES = ['1', '3']; COST_PCT = 1.0
    STRATEGY_CONFIG = {s: {'tp_pct': 0.05, 'sl_pct': -0.20, 'max_hold': 2} for s in ACTIVE_STRATEGIES}
    STRATEGY_NAMES = {'1': '1. 급락반등', '3': '2. 과매도'}
    def is_us_dst(d):
        return 3 < d.month < 11 or (d.month == 3 and d.day >= 8 + (6 - datetime(d.year, 3, 1).weekday()) % 7) or (d.month == 11 and d.day < 1 + (6 - datetime(d.year, 11, 1).weekday()) % 7)

st.set_page_config(page_title="Surge Scanner", page_icon="📈", layout="wide", initial_sidebar_state="collapsed")

# ─── 색 (dataviz 기준 팔레트: 어두운 바탕용) ─────────────────────────────────
C = dict(bg="#141413", surface="#1f1f1d", line="#2e2e2b", text="#f0efec", sub="#c3c2b7", muted="#8a897f",
         blue="#3987e5", good="#0ca30c", warn="#fab219", bad="#d03b3b", red="#e66767")
STRAT_SHORT = {'1': '1.', '3': '2.'}
STRAT_KR = {'1': '급락반등', '3': '과매도'}
METHOD_V6 = 'v6_close_entry'

st.markdown(f"""
<style>
:root {{ color-scheme: dark; }}
header[data-testid="stHeader"] {{ background:transparent; height:0; }}
#MainMenu, footer, .stDeployButton, .stAppDeployButton, [data-testid="stAppDeployButton"], [data-testid="stToolbar"] {{ display:none; }}
.grid {{ display:grid; gap:10px; grid-template-columns:repeat(auto-fill, minmax(min(100%, 300px), 1fr)); }}
.grid2 {{ display:grid; gap:8px; grid-template-columns:1fr 1fr; }}
.kpi.hero {{ grid-column:1 / -1; }}
.row {{ display:flex; justify-content:space-between; align-items:center; gap:8px; }}
.chips {{ display:flex; flex-wrap:wrap; gap:6px 12px; color:{C['sub']}; font-size:12px; margin-top:8px; }}
.chips b {{ color:{C['text']}; font-weight:600; }}
@media (max-width:640px) {{
  .block-container {{ padding-left:0.9rem; padding-right:0.9rem; padding-top:1.0rem; }}
  .ss-h1 {{ font-size:14px; }}
  .kpi {{ padding:12px 13px; min-height:0; }}
  .kpi .v {{ font-size:14px; }}
  .kpi.hero .v {{ font-size:14px; }}
  .ss-sec {{ margin:18px 0 8px; }}
}}
.stApp {{ background:{C['bg']}; color:{C['text']}; }}
.stApp, .stApp p, .stApp li, .stApp label, .stMarkdown, div[data-testid="stMarkdownContainer"] {{ font-size:12px; letter-spacing:normal; }}
.stApp button p, .stApp button div {{ font-size:12px !important; }}
div[data-testid="stExpander"] summary p {{ font-size:12px !important; }}
.block-container {{ padding-top:2.0rem; padding-bottom:3rem; max-width:1180px; }}
h1,h2,h3 {{ color:{C['text']} !important; letter-spacing:-0.01em; }}
.ss-h1 {{ font-size:14px; font-weight:700; margin:0; }}
.ss-sub {{ color:{C['sub']}; font-size:12px; margin-top:2px; }}
.ss-sec {{ font-size:14px; font-weight:700; margin:22px 0 10px; display:flex; align-items:baseline; gap:10px; }}
.ss-sec small {{ color:{C['muted']}; font-weight:400; font-size:12px; }}
.kpi {{ background:{C['surface']}; border:1px solid {C['line']}; border-radius:12px; padding:14px 16px; min-height:92px; }}
.kpi .l {{ color:{C['sub']}; font-size:12px; }}
.kpi .v {{ font-size:14px; font-weight:700; font-variant-numeric:tabular-nums; margin-top:2px; }}
.kpi .d {{ color:{C['muted']}; font-size:10px; margin-top:2px; }}
.card {{ background:{C['surface']}; border:1px solid {C['line']}; border-radius:12px; padding:14px 16px; margin-bottom:10px; }}
.card.act {{ border-color:{C['blue']}88; }}
.card.sell {{ border-color:{C['warn']}88; }}
.tk {{ font-size:14px; font-weight:700; letter-spacing:0.02em; }}
.badge {{ display:inline-block; white-space:nowrap; padding:2px 8px; border-radius:999px; font-size:10px; font-weight:600; border:1px solid {C['line']}; color:{C['sub']}; margin-right:4px; vertical-align:middle; }}
.b1 {{ border-color:{C['blue']}66; color:{C['blue']}; }}
.b3 {{ border-color:{C['warn']}66; color:{C['warn']}; }}
.pill {{ display:inline-block; padding:3px 10px; border-radius:6px; font-weight:700; font-size:12px; }}
.win {{ background:{C['good']}22; color:#5fd35f; }}
.loss {{ background:{C['bad']}22; color:{C['red']}; }}
.exp {{ background:{C['warn']}22; color:{C['warn']}; }}
.open {{ background:{C['blue']}22; color:{C['blue']}; }}
.bar {{ position:relative; height:10px; background:{C['line']}; border-radius:5px; margin:8px 0 4px; }}
.bar .z {{ position:absolute; left:66.7%; top:-3px; width:2px; height:16px; background:{C['sub']}; }}
.bar .f {{ position:absolute; top:0; height:10px; border-radius:5px; }}
.bar .m {{ position:absolute; top:-3px; width:4px; height:16px; border-radius:2px; background:{C['text']}; }}
.note {{ background:{C['surface']}; border-left:4px solid {C['warn']}; padding:10px 14px; border-radius:6px; color:{C['sub']}; font-size:12px; }}
.todo {{ background:{C['surface']}; border-left:4px solid {C['blue']}; padding:10px 14px; border-radius:6px; color:{C['text']}; font-size:12px; line-height:1.55; }}
.todo b {{ color:{C['text']}; }}
.muted {{ color:{C['muted']}; font-size:12px; }}
.tt {{ width:100%; border-collapse:collapse; margin-top:8px; font-size:12px; }}
.tt th {{ color:{C['muted']}; font-weight:500; font-size:10px; text-align:right; padding:2px 0 4px; }}
.tt th:first-child, .tt td:first-child {{ text-align:left; color:{C['sub']}; width:22%; }}
.tt td {{ text-align:right; padding:5px 0; border-top:1px solid {C['line']}; font-variant-numeric:tabular-nums; }}
.tt td small {{ display:block; color:{C['muted']}; font-size:10px; }}
.tt, .tt tr, .tt th, .tt td {{ border-left:none !important; border-right:none !important; border-bottom:none !important; background:transparent !important; }}
.tt th {{ border-top:none !important; }}
.tfoot {{ display:flex; justify-content:space-between; align-items:baseline; margin-top:8px; padding-top:8px; border-top:1px solid {C['line']}; }}
div[data-testid="stExpander"] {{ border:1px solid {C['line']}; border-radius:10px; background:{C['surface']}; }}
div[data-testid="stSegmentedControl"] button, div[data-testid="stSegmentedControl"] label {{ font-weight:700; }}
</style>
""", unsafe_allow_html=True)


# ─── 데이터 ──────────────────────────────────────────────────────────────────
def _csv(path, dtype=str):
    if os.path.exists(path):
        try:
            return pd.read_csv(path, dtype=dtype, keep_default_na=False, na_filter=False)
        except Exception:
            return pd.DataFrame()
    return pd.DataFrame()


def _num(s):
    return pd.to_numeric(s, errors='coerce')


def _json(path):
    try:
        return json.load(open(path)) if os.path.exists(path) else {}
    except Exception:
        return {}


@st.cache_data(ttl=60)
def load_all():
    d = {}
    d['scan'] = _json('data/latest_scan.json')
    files = sorted(glob.glob('data/signal_*.csv'))
    d['signal_file'] = files[-1] if files else None
    d['today'] = _csv(files[-1]) if files else pd.DataFrame()
    d['history'] = _csv('data/history.csv')
    for k in ('today', 'history'):
        df = d[k]
        if not df.empty and 'strategy' in df.columns:
            df['strategy'] = df['strategy'].astype(str)
            d[k] = df[df['strategy'].isin(ACTIVE_STRATEGIES)].reset_index(drop=True)
    # 마감 전 신호 전체(실매매 시작 뒤): {(미국 날짜, 종목): dict(px=15:30 가격, strats={'1','3'})}
    sig = {}
    for f in files:
        dt = os.path.basename(f)[7:17]
        if dt < '2026-10-26':
            continue
        x = _csv(f)
        if x.empty or 'scan_type' not in x.columns:
            continue
        x = x[(x['scan_type'] == 'preclose') & x['strategy'].astype(str).isin(ACTIVE_STRATEGIES)]
        for tk, g in x.groupby('ticker'):
            p = pd.to_numeric(g.iloc[0].get('price_1530', '') or g.iloc[0].get('price', ''), errors='coerce')
            sig[(dt, tk)] = dict(px=float(p) if pd.notna(p) else np.nan, strats=set(g['strategy'].astype(str)))
    d['sig'] = sig
    d['sig_days'] = sorted({os.path.basename(f)[7:17] for f in files})
    # 실제 계좌(한국투자에서 조회만 해서 저장한 파일들)
    d['LT'] = _csv('data/live_trades.csv'); d['FACTS'] = _json('data/live_trade_facts.json'); d['SUM'] = _json('data/live_summary.json')
    d['BAL'] = _json('data/live_balance.json'); d['EQ'] = _csv('data/live_equity.csv'); d['DEP'] = _csv('data/live_deposits.csv')
    d['DET'] = _csv('data/live_detail.csv'); d['SK'] = _csv('data/live_skips.csv'); d['HEALTH'] = _json('data/health.json')
    d['AC'] = _csv('data/live_account.csv')
    # 시뮬레이션(지금 봇 규칙 그대로)
    d['SRJ'] = _json('data/sim_realistic.json'); d['SR'] = _csv('data/sim_realistic.csv'); d['SE'] = _csv('data/sim_equity.csv'); d['SLE'] = _csv('data/sim_live_equity.csv')
    NM = _csv('data/names_kr.csv'); d['nm'] = dict(zip(NM['symbol'], NM['name_kr'])) if not NM.empty else {}
    UNI = _csv('data/ohlcv/universe.csv'); d['en'] = dict(zip(UNI['symbol'], UNI['name'])) if not UNI.empty and 'name' in UNI.columns else {}
    try:
        d['stamp'] = open('data/live_updated.txt').read().strip()
    except Exception:
        d['stamp'] = ''
    return d


D = load_all()
today, history, scan = D['today'], D['history'], D['scan']
LT, FACTS, SUM, BAL, EQ, DEP, DET, SK, HEALTH = D['LT'], D['FACTS'], D['SUM'], D['BAL'], D['EQ'], D['DEP'], D['DET'], D['SK'], D['HEALTH']
SRJ, SR, SE, SLE, SIG, nm, en = D['SRJ'], D['SR'], D['SE'], D['SLE'], D['sig'], D['nm'], D['en']


# ─── 유틸 ────────────────────────────────────────────────────────────────────
def pill(status):
    m = {'WIN': ('win', '익절'), 'LOSS': ('loss', '손절'), 'EXPIRED': ('exp', '만기'), 'OPEN': ('open', '진행'), 'PENDING': ('open', '대기')}
    cls, txt = m.get(status, ('exp', status or '—'))
    return f'<span class="pill {cls}">{txt}</span>'


def badges(strats, short=False):
    return ''.join(f'<span class="badge b{s}">{STRAT_SHORT.get(s, s)}{"" if short else " " + STRAT_KR.get(s, "")}</span>' for s in sorted(set(strats)))


def fmt_pct(x, plus=True):
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return '—'
    return f"{x:+.1f}%" if plus else f"{x:.1f}%"


def color_pct(x):
    if x is None or np.isnan(x):
        return C['muted']
    return '#5fd35f' if x > 0 else (C['red'] if x < 0 else C['sub'])


# ─── 공통 계산 (전부 저장된 기록에서) ─────────────────────────────────────────
NOW = datetime.now(timezone.utc)
FXR = float(SUM.get('usdkrw') or np.nan) if SUM else np.nan
if np.isnan(FXR):
    try:
        FXR = float(_num(D['AC']['usdkrw']).dropna().iloc[-1])
    except Exception:
        FXR = np.nan
S10m = f'font-size:10px;color:{C["muted"]}'; S10 = 'font-size:10px'; S10b = 'font-size:10px;font-weight:800'
S12 = f'font-size:12px;color:{C["muted"]}'; S14 = 'font-size:14px;font-weight:800'
GC = {'익절': '#5fd35f', '본장 밖 익절': '#5fd35f', '손절': C['red'], '만기': C['warn'], '직접 매도': C['blue']}


def won(x, sign=False):
    """달러 → 원(한국투자 고시 환율). 환율이 없으면 빈칸"""
    if x is None or (isinstance(x, float) and np.isnan(x)) or np.isnan(FXR):
        return ''
    v = x * FXR
    return (('+' if v > 0 else ('−' if v < 0 else '')) if sign else '') + f'{abs(v) if sign else v:,.0f}원'


def usd(x):
    return '—' if x is None or (isinstance(x, float) and np.isnan(x)) else (f'+${x:,.2f}' if x > 0 else (f'−${-x:,.2f}' if x < 0 else '$0.00'))


def px(x):
    """가격: 센트로 떨어지면 2자리, 아니면 4자리까지(예: $1.625)"""
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return '—'
    return f'${x:,.2f}' if abs(x * 100 - round(x * 100)) < 1e-6 else '$' + f'{x:,.4f}'.rstrip('0')


def held_at(kst_str):
    """그 시각(한국 시간 'YYYY-MM-DD HH:MM')에 기록상 들고 있던 종목들 — 매수 주문 시각 ≤ t < 매도 주문 시각"""
    out = []
    for t in TR:
        if t['buy_kr'] and t['buy_kr'] <= kst_str and (not t['closed'] or (t['sell_kr'] and t['sell_kr'] > kst_str)):
            out.append(t['sym'])
    return sorted(set(out))


def wide(fn, *a, **k):
    """가로로 꽉 차게 — streamlit 새 버전은 width='stretch', 예전 버전은 예전 인자"""
    try:
        new = tuple(int(x) for x in st.__version__.split('.')[:2]) >= (1, 52)
    except Exception:
        new = False
    return fn(*a, width='stretch', **k) if new else fn(*a, **dict(k, use_container_width=True))


def name_of(sym):
    return nm.get(sym) or en.get(sym, sym)


def build_trades():
    """실제로 사고판 것 전부(한 줄 = 한 번의 매수). 체결 사실 파일(live_trade_facts.json)이 있으면 그것으로, 없으면(방금 끝난 거래) 기록 행으로."""
    out = []
    if LT.empty:
        return out
    det = {(r.order_date, r.symbol): r for r in DET.itertuples()} if not DET.empty else {}
    bal_px = {h['symbol']: h for h in (BAL.get('holdings') or [])} if BAL else {}
    fresh_bal = bool(BAL) and (BAL.get('checked_kst') or '') >= (D['stamp'] or '')
    for r in LT.itertuples():
        if r.status in ('unfilled', 'ordered'):            # ordered = 주문만 낸 상태(체결 결과가 아직 기록 안 됨) → 아래 PENDING 으로 따로 보여 준다
            continue
        key = f'{r.order_date}|{r.symbol}'; f = FACTS.get(key) if FACTS else None
        q = _num(pd.Series([r.qty])).iloc[0]; bp = _num(pd.Series([r.buy_px])).iloc[0]; sp_ = _num(pd.Series([r.sell_px])).iloc[0]
        closed = r.status == 'closed'
        t = dict(key=key, sym=r.symbol, name=name_of(r.symbol), order_date=r.order_date, closed=closed, qty=q, buy_px=bp, sell_px=sp_,
                 sig=SIG.get((r.order_date, r.symbol), {}), det=det.get((r.order_date, r.symbol)), est=True, f=None,
                 buy_kr='', sell_kr='', sell_date=r.sell_date, cap=np.nan, fee=np.nan, net=np.nan)
        ok = bool(f) and bool(f.get('closed')) == closed and (np.isnan(q) or int(f.get('qty', -1)) == int(q))
        if ok:
            t.update(f=f, est=False, qty=float(f['qty']), buy_px=float(f['buy_px']), buy_kr=f['buy'][0]['kr'] if f.get('buy') else '',
                     cap=float(f['buy'][0].get('cap') or np.nan) if f.get('buy') else np.nan)
            if closed:
                last = max(f['sell'], key=lambda x: x['kr'])
                t.update(sell_px=float(f['sell_amt']) / float(f['sold']), sell_kr=last['kr'], gross=float(f['gross']), ret=float(f['ret_pct']),
                         fee=float(f['sell_cost']) + float(f['buy_fee']), net=float(f['net']), kind=f['kind'], group=V.group_of(f['kind']))
        if closed and t['est']:
            g = _num(pd.Series([r.pnl_usd])).iloc[0]
            k = V.fallback_kind(bp, sp_, r.result)
            t.update(gross=g, ret=_num(pd.Series([r.ret_pct])).iloc[0], kind=k, group=k)
        if not closed:
            t.update(value=_num(pd.Series([r.value_usd])).iloc[0], upnl=_num(pd.Series([r.pnl_usd])).iloc[0], cur=_num(pd.Series([r.cur_pct])).iloc[0], kind='', group='')
            h = bal_px.get(r.symbol)
            if ok and fresh_bal and h and h.get('price') and not np.isnan(t['qty']):      # 잔고 대조가 봇 기록보다 새로우면 한국투자 잔고의 평가 가격으로(계좌 칸의 '주식'과 같은 값)
                v_ = t['qty'] * float(h['price'])
                t.update(value=v_, upnl=v_ - t['qty'] * t['buy_px'], cur=(float(h['price']) / t['buy_px'] - 1) * 100)
        out.append(t)
    return out


TR = build_trades()
PENDING = {(r.order_date, r.symbol): _num(pd.Series([r.limit_px])).iloc[0] for r in LT.itertuples() if r.status == 'ordered'} if not LT.empty else {}
DONE = sorted([t for t in TR if t['closed']], key=lambda t: (t['sell_kr'] or t['sell_date'], t['order_date']), reverse=True)
HOLD = [t for t in TR if not t['closed']]


def dep_true():
    """더 넣은 돈(달러). 기록된 값은 '주문가능' 기준이라 실제 예수금 기준으로 맞춘다(주문가능 = 예수금 ÷ 약 1.0055)."""
    H = 1.0055
    if BAL and BAL.get('usd_cash') and BAL.get('usd_orderable') and not BAL.get('holdings'):
        H = BAL['usd_cash'] / BAL['usd_orderable']
    out = {}
    if not DEP.empty:
        for r in DEP.itertuples():
            v = _num(pd.Series([r.usd])).iloc[0]
            if not np.isnan(v):
                out[r.date] = out.get(r.date, 0.0) + float(v) * H
    return out


DEPT = dep_true()
PRIN = float(SUM.get('principal')) if SUM and SUM.get('principal') is not None else np.nan
PRIN0 = PRIN - sum(DEPT.values()) if not np.isnan(PRIN) else np.nan      # 처음 넣은 돈

# ─── 지금 계좌 값: 어느 기록으로 그릴지 ───────────────────────────────────────
# 한국투자 체결 내역과 대조한 요약(live_summary.json)은 하루 한두 번만 만들어진다. 봇은 사고팔 때마다 자기 기록(live_trades · live_account)을 고친다.
# 대조 뒤에 봇이 사고판 게 있으면(STALE) 요약의 '주식·현금'은 옛값이다 → 계좌 칸도 봇의 마지막 기록으로 그려서 아래 보유 종목 칸과 같은 시각의 값이 되게 한다.
# (2026-12-31: HOST 144주를 산 뒤에도 계좌 칸이 전날 값 '주식 $0'으로 남아, 보유 종목 칸과 어긋났다)
STALE = bool(SUM) and any(t['est'] for t in TR)


def acct_now():
    if SUM and not STALE:
        a = dict(src='kis', when=SUM.get('checked_kst', ''), total=float(SUM['usd_total']), cash=float(SUM['usd_cash']), stock=float(SUM['usd_stock']),
                 krw_total=SUM.get('krw_total'), fx=FXR, net=float(SUM['net_pnl']), orderable=float(SUM.get('usd_orderable') or 0), repriced='')
        hv = sum((t['value'] if not np.isnan(t.get('value', np.nan)) else t['qty'] * t['buy_px']) for t in HOLD)
        if HOLD and abs(hv - a['stock']) > 0.005:              # 대조 뒤에 봇이 시세만 다시 읽었다 → 주식·합계·번 돈을 그 시세로(현금·넣은 돈은 그대로)
            a.update(total=a['cash'] + hv, net=a['net'] + (hv - a['stock']), stock=hv, krw_total=None, repriced=D['stamp'] or '')
        return a
    ac = D['AC']
    if ac.empty:
        return None
    last = ac.iloc[-1]
    cash_o = _num(pd.Series([last.get('cash_usd')])).iloc[0]; fx = _num(pd.Series([last.get('usdkrw')])).iloc[0]
    if np.isnan(cash_o):
        return None
    # 봇 기록의 현금은 '주문가능금액'(수수료 몫을 뺀 값) → 예수금 기준으로 맞춘다. 비율은 마지막 대조 때의 실제 값(없으면 0.55%)
    H = BAL['usd_cash'] / BAL['usd_orderable'] if BAL and (BAL.get('usd_orderable') or 0) > 50 and not BAL.get('holdings') else 1.0055
    cash = cash_o * H
    stock = sum((t['value'] if not np.isnan(t.get('value', np.nan)) else t['qty'] * t['buy_px']) for t in HOLD)
    total = cash + stock
    return dict(src='bot', when=D['stamp'], total=total, cash=cash, stock=stock, krw_total=None, fx=fx if not np.isnan(fx) else FXR,
                net=total - PRIN if not np.isnan(PRIN) else np.nan, orderable=cash_o, repriced='')


ACC = acct_now()
if ACC and ACC['src'] == 'bot' and not np.isnan(ACC['fx']):
    FXR = ACC['fx']                                            # 원화 환산도 봇의 마지막 기록 때 환율로


def principal_at(d):
    return PRIN0 + sum(v for k, v in DEPT.items() if k <= d)


def eq_rows():
    if EQ.empty:
        return []
    x = EQ.copy(); x['v'] = _num(x['usd_total'])
    return [(r.date, float(r.v)) for r in x.dropna(subset=['v']).sort_values('date').itertuples()]


def missed_signals():
    """마감 전 신호가 있었는데 사지 못한 것: [dict(date, sym, why, kind)] — 이유는 봇 로그 문장(주문 안 함) 또는 주문은 냈지만 안 사진 것"""
    out = []
    if LT.empty:
        return out
    rows = {(r.order_date, r.symbol): r for r in LT.itertuples()}
    sk = {(r.date, r.ticker): r.reason for r in SK.itertuples()} if not SK.empty else {}
    simc = {(r.signal_date, r.ticker): r for r in SR.itertuples()} if not SR.empty and 'close' in SR.columns else {}
    first = min(LT['order_date'])
    for (d, tk), s in sorted(SIG.items(), reverse=True):
        if d < first:
            continue
        r = rows.get((d, tk))
        if r is not None and r.status != 'unfilled':
            continue
        if r is not None:
            lim = _num(pd.Series([r.limit_px])).iloc[0]; sc = simc.get((d, tk))
            cl = _num(pd.Series([getattr(sc, 'close', np.nan)])).iloc[0] if sc is not None else np.nan
            cross = str(getattr(sc, 'cross', '')) if sc is not None else ''
            if not np.isnan(lim) and not np.isnan(cl) and cl > lim + 1e-9:
                why = f'주문은 냈지만 안 사짐 — 종가 {px(cl)}가 한도 {px(lim)}보다 높았어요'
            elif cross == 'False':
                why = f'주문은 냈지만 안 사짐 — 그날 종가 경매가 열리지 않았어요(한도 {px(lim)})' if not np.isnan(lim) else '주문은 냈지만 안 사짐 — 그날 종가 경매가 열리지 않았어요'
            else:
                why = '주문은 냈지만 안 사짐' + (f' (한도 {px(lim)})' if not np.isnan(lim) else '')
            out.append(dict(date=d, sym=tk, why=why, kind='unfilled'))
        else:
            why = sk.get((d, tk)) or (sk.get((d, '*'), '') and sk[(d, '*')] + ' (그날 전체)')
            if not why:                                       # 이유는 마감 뒤 기록 정리 때 봇 로그에서 읽어 온다 → 그 전이면 '아직'
                chk = (HEALTH.get('checked_kst') or '') if HEALTH else ''
                why = '이유는 다음 기록 정리 때 봇 로그에서 읽어 와요' if chk < V.kr_of_us_close(d).strftime('%Y-%m-%d %H:%M') else '봇 로그에 이유가 남지 않았어요'
            out.append(dict(date=d, sym=tk, why='주문 안 함 — ' + why, kind='skipped'))
    return out


MISSED = missed_signals()

# ─── 헤더 + 문제 알림 + 화면 선택 ─────────────────────────────────────────────
scan_time = scan.get('scan_time', '—')
sig_date = os.path.basename(D['signal_file']).replace('signal_', '').replace('.csv', '') if D['signal_file'] else '—'
_now_kst = NOW.astimezone(KST)


def gh_token():
    try:
        return st.secrets.get('GH_TOKEN') or st.secrets.get('GITHUB_TOKEN')
    except Exception:
        return None


def ask_recheck():
    """'계좌 다시 확인': 읽기 전용 작업(Bot Record)을 돌려 달라고 GitHub 에 요청. 토큰이 앱 비밀값에 있을 때만 가능."""
    tok = gh_token()
    if not tok:
        return None
    try:
        import requests
        r = requests.post('https://api.github.com/repos/jayc950807/surge-scanner/actions/workflows/bot_record.yml/dispatches',
                          headers={'Authorization': f'Bearer {tok}', 'Accept': 'application/vnd.github+json'}, json={'ref': 'main'}, timeout=10)
        return r.status_code == 204
    except Exception:
        return False


c1, c2 = st.columns([5, 1])
c1.markdown(f'<div class="ss-h1">Surge Scanner</div><div class="ss-sub">마감 전 신호 → 종가에 매수 · 본장 +5% · 본장 밖 +15% · −20% 손절 · 2일째 만기</div>', unsafe_allow_html=True)
if wide(c2.button, "새로고침", help="화면을 다시 읽어요. 계좌를 지금 다시 확인하는 기능이 켜져 있으면 그것도 같이 요청해요(2~3분 걸림)."):
    st.session_state['recheck'] = ask_recheck(); st.session_state['recheck_at'] = time.time()
    st.cache_data.clear(); st.rerun()
_chk = max((SUM.get('checked_kst') if SUM else '') or '', D['stamp'] or '')       # 봇이 계좌를 마지막으로 읽은 시각(대조 요약보다 새로울 수 있다)
_age = ''
try:
    _m = int((_now_kst - datetime.strptime(_chk, '%Y-%m-%d %H:%M').replace(tzinfo=KST)).total_seconds() // 60)
    _age = f'{_m}분 전' if _m < 60 else (f'{_m // 60}시간 전' if _m < 2880 else f'{_m // 1440}일 전')
except Exception:
    _m = None
_rc = st.session_state.get('recheck', 'none')
_rc_txt = ''
if _rc is True and time.time() - st.session_state.get('recheck_at', 0) < 600:
    _rc_txt = ' · 계좌를 다시 확인해 달라고 요청했어요. 2~3분 뒤 새로고침을 한 번 더 눌러 주세요.'
elif _rc is False:
    _rc_txt = ' · 계좌 다시 확인 요청이 실패했어요.'
elif _rc is None and time.time() - st.session_state.get('recheck_at', 0) < 120:
    _rc_txt = ' · 화면만 다시 읽었어요. 계좌는 봇이 사고팔 때와 매일 마감 뒤 정리 때 자동으로 다시 확인돼요.'
st.markdown(f'<div style="{S10m};margin:-4px 0 6px">계좌 확인(한국투자) {V.md(_chk) if _chk else "—"}{" · " + _age if _age else ""} · 마지막 신호 스캔 {V.md(scan_time[:16]) if scan_time != "—" else "—"}{_rc_txt}</div>', unsafe_allow_html=True)

# 문제 알림: 최근 3일 봇 작업 실패 중 영향이 있을 수 있는 것만 — 원인(로그) · 그때 들고 있던 종목(기록) · 그 뒤 같은 작업이 다시 성공했는지
_alerts = []; _serious = False
for p_ in (HEALTH.get('problems') or [])[:6] if HEALTH else []:
    try:
        _old = (_now_kst - datetime.strptime(p_['when_kst'], '%Y-%m-%d %H:%M').replace(tzinfo=KST)).total_seconds() > 3 * 86400
    except Exception:
        _old = False
    if p_.get('recovered') or _old:
        continue
    _c = {'failure': '실패', 'startup_failure': '시작 못 함', 'timed_out': '시간 초과'}.get(p_.get('conclusion'), p_.get('conclusion', ''))
    _held = held_at(p_['when_kst'])
    _buy_job = p_.get('workflow') == 'preclose_scan.yml'
    if not _held and not _buy_job:                 # 걸 주문이 없던 때의 실패는 영향이 없으므로 화면에 띄우지 않는다(기록은 data/health.json 에 남음)
        continue
    _imp = (f'그때 들고 있던 종목: {", ".join(_held)} → 그 시간대 매도 주문이 안 걸렸을 수 있어요' if _held else
            ('매수 단계라서 그날 신호가 있었다면 못 샀을 수 있어요' if _buy_job else '그때 들고 있던 종목이 없어서 걸 주문이 없었어요(영향 없음)'))
    _serious = _serious or bool(_held) or _buy_job
    _alerts.append(f'{V.md(p_["when_kst"])} <b>{p_.get("name", p_.get("workflow", ""))}</b> — {_c}'
                   + (f' · {p_["cause"]}' if p_.get('cause') else '') + f'<br><span style="{S10m}">{_imp}'
                   + (' · 그 뒤 같은 작업은 다시 성공했어요' if p_.get('later_ok') else ' · 그 뒤 성공 기록이 아직 없어요') + '</span>')
if _m is not None and _m > 36 * 60:
    _alerts.append(f'계좌 기록이 {_age}에 마지막으로 확인됐어요. 그 뒤의 매매가 화면에 없을 수 있어요.'); _serious = True
if _alerts:
    _col = C['red'] if _serious else C['warn']
    st.markdown(f'<div style="background:{_col}18;border:1px solid {_col}88;border-radius:10px;padding:10px 12px;margin-bottom:8px;font-size:12px;line-height:1.6">'
                f'<b style="color:{_col}">{"확인이 필요해요" if _serious else "봇 작업 실패 기록"}</b> <span style="{S10m}">(한국 시간 · 최근 3일)</span><br>' + '<br>'.join(_alerts) + '</div>', unsafe_allow_html=True)

VIEWS = ['오늘', '현황', '기록']
try:
    view = st.segmented_control('화면', VIEWS, default='오늘', selection_mode='single', label_visibility='collapsed', key='view') or '오늘'
except Exception:
    view = st.radio('화면', VIEWS, horizontal=True, label_visibility='collapsed', key='view_radio')


def account_card(detail=False):
    """지금 계좌(달러 예수금 + 보유 주식). 보통은 한국투자와 대조한 값 그대로, 대조 뒤에 봇이 사고판 게 있으면 봇의 마지막 기록(같은 한국투자 조회값) 기준.
    detail=True 면 손익을 '판 돈 − 산 돈 − 수수료'로 나눠 보여 준다."""
    if not ACC:
        st.markdown('<div class="card muted">계좌 금액은 다음 계좌 확인 때 채워져요.</div>', unsafe_allow_html=True); return
    bot = ACC['src'] == 'bot'
    tot, cash, stock, net = ACC['total'], ACC['cash'], ACC['stock'], ACC['net']
    kt = ACC['krw_total']; tot_w = f'{kt:,.0f}원' if kt else won(tot)
    stock_w = won(stock); cash_w = f'{kt - stock * FXR:,.0f}원' if (kt and not np.isnan(FXR)) else won(cash)
    pct = net / PRIN * 100 if PRIN and not np.isnan(net) else np.nan
    sgn = lambda v: '+' if v > 0 else ('−' if v < 0 else '')
    src = (f'봇의 마지막 기록 · {V.md(ACC["when"])}' if bot else
           (f'한국투자 값 · 주식 시세는 {V.md(ACC["repriced"])}' if ACC['repriced'] else f'한국투자 값 그대로 · {V.md(ACC["when"])} 확인'))
    body = (f'<div class="card" style="padding:16px 16px 14px">'
            f'<div style="{S12}">내 계좌 <span style="font-size:10px">· {src}</span></div>'
            f'<div style="margin-top:4px"><span style="{S14}">${tot:,.2f}</span><span style="{S12};margin-left:6px">{tot_w}</span></div>'
            f'<div style="display:flex;gap:10px;margin-top:10px">'
            f'<div style="flex:1;border:1px solid {C["line"]};border-radius:10px;padding:8px 10px"><div style="{S12}">주식</div><div><span style="{S14}">${stock:,.2f}</span><span style="{S12};margin-left:6px">{stock_w}</span></div></div>'
            f'<div style="flex:1;border:1px solid {C["line"]};border-radius:10px;padding:8px 10px"><div style="{S12}">현금</div><div><span style="{S14}">${cash:,.2f}</span><span style="{S12};margin-left:6px">{cash_w}</span></div></div></div>')
    if not np.isnan(net):
        body += (f'<div style="margin-top:12px;padding-top:10px;border-top:1px solid {C["line"]}">'
                 f'<div style="{S12}">넣은 돈 ${PRIN:,.2f} → 지금까지 번 돈</div>'
                 f'<div><span style="{S14};color:{color_pct(net)}">{sgn(net)}${abs(net):,.2f} ({fmt_pct(pct)})</span>'
                 f'<span style="{S12};margin-left:6px;color:{color_pct(net)}">{won(net, sign=True)}</span></div>')
        if detail and not bot:
            fee = float(SUM['sell_cost']) + float(SUM['buy_fee']); g = float(SUM['gross_closed']); un = float(SUM.get('unrealized') or 0) + (stock - float(SUM['usd_stock']))
            rowf = lambda a, b, c_=C['text']: f'<div class="row" style="padding:4px 0"><span style="{S12}">{a}</span><b style="font-size:12px;color:{c_}">{b}</b></div>'
            body += (f'<div style="margin-top:8px;padding-top:6px;border-top:1px dashed {C["line"]}">'
                     + rowf(f'끝난 거래 {SUM.get("n_closed", 0)}건: 판 돈 − 산 돈', usd(g), color_pct(g))
                     + rowf('수수료·세금 (매도 때 $%.2f + 매수 때 $%.2f)' % (float(SUM['sell_cost']), float(SUM['buy_fee'])), usd(-fee), C['red'])
                     + (rowf('들고 있는 종목의 평가 손익', usd(un), color_pct(un)) if SUM.get('n_open') else '')
                     + rowf('실제로 번 돈', usd(net), color_pct(net)) + '</div>')
        elif detail:
            body += (f'<div style="{S10m};margin-top:8px;padding-top:6px;border-top:1px dashed {C["line"]}">판 돈·산 돈·수수료로 나눈 표는 한국투자 체결 내역과 대조한 뒤에 나와요'
                     f'(마지막 대조 {V.md(SUM.get("checked_kst", ""))} — 그 뒤에 사고판 게 있어요). 지금 보이는 번 돈은 계좌 금액에서 넣은 돈을 뺀 값이에요.</div>')
        body += '</div>'
    if bot:
        body += (f'<div style="{S10m};margin-top:8px">봇이 한국투자에서 마지막으로 읽은 값이에요(주식 = 그때 시세 × 수량, 현금 = 주문가능금액을 예수금 기준으로 맞춘 값). '
                 f'원화는 그때 환율({FXR:,.1f}원)로 바꾼 값. 주문에 바로 쓸 수 있는 돈은 ${ACC["orderable"]:,.2f}.</div></div>')
    else:
        body += (f'<div style="{S10m};margin-top:8px">{"원화는" if ACC["repriced"] else "원화 총액은 한국투자가 계산한 값, 나머지 원화는"} 한국투자 고시 환율({FXR:,.1f}원)로 바꾼 값이에요. '
                 f'주문에 바로 쓸 수 있는 돈은 ${ACC["orderable"]:,.2f}(수수료 몫을 뺀 값).</div></div>')
    st.markdown(body, unsafe_allow_html=True)


def holdings_card():
    if not HOLD:
        return
    tot = ACC['total'] if ACC else np.nan
    g = 'display:grid;grid-template-columns:26% 34% 40%;align-items:center'
    rows_h = ''
    for t in sorted(HOLD, key=lambda x: x['order_date']):
        bp = t['buy_px']
        tp, ex, sl = V.tp_target(bp), V.ext_target(bp), V.stop_line(bp)
        val = t.get('value', np.nan); share = val / tot * 100 if tot and not np.isnan(val) else np.nan
        exp_k = V.expiry_kst(t['order_date'])
        rows_h += (f'<div style="{g};padding:10px 0;border-bottom:1px solid {C["line"]}">'
                   f'<div style="min-width:0"><div style="{S10b};white-space:nowrap;overflow:hidden;text-overflow:ellipsis">{t["name"]}</div><div style="{S10m}">{t["sym"]} · {t["qty"]:.0f}주</div></div>'
                   f'<div style="text-align:right"><div style="{S10b};color:{color_pct(t.get("upnl", np.nan))}">{"—" if np.isnan(val) else f"${val:,.2f}"} {fmt_pct(t.get("cur", np.nan))}</div>'
                   f'<div style="{S10m}">산 값 {px(bp)}{"" if np.isnan(share) else f" · 계좌의 {share:.0f}%"}</div></div>'
                   f'<div style="text-align:right;white-space:nowrap;{S10}"><span style="color:#5fd35f">본장 +5% {px(tp)}</span><br><span style="color:#5fd35f">본장 밖 +15% {px(ex)}</span><br>'
                   f'<span style="color:{C["red"]}">손절 {px(round(sl, 4))} 이하</span> <span style="color:{C["muted"]}">· 만기 {exp_k.month}/{exp_k.day} {exp_k:%H:%M}</span></div></div>')
    st.markdown(f'<div class="card" style="padding:14px 14px 6px"><div style="{S10m};margin-bottom:8px">들고 있는 종목 ({len(HOLD)}개) — 시세는 마지막 계좌 확인 때 값</div>{rows_h}</div>', unsafe_allow_html=True)


def trade_line(t):
    """사고판 기록 한 줄 (한국 시간)"""
    when = (f'{V.md(t["buy_kr"])} → {V.md(t["sell_kr"])}' if t['buy_kr'] and t['sell_kr'] else f'{t["order_date"][5:].replace("-", "/")} → {str(t["sell_date"])[5:].replace("-", "/")} (미국 날짜)')
    kind = t['kind'] + (' (추정)' if t['est'] else '')
    return (f'<div style="display:grid;grid-template-columns:30% 26% 22% 22%;align-items:center;padding:7px 0;border-bottom:1px solid {C["line"]};font-size:10px">'
            f'<div style="min-width:0"><div style="font-weight:800;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">{t["name"]}</div><div style="color:{C["muted"]}">{t["sym"]} · {t["qty"]:.0f}주</div></div>'
            f'<div style="color:{C["muted"]}">{when}</div>'
            f'<div style="text-align:right">{px(t["buy_px"])} → {px(t["sell_px"])}<br><b style="color:{GC.get(t["group"], C["text"])}">{kind}</b></div>'
            f'<div style="text-align:right;font-weight:800;color:{color_pct(t["gross"])}">{usd(t["gross"])}<br>{fmt_pct(t["ret"])}</div></div>')


def trade_detail(t):
    """한 거래를 처음부터 끝까지: 신호 → 매수 → 보유 중 → 매도 → 손익"""
    L_ = []
    row = lambda a, b: L_.append(f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]};align-items:flex-start"><span style="{S12};min-width:64px">{a}</span><span style="font-size:12px;text-align:right">{b}</span></div>')
    sg = t['sig']
    if sg:
        _names = ' · '.join(STRAT_SHORT[s] + ' ' + STRAT_KR[s] for s in sorted(sg['strats']))
        _px = '' if np.isnan(sg['px']) else ' · 그때(15:30) 가격 $' + format(sg['px'], ',.2f')
        row('신호', f'{_names}<br><span style="{S10m}">{V.kr_label(t["order_date"])}{_px}</span>')
    f = t['f']
    if f:
        for b in f['buy']:
            vs = f' · 신호 가격보다 {fmt_pct((b["px"] / sg["px"] - 1) * 100)}' if sg and sg.get('px') and not np.isnan(sg['px']) else ''
            row('매수', f'{b["qty"]}주 × {px(b["px"])} = ${b["qty"] * b["px"]:,.2f}<br><span style="{S10m}">{V.md(b["kr"])} 주문(종가에 사는 주문 · 한도 {px(b["cap"])}){vs}</span>')
    else:
        row('매수', f'{t["qty"]:.0f}주 × {px(t["buy_px"])}')
    d = t['det']
    if d is not None:
        row('들고 있는 동안', f'가장 높았을 때 {px(float(d.max_px))} ({fmt_pct(float(d.max_pct))}) <span style="{S10m}">{V.md(V.with_year(t["order_date"], d.max_kst))} {d.max_ses}</span><br>'
                          f'가장 낮았을 때 {px(float(d.min_px))} ({fmt_pct(float(d.min_pct))}) <span style="{S10m}">{V.md(V.with_year(t["order_date"], d.min_kst))} {d.min_ses}</span>'
                          f'<br><span style="{S10m}">1분 가격 기록 기준(100주 미만 거래는 안 잡혀요)</span>')
    if t['closed']:
        if f:
            for s_ in f['sell']:
                extra = ''
                if d is not None and isinstance(d.fill_kst, str) and d.fill_kst and s_ is max(f['sell'], key=lambda x: x['kr']):
                    extra = f' · 체결은 {V.md(V.with_year(t["order_date"], d.fill_kst))}쯤(가격 기록으로 추정)'
                op = '종가에 파는 주문' if not s_['ord_px'] else f'주문가 {px(s_["ord_px"])}'
                via = '' if s_.get('media', 'OpenAPI') in ('OpenAPI', '') else f' · {s_["media"]}에서 낸 주문'
                row('매도', f'{s_["qty"]}주 × {px(s_["px"])} = ${s_["qty"] * s_["px"]:,.2f}<br><b style="color:{GC.get(V.group_of(s_["kind"]), C["text"])}">{V.kind_plain(s_["kind"])}</b>'
                           f'<br><span style="{S10m}">{V.md(s_["kr"])} 주문({op}){via}{extra}</span>')
            row('손익', f'판 돈 − 산 돈 <b style="color:{color_pct(t["gross"])}">{usd(t["gross"])}</b> ({fmt_pct(t["ret"])})<br>수수료·세금 {usd(-t["fee"])} <span style="{S10m}">(매도 ${f["sell_cost"]:,.2f} 한국투자 집계 + 매수 ${f["buy_fee"]:,.2f})</span>'
                        f'<br>남은 돈 <b style="color:{color_pct(t["net"])}">{usd(t["net"])}</b> ({fmt_pct(f["net_pct"])})')
        else:
            row('매도', f'{px(t["sell_px"])} · {t["kind"]} (추정 — 체결 내역은 다음 계좌 확인 때 붙어요)')
            row('손익', f'{usd(t["gross"])} ({fmt_pct(t["ret"])})')
    st.markdown(f'<div class="card" style="padding:12px 14px 8px"><div class="row"><span class="tk">{t["name"]} <span style="{S10m}">{t["sym"]}</span></span></div>{"".join(L_)}</div>', unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════════════════════
if view == '오늘':
    account_card()
    # ── 지금 위험: 한 종목에 얼마나 몰려 있나 (계좌 칸과 같은 기록으로) ──
    if ACC:
        if HOLD and ACC['total'] > 0:
            v0 = lambda t: (t['qty'] * t['buy_px'] if np.isnan(t.get('value', np.nan)) else float(t['value']))
            top = max(HOLD, key=v0)
            sh = v0(top) / ACC['total'] * 100; inv = sum(v0(t) for t in HOLD) / ACC['total'] * 100
            more = f' ({top["sym"]})' if len(HOLD) == 1 else f' 가장 큰 한 종목은 {top["sym"]} {sh:.0f}%.'
            st.markdown(f'<div style="{S12};margin:-2px 0 8px">지금 계좌의 {inv:.0f}%가 주식 {len(HOLD)}종목에 들어가 있어요.{more}</div>', unsafe_allow_html=True)
        else:
            st.markdown(f'<div style="{S12};margin:-2px 0 8px">지금은 전부 현금이에요(들고 있는 종목 없음).</div>', unsafe_allow_html=True)
    holdings_card()

    # ── 오늘 신호 ──
    pre_rows = today[today['scan_type'] == 'preclose'] if (not today.empty and 'scan_type' in today.columns) else pd.DataFrame()
    _lbl = V.kr_label(sig_date) if sig_date != '—' else ''
    _after = today[today['scan_type'] == 'afterclose']['ticker'].nunique() if (not today.empty and 'scan_type' in today.columns) else 0
    _after_txt = f' 마감 뒤 정리 때 조건에 맞은 종목 {_after}개는 기록용이에요(봇은 마감 전 신호만 사요).' if _after else ''
    if pre_rows.empty:
        _dayr = {r.date: r.reason for r in SK.itertuples() if r.ticker == '*'}.get(sig_date, '') if not SK.empty else ''
        body = f'<div style="{S10m};padding:6px 0">마감 전 신호 없음 — 봇은 이날 새로 사지 않았어요.{" (" + _dayr + ")" if _dayr else ""}{_after_txt}</div>'
    else:
        g = 'display:grid;grid-template-columns:40% 28% 32%;align-items:center'
        body = ''
        got = {(t['order_date'], t['sym']): t for t in TR}; mis = {(m['date'], m['sym']): m for m in MISSED}
        for tk, x in pre_rows.groupby('ticker'):
            p = _num(pd.Series([x.iloc[0].get('price_1530', '') or x.iloc[0].get('price')])).iloc[0]
            t_ = got.get((sig_date, tk)); m_ = mis.get((sig_date, tk))
            pend = PENDING.get((sig_date, tk))
            stt = (f'<span style="color:#5fd35f">샀어요 {px(t_["buy_px"])} × {t_["qty"]:.0f}주</span>' if t_ else
                   f'<span style="color:{C["blue"]}">종가에 사는 주문을 냈어요{"" if pend is None or np.isnan(pend) else " (한도 " + px(pend) + ")"} — 체결 결과는 다음 계좌 확인 때</span>' if (sig_date, tk) in PENDING else (f'<span style="color:{C["warn"]}">{m_["why"]}</span>' if m_ else f'<span style="color:{C["muted"]}">매수 기록은 다음 계좌 확인 때 나와요</span>'))
            body += (f'<div style="{g};padding:10px 0;border-bottom:1px solid {C["line"]}">'
                     f'<div style="min-width:0"><div style="{S10b};white-space:nowrap;overflow:hidden;text-overflow:ellipsis">{name_of(tk)}</div><div style="{S10m}">{tk} {badges(set(x["strategy"]), short=True)}</div></div>'
                     f'<div style="text-align:right"><div style="{S10b}">${p:,.2f}</div><div style="{S10m}">신호 때 가격 · {won(p)}</div></div>'
                     f'<div style="text-align:right;{S10}">{stt}</div></div>')
    st.markdown(f'<div class="card" style="padding:14px 14px 6px"><div style="{S10m};margin-bottom:8px">가장 최근 신호 — {_lbl}</div>{body}</div>', unsafe_allow_html=True)

    # ── 다음 일정 (한국 시간) ──
    ev = V.next_events(NOW, holding=bool(HOLD), expiring=[V.expiry_kst(t['order_date']) for t in HOLD], n=4)      # 만기는 실제 만기일에만
    rows_e = ''.join(f'<div class="row" style="padding:6px 0;border-top:1px solid {C["line"]}"><span style="font-size:12px"><b>{t.month}/{t.day}({V.WD[t.weekday()]}) {t:%H:%M}</b> <span style="{S10m}">{V.until(NOW, t)}</span></span>'
                     f'<span style="font-size:12px;text-align:right;color:{C["sub"]}">{txt}</span></div>' for t, txt, _ in ev)
    st.markdown(f'<div class="card" style="padding:12px 14px 8px"><div style="{S10m};margin-bottom:4px">다음 일정 (한국 시간) — 봇이 스스로 해요</div>{rows_e}</div>', unsafe_allow_html=True)

    # ── 최근 봇이 한 일: 사고팔았거나 못 산 날만(최근 4일치), 접어 둔다 ──
    days = [d for d in D['sig_days'] if d >= '2026-10-26'][-10:][::-1]
    blocks = ''; n_days = 0
    for d in days:
        items = []
        sigs = sorted(tk for (dd, tk) in SIG if dd == d)
        for t in TR:
            if t['order_date'] == d:
                items.append(f'<span style="color:#5fd35f">매수</span> {t["sym"]} {t["qty"]:.0f}주 × {px(t["buy_px"])}' + (f' <span style="{S10m}">{V.md(t["buy_kr"])}</span>' if t['buy_kr'] else ''))
        for (pd_, ps_), pl_ in PENDING.items():
            if pd_ == d:
                items.append(f'<span style="color:{C["blue"]}">주문</span> {ps_} 종가에 사는 주문{"" if np.isnan(pl_) else " (한도 " + px(pl_) + ")"} <span style="{S10m}">체결 결과는 다음 계좌 확인 때</span>')
        for m in MISSED:
            if m['date'] == d:
                items.append(f'<span style="color:{C["warn"]}">못 삼</span> {m["sym"]} <span style="{S10m}">{m["why"]}</span>')
        for t in DONE:
            if t['f']:
                for s_ in t['f']['sell']:
                    if s_['et'][:10] == d:
                        items.append(f'<span style="color:{GC.get(V.group_of(s_["kind"]), C["text"])}">매도</span> {t["sym"]} {s_["qty"]}주 × {px(s_["px"])} · {s_["kind"]} <span style="{S10m}">{V.md(s_["kr"])} 주문</span>')
            elif str(t['sell_date']) == d:
                items.append(f'매도 {t["sym"]} {px(t["sell_px"])} · {t["kind"]} (추정)')
        if not items or n_days >= 4:                  # 아무 일 없던 날은 건너뜀
            continue
        n_days += 1
        dayreason = {r.date: r.reason for r in SK.itertuples() if r.ticker == '*'}.get(d, '') if not SK.empty else ''
        head = ('마감 전 신호 없음' if not sigs else f'마감 전 신호 {len(sigs)}개({", ".join(sigs)})') + (f' — {dayreason}' if dayreason else '')
        items.insert(0, f'<span style="{S12}">{head}</span>')
        k = V.kr_of_us_close(d)
        blocks += (f'<div style="padding:8px 0;border-top:1px solid {C["line"]}"><div style="{S10m}">한국 {k.month}/{k.day}({V.WD[k.weekday()]}) 새벽 마감분 <span style="font-size:10px">· 미국 {int(d[5:7])}/{int(d[8:10])}</span></div>'
                   + ''.join(f'<div style="font-size:12px;padding-top:3px">{x}</div>' for x in items) + '</div>')
    if blocks:
        with st.expander('최근 봇이 한 일 (사고판 날만)', expanded=False):
            st.markdown(f'<div class="card" style="padding:4px 14px 8px">{blocks}</div>', unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════════════════════
elif view == '현황':
    sub = st.segmented_control('성적 보기', ['실제 매매', '시뮬레이션'], default='실제 매매', selection_mode='single', label_visibility='collapsed', key='perf_sub') or '실제 매매'
    if sub == '실제 매매':
        if LT.empty:
            st.markdown('<div class="card muted">아직 기록이 없어요. 장 마감 뒤 갱신 때 체결 내역으로 채워져요.</div>', unsafe_allow_html=True)
        else:
            account_card(detail=True)
            ER = eq_rows()
            risk_html = ''; strat_html = ''
            # ── 계좌 그래프: 실제 잔고 + 넣은 돈(계단) + (고르면) 같은 돈을 지금 규칙으로 굴렸다면 ──
            if len(ER) >= 2 and not np.isnan(PRIN0):
                g = pd.DataFrame(ER, columns=['date', 'equity'])
                g = pd.concat([pd.DataFrame({'date': [min(LT['order_date'])], 'equity': [PRIN0]}), g], ignore_index=True).drop_duplicates('date', keep='last')
                g['principal'] = [principal_at(d_) for d_ in g['date']]
                g['pnl'] = g['equity'] - g['principal']; g['dt'] = pd.to_datetime(g['date'])
                show_sim = st.checkbox('같은 돈을 지금 규칙으로 굴렸다면(시뮬레이션)도 같이 보기', value=False, key='ov_sim') if not SLE.empty else False
                st.markdown(f'<div style="{S12};margin-top:4px">내 계좌 금액 ($) <span style="font-size:10px">· 점선 = 넣은 돈 · 하루 한 점(미국 날짜)</span></div>', unsafe_allow_html=True)
                ax = alt.Axis(format='%m/%d', labelColor=C['sub'], gridColor=C['line'], domainColor=C['line'], labelFontSize=10)
                ay = alt.Axis(format='$,.0f', labelColor=C['sub'], gridColor=C['line'], domainColor=C['line'], labelFontSize=10)
                base = alt.Chart(g).encode(x=alt.X('dt:T', title=None, axis=ax))
                line = base.mark_line(color=C['blue'], strokeWidth=2).encode(y=alt.Y('equity:Q', title=None, scale=alt.Scale(zero=False), axis=ay))
                rule = base.mark_line(color=C['muted'], strokeDash=[4, 4], strokeWidth=1, interpolate='step-after').encode(y='principal:Q')
                hover = alt.selection_point(fields=['dt'], nearest=True, on='mouseover', empty=False)
                pts = base.mark_circle(size=60, color=C['blue']).encode(y='equity:Q', opacity=alt.condition(hover, alt.value(1), alt.value(0)),
                                                                        tooltip=[alt.Tooltip('dt:T', title='미국 날짜', format='%Y-%m-%d'), alt.Tooltip('equity:Q', title='계좌 $', format=',.2f'),
                                                                                 alt.Tooltip('principal:Q', title='넣은 돈 $', format=',.2f'), alt.Tooltip('pnl:Q', title='번 돈 $', format='+,.2f')]).add_params(hover)
                ch = rule + line + pts
                if show_sim:
                    s2 = SLE.copy(); s2['dt'] = pd.to_datetime(s2['date']); s2['sim'] = _num(s2['equity_usd'])
                    ch = ch + alt.Chart(s2).mark_line(color=C['warn'], strokeWidth=1.5).encode(x='dt:T', y='sim:Q', tooltip=[alt.Tooltip('dt:T', title='미국 날짜', format='%Y-%m-%d'), alt.Tooltip('sim:Q', title='시뮬레이션 $', format=',.2f')])
                wide(st.altair_chart, ch.properties(height=200, background=C['surface']).configure_view(stroke=None))
                if show_sim:
                    lc = (SRJ.get('live_compare') or {}) if SRJ else {}
                    st.markdown(f'<div style="{S10m};margin:-6px 0 10px"><span style="color:{C["blue"]}">파랑</span> = 실제 계좌 · <span style="color:{C["warn"]}">노랑</span> = 같은 날 같은 돈으로 시작해 <b>지금 규칙</b>으로 굴렸다면'
                                f'{" (지금 $" + format(lc["final_usd"], ",.2f") + ")" if lc.get("final_usd") else ""}. 실제는 그동안 규칙이 여러 번 바뀌었고(손절 −10%→−20%, 본장 밖 +15%는 12/14부터), 11/12~13에는 매수가 멈춰 있었어요.</div>', unsafe_allow_html=True)
                # ── 위험: 가장 나빴던 때 · 입금 전후 수익률 ──
                ER0 = [(min(LT['order_date']), PRIN0)] + [x for x in ER if x[0] > min(LT['order_date'])]      # 처음 넣은 돈에서 시작
                wp = V.worst_point(ER, principal_at); wq = V.worst_point(ER, principal_at, by='pct'); pr = V.periods(ER0, DEPT)
                rk = ''
                for lab_, w_ in (('달러로 가장 많이 잃고 있었을 때', wp), ('넣은 돈 대비 %로 가장 나빴을 때', wq)):
                    if w_ and w_[1] < 0:
                        rk += (f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]}"><span style="{S12}">{lab_}</span><span style="font-size:12px"><b style="color:{C["red"]}">{usd(w_[1])} ({fmt_pct(w_[2])})</b> '
                               f'<span style="{S10m}">미국 {int(w_[0][5:7])}/{int(w_[0][8:10])} · 그때 넣은 돈 ${principal_at(w_[0]):,.2f}</span></span></div>')
                eqd = dict(ER); eqd.setdefault(min(LT['order_date']), PRIN0); shares = []      # 첫 매수일은 잔고 기록이 없어 처음 넣은 돈으로
                for t in TR:
                    e_ = eqd.get(t['order_date'])
                    if e_ and not np.isnan(t['qty']) and not np.isnan(t['buy_px']):
                        shares.append((t['qty'] * t['buy_px'] / e_ * 100, t))
                if shares:
                    sh_, bt = max(shares, key=lambda x: x[0]); n80 = sum(1 for x in shares if x[0] >= 80)
                    rk += (f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]}"><span style="{S12}">한 종목에 가장 크게 들어간 때</span><span style="font-size:12px"><b>{bt["sym"]} 계좌의 {sh_:.0f}%</b> '
                           f'<span style="{S10m}">미국 {int(bt["order_date"][5:7])}/{int(bt["order_date"][8:10])} · 한 종목에 80% 넘게 들어간 거래 {n80}건 / {len(shares)}건</span></span></div>')
                for i_, p_ in enumerate(pr):
                    lab = ('돈을 더 넣기 전' if i_ == 0 and len(pr) > 1 else ('돈을 더 넣은 뒤' if len(pr) > 1 else '전체 기간'))
                    rk += (f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]}"><span style="{S12}">{lab} <span style="font-size:10px">{int(p_["start"][5:7])}/{int(p_["start"][8:10])}~{int(p_["end"][5:7])}/{int(p_["end"][8:10])}</span></span>'
                           f'<span style="font-size:12px">${p_["start_usd"]:,.2f} → ${p_["end_usd"]:,.2f} <b style="color:{color_pct(p_["pct"])}">{fmt_pct(p_["pct"])}</b></span></div>')
                risk_html = (f'<div class="card" style="padding:4px 14px 8px"><div style="{S10m};margin-bottom:2px">날짜는 미국 기준</div>{rk}'
                            f'<div style="{S10m};margin-top:6px">번 돈(달러)은 돈이 많이 들어가 있던 때의 결과가 크게 반영돼요. 그래서 구간을 나눠서도 보여 드려요. '
                            f'날짜별 금액은 봇이 하루 한 번 남긴 잔고 기록이에요(체결 내역으로 다시 계산한 현금과 $1 안팎으로 맞아요). 오늘 값은 한국투자에서 바로 읽은 값.</div></div>')
            holdings_card()
            # ── 끝난 거래: 어떻게 끝났나 · 전략별 (겹치지 않게 나눠서 합이 맞게) ──
            if DONE:
                def sumline(lbl, xs, col=C['text']):
                    gsum = sum(t['gross'] for t in xs); w_ = sum(1 for t in xs if t['gross'] > 0)
                    return (f'<div style="display:grid;grid-template-columns:44% 30% 26%;align-items:center;padding:7px 0;border-bottom:1px solid {C["line"]}">'
                            f'<div style="{S10b};color:{col}">{lbl}</div><div style="font-size:10px;text-align:right;color:{C["sub"]}">{len(xs)}건 · 이익 {w_}건</div>'
                            f'<div style="{S10b};text-align:right;color:{color_pct(gsum)}">{usd(gsum)}</div></div>')
                rows_r = sumline(f'전체', DONE)
                GORDER = ['익절', '본장 밖 익절', '만기', '손절', '직접 매도']
                GNOTE = {'익절': ' (본장 +5%·시작가)', '본장 밖 익절': ' (장전·장후·주간거래 +15%)', '만기': ' (2일째에 팖)', '손절': '', '직접 매도': ' (앱에서 직접 판 것)'}
                for gname in GORDER + sorted({t['group'] for t in DONE} - set(GORDER)):
                    xs = [t for t in DONE if t['group'] == gname]
                    if xs:
                        rows_r += sumline('　' + gname + GNOTE.get(gname, ''), xs, GC.get(gname, C['text']))
                rows_s = ''
                for b_ in ('1. 급락반등만', '2. 과매도만', '둘 다', '전략 기록 없음'):
                    xs = [t for t in DONE if V.strat_bucket(t['sig'].get('strats') if t['sig'] else None) == b_]
                    if xs:
                        rows_s += sumline('　' + b_, xs)
                est_n = sum(1 for t in DONE if t['est'])
                strat_html = f'<div class="card" style="padding:4px 14px 6px"><div style="{S10m};margin-bottom:4px">한 거래는 한 곳에만 들어가요 · 판 돈 − 산 돈</div>{rows_s}</div>'
                st.markdown(f'<div class="card" style="padding:14px 14px 6px"><div style="{S10m};margin-bottom:6px">끝난 거래 — 판 돈 − 산 돈 (수수료 빼기 전)</div>{rows_r}'
                            f'<div style="{S10m};margin:8px 0 4px">결과 이름은 한국투자 체결 내역의 주문 시각·주문가로 정해요. 줄마다 센트로 반올림해서 줄의 합이 전체와 1~2센트 다를 수 있어요.{" 아직 체결 내역이 안 붙은 " + str(est_n) + "건은 가격으로 추정했어요." if est_n else ""}</div></div>', unsafe_allow_html=True)
                # ── 사고판 기록: 거르기 + 10건씩 ──
                f1, f2 = st.columns([3, 2])
                pick = f1.radio('결과', ['전체'] + [g_ for g_ in GORDER if any(t['group'] == g_ for t in DONE)], horizontal=True, label_visibility='collapsed', key='tr_filter')
                lst = [t for t in DONE if pick == '전체' or t['group'] == pick]
                n_show = st.session_state.get('n_trades', 10)
                rows_l = ''.join(trade_line(t) for t in lst[:n_show])
                st.markdown(f'<div class="card" style="padding:14px 14px 6px"><div style="{S10m};margin-bottom:6px">사고판 기록 — {len(lst)}건 중 {min(n_show, len(lst))}건 (최근 순 · 한국 시간 = 주문을 낸 시각)</div>{rows_l}</div>', unsafe_allow_html=True)
                if len(lst) > n_show:
                    if wide(st.button, '더 보기 (+20건)', key='more_trades'):
                        st.session_state['n_trades'] = n_show + 20; st.rerun()
                # ── 한 거래 자세히 ──
                opts = {f'{(V.md(t["sell_kr"]) if t["sell_kr"] else str(t["sell_date"])[5:])} {t["sym"]} {fmt_pct(t["ret"])} {t["kind"]}': t for t in lst}
                if opts:
                    with st.expander('거래 한 건 자세히 보기', expanded=False):
                        sel = st.selectbox('거래 자세히 보기', list(opts), index=0, key='tr_detail', label_visibility='collapsed')
                        trade_detail(opts[sel])
            if risk_html:
                with st.expander('흔들린 정도 · 한 종목 쏠림', expanded=False):
                    st.markdown(risk_html, unsafe_allow_html=True)
            if strat_html:
                with st.expander('어떤 신호였나 (전략별)', expanded=False):
                    st.markdown(strat_html, unsafe_allow_html=True)
            # ── 신호가 있었는데 못 산 것 ──
            if MISSED:
                with st.expander(f'신호가 있었는데 못 산 것 ({len(MISSED)}건) — 이유', expanded=False):
                    st.markdown(''.join(f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]};align-items:flex-start"><span style="font-size:12px;white-space:nowrap"><b>{m["sym"]}</b> <span style="{S10m}">미국 {int(m["date"][5:7])}/{int(m["date"][8:10])}</span></span>'
                                        f'<span style="font-size:12px;text-align:right;color:{C["sub"]}">{m["why"]}</span></div>' for m in MISSED)
                                + f'<div style="{S10m};margin-top:6px">"주문 안 함"의 이유는 그때 봇이 로그에 남긴 문장이에요.</div>', unsafe_allow_html=True)
    else:
        # ── 시뮬레이션: 지금 봇 규칙(core/bot.py) 그대로 과거 신호를 1분 단위로 따라간 결과 (core/sim_realistic.py 가 만든 파일을 읽기만 함) ──
        if not SRJ or SE.empty or 'acct_mean' not in SRJ:
            st.markdown('<div class="card muted" style="margin-top:10px">시뮬레이션 결과가 아직 없어요. 다음 마감 뒤 계산 때 채워져요.</div>', unsafe_allow_html=True)
        else:
            man = lambda v: f"{v / 10000:,.0f}만 원"
            fin = float(SRJ['final_krw']); ret = (fin / 1_000_000 - 1) * 100
            R = SRJ.get('rules', {}); A = SRJ.get('alt', {}); W = SRJ.get('worlds', {})
            st.markdown(f'<div class="ss-sec">시뮬레이션 <small>지금 봇 규칙 그대로 · {SRJ.get("first", "")} ~ {SRJ.get("last", "")} (미국 날짜)</small></div>', unsafe_allow_html=True)
            kpis = [
                ('hero', '100만 원으로 시작했다면', f"{fin:,.0f}원", f"{fmt_pct(ret)} · 사고판 것 {SRJ.get('n_done', 0)}건", color_pct(ret)),
                ('', '가장 많이 줄었을 때', fmt_pct(float(SRJ['mdd']) * 100), f"최고 {man(float(SRJ.get('peak_krw', 0)))}({str(SRJ.get('peak_date', ''))[5:]})에서", C['red']),
                ('', '이익으로 끝난 비율', fmt_pct(float(SRJ['acct_win']) * 100, False), f"{SRJ.get('n_done', 0)}건 중", C['text']),
                ('', '한 번 살 때 평균', f"{float(SRJ['acct_mean']):+.2f}%", '수수료 뺀 값', color_pct(float(SRJ['acct_mean']))),
                ('', '한 종목만 산 날', f"{SRJ.get('one_stock_days', 0)}일", f"산 날 {SRJ.get('buy_days', 0)}일 중 (그날은 돈 전부가 한 종목)", C['text']),
            ]
            st.markdown('<div class="grid2">' + ''.join(
                f'<div class="kpi {cls}"><div class="l">{l}</div><div class="v" style="color:{vc}">{v}</div><div class="d">{dsc}</div></div>'
                for cls, l, v, dsc, vc in kpis) + '</div>', unsafe_allow_html=True)

            # 가정을 바꾸면 — 쉬운 말로
            LAB = {'tiny': '한 종목에 넣는 돈이 작아서, 목표가에 닿으면 늘 전부 팔릴 때 (지금 실제 계좌가 이 크기예요)',
                   'ext_strict': '본장 밖 +15% 매도가 덜 될 때 (가격이 목표 위에 머문 경우만 팔린 것으로 침)',
                   'ext_off': '본장 밖 +15% 매도가 한 번도 안 됐다면',
                   'slip_double': '손절·만기로 급하게 팔 때 지금 가정보다 2배 불리했다면',
                   'slip_half': '손절·만기로 급하게 팔 때 지금 가정의 절반만 불리했다면',
                   'need_cross': '종가 경매가 없었거나 100주 미만으로 작게 열린 날은 못 샀다면'}
            rows_a = ''
            for k in ('tiny', 'ext_strict', 'ext_off', 'slip_double', 'slip_half', 'need_cross'):
                if k in A:
                    v = float(A[k]['final_krw'])
                    rows_a += f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]}"><span style="color:{C["sub"]};font-size:12px">{LAB[k]}</span><b style="color:{color_pct(v - 1_000_000)};white-space:nowrap;margin-left:10px">{man(v)}</b></div>'
            if 'fix' in W and SRJ.get('world') != 'fix':
                v = float(W['fix']['final_krw'])
                rows_a += f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]}"><span style="color:{C["sub"]};font-size:12px">주식 병합(역분할) 직후 종목 신호까지 전부 샀다면</span><b style="color:{color_pct(v - 1_000_000)};white-space:nowrap;margin-left:10px">{man(v)}</b></div>'
            with st.expander('조건이 달랐다면', expanded=False):
                st.markdown(f'<div class="card" style="padding:4px 14px 8px"><div class="muted" style="margin-bottom:4px">같은 신호 · 같은 규칙</div>{rows_a}'
                            f'<div style="{S10m};margin-top:6px">위의 {man(fin)}은 "100만 원 규모"로 계산한 값이에요. 계좌가 커지면 한 종목에 1,000주 넘게 들어가서, 거래가 적은 종목은 목표가에 다 못 팔아요.</div></div>', unsafe_allow_html=True)

            # 실제 계좌 기록과 맞춰 본 결과 (계산할 때마다 다시 대조한 값)
            FD = SRJ.get('fidelity') or {}
            if FD.get('buy_n'):
                okc = lambda a, n: '#5fd35f' if a == n else C['warn']
                rowf = lambda a, b_, c_: f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]}"><span style="color:{C["sub"]};font-size:12px">{a}</span><b style="color:{c_};white-space:nowrap;margin-left:10px">{b_}</b></div>'
                fd = (rowf('매수가 — 실제 체결가와 시뮬레이션 매수가(종가 경매 가격)', f'{FD["buy_px_ok"]} / {FD["buy_n"]}건 같음', okc(FD['buy_px_ok'], FD['buy_n']))
                      + rowf('매수 주문이 체결됐는지(종가가 한도 이하였나)', f'{FD["order_fill_ok"]} / {FD["order_n"]}건 같음', okc(FD['order_fill_ok'], FD['order_n']))
                      + rowf('본장 익절 — 실제로 팔린 날, 1분 기록에도 그 가격 거래가 있나', f'{FD["tp_ok"]} / {FD["tp_n"]}건 같음', okc(FD['tp_ok'], FD['tp_n'])))
                ms = FD.get('tp_miss') or []
                fd += rowf('반대 — 1분 기록으로는 목표가 위 거래가 있었는데 실제로는 안 팔림', f'{len(ms)} / {FD.get("other_n", 0)}건', C['warn'] if ms else '#5fd35f')
                for m_ in ms:
                    _d, _t = m_['key'].split('|')
                    fd += (f'<div style="{S10m};padding:2px 0 4px">· {_t} — 미국 {int(m_["when"][5:7])}/{int(m_["when"][8:10])} {m_["when"][11:16]}에 목표가 {px(m_["target"])} 위({px(m_["high"])})에서 {m_["vol"]:,}주 거래가 있었지만 '
                           f'실제 주문은 안 팔렸고 {m_["real"]}({fmt_pct(m_["real_pct"])})로 끝났어요. 시뮬레이션은 이런 때 팔린 것으로 계산해요.</div>')
                with st.expander('실제 계좌 기록과 맞춰 본 결과', expanded=False):
                    st.markdown(f'<div class="card" style="padding:4px 14px 8px">{fd}'
                                f'<div style="{S10m};margin-top:6px">매도 쪽은 1분 가격 기록으로 판단해서, 거래소 밖에서 따로 체결된 거래까지 "팔 수 있었다"로 보는 경우가 있어요. 그만큼 실제보다 좋게 나올 수 있어요.</div></div>', unsafe_allow_html=True)

            # 잔고 그래프
            cur = pd.DataFrame({'date': pd.to_datetime(SE['date'], errors='coerce'), 'equity': _num(SE['equity_krw'])}).dropna()
            st.markdown('<div class="muted" style="margin-top:14px">100만 원으로 시작했을 때 잔고</div>', unsafe_allow_html=True)
            base = alt.Chart(cur).encode(x=alt.X('date:T', title=None, axis=alt.Axis(format='%m/%d', labelColor=C['sub'], gridColor=C['line'], domainColor=C['line'])))
            line = base.mark_line(color=C['blue'], strokeWidth=2).encode(y=alt.Y('equity:Q', title=None, scale=alt.Scale(zero=False), axis=alt.Axis(format=',.0f', labelColor=C['sub'], gridColor=C['line'], domainColor=C['line'])))
            rule = alt.Chart(pd.DataFrame({'y': [1_000_000]})).mark_rule(color=C['muted'], strokeDash=[4, 4]).encode(y='y:Q')
            hover = alt.selection_point(fields=['date'], nearest=True, on='mouseover', empty=False)
            pts = base.mark_circle(size=60, color=C['blue']).encode(y='equity:Q', opacity=alt.condition(hover, alt.value(1), alt.value(0)),
                                                                    tooltip=[alt.Tooltip('date:T', title='날짜', format='%Y-%m-%d'), alt.Tooltip('equity:Q', title='잔고', format=',.0f')]).add_params(hover)
            wide(st.altair_chart, (rule + line + pts).properties(height=200, background=C['surface']).configure_view(stroke=None))

            # 월별
            M = pd.DataFrame(SRJ.get('month', []))
            if not M.empty:
                st.markdown('<div class="muted">월별 잔고 변화 (%)</div>', unsafe_allow_html=True)
                M['m'] = M['month'].str[2:]; M['sign'] = np.where(M['ret_pct'] >= 0, '플러스', '마이너스')
                bar = alt.Chart(M).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4, size=22).encode(
                    x=alt.X('m:N', title=None, axis=alt.Axis(labelAngle=0, labelColor=C['sub'], domainColor=C['line'])),
                    y=alt.Y('ret_pct:Q', title=None, axis=alt.Axis(labelColor=C['sub'], gridColor=C['line'], domainColor=C['line'])),
                    color=alt.Color('sign:N', scale=alt.Scale(domain=['플러스', '마이너스'], range=[C['blue'], C['red']]), legend=None),
                    tooltip=[alt.Tooltip('month:N', title='월'), alt.Tooltip('ret_pct:Q', title='잔고 변화 %', format='+.1f'), alt.Tooltip('end_krw:Q', title='월말 잔고', format=',.0f'), alt.Tooltip('n:Q', title='건수')])
                wide(st.altair_chart, bar.properties(height=160, background=C['surface']).configure_view(stroke=None))

            # 어떻게 끝났나
            EX = SRJ.get('exits', {}); EA = SRJ.get('exit_avg', {})
            order = ['익절(+5%)', '익절(시작가)', '익절(주간거래 +15%)', '익절(장전 +15%)', '익절(장후 +15%)', '만기(2일)', '손절(−20%)']
            rows_e = ''.join(f'<div class="row" style="padding:5px 0;border-top:1px solid {C["line"]}"><span>{k}</span><span><b>{EX[k]}건</b> <span style="color:{color_pct(EA.get(k, np.nan))};margin-left:8px">평균 {fmt_pct(EA.get(k, np.nan))}</span></span></div>' for k in order if k in EX)
            _sw = SRJ.get('skipped_why') or {}
            _swt = (' — ' + ' · '.join(f'{k_} {v_}' for k_, v_ in _sw.items())) if _sw else ''
            st.markdown(f'<div class="card" style="margin-top:6px;padding:12px 14px 8px"><div class="muted" style="margin-bottom:4px">어떻게 끝났나 (신호 {SRJ.get("n_signals", 0)}건 = 산 것 {SRJ.get("n_bought", 0)} + 종가가 한도보다 높아 안 사진 것 {SRJ.get("n_unfilled", 0)} + 건너뛴 것 {SRJ.get("n_skipped", 0)}{_swt})</div>{rows_e}</div>', unsafe_allow_html=True)
            sd_ = SRJ.get('split_dep') or {}
            if sd_.get('dep', {}).get('n'):
                d_, r_ = sd_['dep'], sd_['rest']
                st.markdown(f'<div class="muted" style="margin-top:8px">주식 병합(역분할) 직후 종목 신호만 따로 보면: {d_["n"]}건 · 평균 {d_["mean"]:+.2f}% · 이익 비율 {d_["win"] * 100:.0f}% · 손절 {d_["sl"] * 100:.0f}%. '
                            f'나머지 신호: {r_["n"]}건 · 평균 {r_["mean"]:+.2f}% · 이익 비율 {r_["win"] * 100:.0f}% · 손절 {r_["sl"] * 100:.0f}%.</div>', unsafe_allow_html=True)
            fb_ = R.get('fee_buy', 0.0025); fs_ = R.get('fee_sell', 0.0029)
            st.markdown(f'<div class="muted" style="margin-top:8px">계산 방법: 그날 15:46 에 스캐너가 냈을 신호를 지금 코드로 다시 만들고(2026-10-26 뒤 실제 기록 97건과 전부 일치), 1분 가격으로 봇 규칙을 그대로 따라갔어요. 사는 값은 그날 종가 경매에서 실제로 체결된 가격(체결 내역 기록)이에요. '
                        f'종가 주문(한도 +{R.get("loc_cap", 0.03) * 100:.0f}%) → 다음 날부터 +{R.get("tp", 0.05) * 100:.0f}% 익절 · 본장 밖 +{R.get("ext_tp", 0.15) * 100:.0f}% · {R.get("sl", -0.2) * 100:.0f}% 손절(1분마다) · {R.get("hold", 2)}일째 15:40 만기. '
                        f'수수료는 매수 {fb_ * 100:.2f}% · 매도 {fs_ * 100:.2f}%(실제 계좌의 한국투자 기록으로 확인한 값), 급하게 팔 때는 현재가보다 {R.get("slip", 0.01) * 100:.0f}~{R.get("slip_sl", 0.015) * 100:.1f}% 불리하게, '
                        f'지정가 매도는 그 가격 위에서 실제로 거래된 양만큼만 팔린 것으로 봤어요. 한국 낮 주간거래에서의 매도는 그 시간대 거래소(Blue Ocean)의 기록으로 같은 방식으로 계산했어요. '
                        f'과거 결과이고 앞으로를 보장하지 않아요. · 계산 {SRJ.get("updated", "")}</div>', unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════════════════════
else:
    # ── 신호별 결과: 지금 규칙으로 따라간 값(시뮬레이션) + 실제로 산 결과 — 한 신호는 한 줄 ──
    st.markdown(f'<div class="ss-sec">신호 기록 <small>마감 전 신호 한 건 = 한 줄 · 미국 날짜</small></div>', unsafe_allow_html=True)
    if SR.empty or 'exit' not in SR.columns:
        st.markdown('<div class="muted">아직 없어요.</div>', unsafe_allow_html=True)
    else:
        X = SR.copy()
        for c_ in ('ret_pct', 'entry', 'exit_px', 'px1530', 'limit', 'close'):
            X[c_] = _num(X[c_])
        real = {(t['order_date'], t['sym']): t for t in TR}
        KS = {'tp': ('익절', '익절 +5%'), 'gap': ('익절', '익절(시작가)'), 'ext_pre': ('본장 밖 익절', '장전 +15%'), 'ext_after': ('본장 밖 익절', '장후 +15%'), 'ext_day': ('본장 밖 익절', '주간거래 +15%'),
              'sl': ('손절', '손절'), 'exp': ('만기', '만기'), 'exp_moc': ('만기', '만기'), 'holding': ('보유 중', '보유 중')}
        f1, f2 = st.columns([3, 2])
        res = f1.radio('결과', ['전체', '익절', '본장 밖 익절', '만기', '손절', '안 사짐'], horizontal=True, label_visibility='collapsed', key='sg_filter')
        only_real = f2.checkbox('실제로 산 것만', value=False, key='sg_real')
        rows = []
        for r in X.sort_values(['signal_date', 'ticker'], ascending=[False, True]).itertuples():
            if r.solo == 'filled':
                grp, lab = KS.get(r.exit, ('', str(r.exit)))
            elif r.solo == 'unfilled':
                grp, lab = '안 사짐', '안 사짐(종가가 한도보다 높음)'
            elif r.solo == 'early_close':
                grp, lab = '안 사짐', '조기 마감일(매수 안 함)'
            else:
                grp, lab = '', '가격 자료 없음'
            rt = real.get((r.signal_date, r.ticker))
            if (res != '전체' and grp != res) or (only_real and rt is None):
                continue
            rows.append((r, grp, lab, rt))
        n_sg = st.session_state.get('n_sig', 20)
        cards = ''
        for r, grp, lab, rt in rows[:n_sg]:
            simv = f'<b style="color:{GC.get(grp, C["sub"])}">{lab}</b>' + (f' <b style="color:{color_pct(r.ret_pct)}">{fmt_pct(r.ret_pct)}</b>' if r.solo == 'filled' and not np.isnan(r.ret_pct) else '')
            if rt is not None and rt['closed']:
                realv = f'<b style="color:{GC.get(rt["group"], C["text"])}">{rt["kind"]}</b> <b style="color:{color_pct(rt["ret"])}">{fmt_pct(rt["ret"])}</b>'
            elif rt is not None:
                realv = '<b>들고 있음</b>'
            else:
                realv = f'<span style="color:{C["muted"]}">안 삼</span>'
            st_set = str(r.strategy).split('+')
            cards += (f'<div style="display:grid;grid-template-columns:26% 37% 37%;align-items:center;padding:7px 0;border-bottom:1px solid {C["line"]};font-size:10px">'
                      f'<div><b style="font-size:12px">{r.ticker}</b> {badges(st_set, short=True)}<div style="color:{C["muted"]}">{int(r.signal_date[5:7])}/{int(r.signal_date[8:10])}</div></div>'
                      f'<div><span style="color:{C["muted"]}">지금 규칙이면</span><br>{simv}</div>'
                      f'<div style="text-align:right"><span style="color:{C["muted"]}">실제</span><br>{realv}</div></div>')
        st.markdown(f'<div class="card" style="padding:12px 14px 6px"><div style="{S10m};margin-bottom:4px">{len(rows)}건 중 {min(n_sg, len(rows))}건 (최근 순)</div>{cards}</div>', unsafe_allow_html=True)
        if len(rows) > n_sg:
            if wide(st.button, '더 보기 (+40건)', key='more_sig'):
                st.session_state['n_sig'] = n_sg + 40; st.rerun()
        st.markdown(f'<div class="muted">"지금 규칙이면" = 그 신호를 지금 봇 규칙으로 샀다면의 결과(수수료 뺀 값, 100만 원을 한 종목에 넣었을 때 기준). "실제" = 실제 계좌의 결과(판 값 ÷ 산 값, 수수료 빼기 전). '
                    f'둘이 다른 이유는 셋이에요: ① 그때 규칙이 지금과 달랐음(손절 −10%→−20%는 11/14, 본장 밖 +15%는 12/14, 15:40 만기는 12/17부터) ② 시뮬레이션은 100만 원 규모라 수량이 커서 한 번에 다 안 팔림 '
                    f'③ 시뮬레이션은 1분 기록에 목표가 위 거래가 있으면 팔린 것으로 보는데 실제로는 안 팔린 경우(현황 → 시뮬레이션의 "실제 계좌 기록과 맞춰 본 결과" 참고). 1. = 급락반등, 2. = 과매도.</div>', unsafe_allow_html=True)

    with st.expander("최근 30일 신호 전체 (마감 뒤 스캔 포함)", expanded=False):
        if history.empty:
            st.markdown('<div class="muted">없음</div>', unsafe_allow_html=True)
        else:
            hh = history.copy(); hh['date'] = pd.to_datetime(hh['date'], errors='coerce')
            hh = hh[hh['date'] >= (pd.Timestamp.now() - pd.Timedelta(days=30))].sort_values('date', ascending=False)
            show = hh.assign(전략=hh['strategy'].map(lambda s: f"{STRAT_SHORT.get(s, s)} {STRAT_KR.get(s, '')}"), 날짜=hh['date'].dt.strftime('%Y-%m-%d'),
                             구분=hh['scan_type'].map({'preclose': '마감 전(봇이 사는 신호)', 'afterclose': '마감 뒤(기록용)'}).fillna('예전') if 'scan_type' in hh.columns else '예전')
            wide(st.dataframe, show[['날짜', 'ticker', '전략', '구분', 'price', 'rsi7', 'intraday', 'ret1d', 'consec_down']].rename(columns={'날짜': '미국 날짜', 'ticker': '종목', 'price': '종가', 'rsi7': 'RSI7', 'intraday': '일중변동%', 'ret1d': '당일%', 'consec_down': '연속하락'}),
                 hide_index=True, height=360)

    with st.expander("이 화면의 숫자는 어디서 오나 (규칙)", expanded=False):
        st.markdown(f"""
- **신호**: 미국장 마감 30분 전(15:30) 가격으로 감시목록을 확인해서 1. 급락반등 · 2. 과매도 조건에 맞는 종목을 올려요(15:46에 돌아요 = 한국 새벽 05:46, 서머타임에는 04:46).
- **매수**: 봇이 그 신호를 **종가에 사는 주문**으로 내요. 한도는 15:46 가격의 +3%. 종가가 한도보다 높으면 안 사져요. 그날 쓸 수 있는 돈을 신호 수로 똑같이 나눠요.
- **매도**: 본장 +5% 익절 · 본장 밖(장전·장후·한국 낮 주간거래) +15% 익절 · −20% 손절(본장에서 1분마다 확인) · 산 지 2거래일째 15:40에 만기 매도.
- **내 계좌 숫자**: 한국투자에서 조회한 값 그대로예요(잔고·체결 내역·매도 제비용). 매수 수수료(0.25%)는 계좌 현금 변화와 맞춰서 확인했어요.
- **결과 이름**: 한국투자 체결 내역의 주문 시각과 주문가로 정해요. 장전·장후·주간거래에 낸 주문이면 "본장 밖", 주문가가 +5% 목표와 같으면 "익절 +5%", 목표보다 높으면 "익절(시작가)", 15:40 이후에 바로 판 주문이면 "만기", 그 전에 바로 판 주문이면 "손절".
- **넣은 돈**: 지금 잔고에서 번 돈을 뺀 값이에요(= 지금까지 넣은 돈).
- **시뮬레이션**(현황 → 시뮬레이션): 과거 신호를 지금 스캐너 코드로 다시 만들어, 지금 봇 규칙 그대로 1분 가격으로 따라간 결과예요.
- 시간은 따로 적지 않으면 한국 시간이에요. "미국 날짜"는 미국 거래일 기준이고, 그날 마감은 한국 다음 날 새벽이에요.
- 과거 결과는 앞으로를 보장하지 않아요. **종목 추천이 아니라 기록·검증용 화면**이에요.
""")
