#!/usr/bin/env python3
"""
자동 매매 봇 (한국투자증권) — v6 규칙을 실제 주문으로

  python core/bot.py preclose   15:46 ET (마감 전 스캔 직후): 2일째 종목 종가 매도(MOC) → 새 신호 종가 매수(LOC)
  python core/bot.py monitor    09:28 ET ~ 15:40 ET: 장 시작 직후 +5% 지정가 매도 걸기, 1분마다 −20% 확인해 손절
  python core/bot.py status     보유 현황 (종목·보유일·수익률만, 금액 없음)

  규칙 (research/STRATEGY_V6.md · 분봉 재현 시뮬과 같은 방식)
    매수: 신호일 15:46 가격 +3% 한도의 LOC(장마감지정가) → 종가에 체결. LOC 가 거부되면 현재가 +1% 지정가.
    익절: 매일 장 시작 직후 평균단가 +5% 지정가 매도 (당일 주문이라 매일 다시 건다)
    손절: 09:31부터 1분마다 현재가 확인, 평균단가 −20% 이하면 걸어 둔 주문 취소 → 현재가 −3% 지정가 매도 (안 팔리면 −7%)
    만기: 산 뒤 2거래일째 장 마감에 MOC 매도 (거부되면 현재가 −3% 지정가)

  안전장치
    BOT_MODE        off(아무것도 안 함) | dry(주문 없이 기록만, 기본) | live(실제 주문)
    BOT_PAUSE       1 이면 새 매수 중지 (보유 종목 익절·손절·만기는 계속)
    BOT_SIZING      split(기본: 그날 쓸 수 있는 현금 ÷ 그날 살 신호 수, 보유 중인 종목은 그대로) | pct(종목당 계좌의 BOT_POS_PCT %)
    BOT_POS_PCT     pct 방식일 때 종목당 계좌의 % (기본 10)
    BOT_MAX_POS     동시 보유 최대 (기본 10)
    BOT_MAX_NEW     하루 새 매수 최대 (기본 10)
    BOT_START_EQUITY  시작 금액(USD). 계좌가 여기서 BOT_MAX_DD % 이상 줄면 새 매수 중지 (기본 60 — 나눠서 전부 투자 방식이라 2026-10-27 사용자 결정으로 15→60)
    BOT_START_DATE  봇 시작일. 이후 마감 전 신호 실적을 로그에 표시 (매수를 멈추지는 않음)
  공개 저장소라 로그에는 금액·수량·계좌 정보를 쓰지 않는다. 자세한 내용은 TELEGRAM_TOKEN/TELEGRAM_CHAT_ID 가 있으면 텔레그램으로.
"""
import os
import sys
import math
import time
import json
import argparse
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests

sys.path.insert(0, os.path.dirname(__file__))
from shared_config import is_us_trading_day, is_us_dst
from kis import KIS, KISError, round_px, EXCG_ORDER

TP, SL, MAX_HOLD = 0.05, -0.20, 2  # 손절 −20%: 2026-11-14 사용자 결정 (−10%는 반등 전 바닥에서 파는 경우가 많았음)
LOC_CAP = 0.03
EXT_TP = 0.15         # 본장 밖(장후·한국 낮 주간거래·장전)에서 산 가격 +15% 에 닿으면 매도 — 2026-12-14 사용자 결정(12-12 에 +20% 로 시작)
                      # 과거 신호 160건 1분봉, 한 건당 평균: 없음 +0.47% · +5% 0.84 · +10% 1.88 · +15% 2.20 · +20% 1.57 · +30% 1.3
POLL_MIN = 1          # 손절 확인 간격(분). 2026-11-04 5→1 (1분봉 시뮬레이션: 194만→203만, −15% 넘는 손절 6→3건)


def env_f(name, default):
    try:
        return float(os.environ.get(name, '') or default)
    except ValueError:
        return float(default)


MODE = (os.environ.get('BOT_MODE', '') or 'dry').strip().lower()
PAUSE = (os.environ.get('BOT_PAUSE', '') or '0').strip() in ('1', 'true', 'yes', 'YES')
POS_PCT = env_f('BOT_POS_PCT', 10) / 100
SIZING = os.environ.get('BOT_SIZING', 'split').strip().lower()   # split: 그날 쓸 수 있는 현금을 그날 신호 수로 똑같이 나눔(사용자 지정 2026-10-27) | pct: 종목당 계좌의 POS_PCT
MAX_POS = int(env_f('BOT_MAX_POS', 10))
MAX_NEW = int(env_f('BOT_MAX_NEW', 10))
START_EQ = env_f('BOT_START_EQUITY', 0)
MAX_DD = env_f('BOT_MAX_DD', 60) / 100
START_DATE = (os.environ.get('BOT_START_DATE', '') or '').strip()
DRY_EQUITY = env_f('BOT_DRY_EQUITY', 10000)


# ─── 시간 ────────────────────────────────────────────────────────────────────
def now_et():
    return datetime.now(timezone(timedelta(hours=-4 if is_us_dst(datetime.now(timezone.utc).date()) else -5)))


def sleep_until(t):
    while True:
        d = (t - now_et()).total_seconds()
        if d <= 0:
            return
        time.sleep(min(d, 30))


def trading_days_after(d0, d1):
    """d0 다음 날부터 d1 까지 거래일 수 (d1 포함)"""
    n, d = 0, d0 + timedelta(days=1)
    while d <= d1:
        n += is_us_trading_day(d)
        d += timedelta(days=1)
    return n


# ─── 알림 ────────────────────────────────────────────────────────────────────
_notes = []


def log(public, private=None):
    """public 은 Actions 로그(공개)에, private 는 텔레그램에만"""
    print(public, flush=True)
    _notes.append(private or public)


def flush_notes(title):
    tok, chat = os.environ.get('TELEGRAM_TOKEN', ''), os.environ.get('TELEGRAM_CHAT_ID', '')
    if not (tok and chat and _notes):
        return
    try:
        requests.post(f'https://api.telegram.org/bot{tok}/sendMessage', timeout=15,
                      data={'chat_id': chat, 'text': f'[{title} · {MODE}]\n' + '\n'.join(_notes)[:3900]})
    except Exception:
        print('  (텔레그램 전송 실패)')


# ─── 데이터 ──────────────────────────────────────────────────────────────────
def exchange_of(symbol):
    try:
        u = pd.read_csv('data/ohlcv/universe.csv', dtype=str, keep_default_na=False)
        ex = u.loc[u['symbol'] == symbol, 'exchange']
        return EXCG_ORDER.get(ex.iloc[0], 'NASD') if len(ex) else 'NASD'
    except Exception:
        return 'NASD'


def todays_signals(today):
    p = f'data/signal_{today}.csv'
    if not os.path.exists(p):
        return []
    s = pd.read_csv(p, dtype=str, keep_default_na=False)
    if 'scan_type' not in s.columns:
        return []
    s = s[s['scan_type'] == 'preclose']
    if s.empty:
        return []
    g = s.groupby('ticker').agg(n=('strategy', 'nunique'), px=('price_1530', 'first')).reset_index()
    g = g.sort_values(['n', 'ticker'], ascending=[False, True])
    return [(r.ticker, float(r.px) if r.px else None) for r in g.itertuples()]


def live_check():
    """봇 시작 뒤 마감 전 신호 실적 — 표시만 함. 2026-11-16 사용자 결정: 실적이 나빠도 매수를 멈추지 않음"""
    if not START_DATE or not os.path.exists('data/closed_positions.csv'):
        return True, ''
    c = pd.read_csv('data/closed_positions.csv', dtype=str, keep_default_na=False)
    if 'scan_type' not in c.columns:
        return True, ''
    c = c[(c['scan_type'] == 'preclose') & (c['signal_date'] >= START_DATE)].drop_duplicates(['ticker', 'signal_date'])
    r = pd.to_numeric(c.get('result_pct', pd.Series(dtype=str)), errors='coerce').dropna()
    return True, f'실전 실적 {len(r)}건 평균 {r.mean():+.2f}%' if len(r) else ''


# ─── 실제 매매 기록 (2026-10-27 사용자 결정: 금액·수량도 공개 저장소에 기록. 계좌번호·키는 절대 쓰지 않음) ──────
LIVE_FILE = 'data/live_trades.csv'
LIVE_COLS = ['order_date', 'symbol', 'weight_pct', 'limit_px', 'status', 'buy_date', 'buy_px', 'sell_date', 'sell_px', 'ret_pct', 'result', 'cur_pct', 'updated',
             'qty', 'buy_usd', 'sell_usd', 'pnl_usd', 'value_usd', 'buy_fx', 'sell_fx']
STAMP_FILE = 'data/live_updated.txt'   # 마지막으로 실제 계좌를 조회해 기록한 시각(한국 시간)
ACCT_FILE = 'data/live_account.csv'   # date, equity_usd, cash_usd, stock_usd, usdkrw (하루 한 줄)
LIVE_START = os.environ.get('BOT_LIVE_START', '2026-10-26')   # 실매매 성적 시작일(미국 날짜) — 첫 실매매 BRAI(10/26 매수, 예전 10% 방식) 포함


def live_load():
    if os.path.exists(LIVE_FILE):
        d = pd.read_csv(LIVE_FILE, dtype=str, keep_default_na=False)
        for c in LIVE_COLS:
            if c not in d.columns:
                d[c] = ''
        return d[LIVE_COLS]
    return pd.DataFrame(columns=LIVE_COLS)


def live_record_order(day, sym, weight_pct, lim):
    d = live_load()
    if ((d['order_date'] == day) & (d['symbol'] == sym)).any():
        return
    row = {c: '' for c in LIVE_COLS}
    row.update(order_date=day, symbol=sym, weight_pct=f'{weight_pct:.1f}', limit_px=f'{lim}', status='ordered', updated=day)
    d = pd.concat([d, pd.DataFrame([row])], ignore_index=True)
    os.makedirs('data', exist_ok=True); d.to_csv(LIVE_FILE, index=False)


NAMES_FILE = 'data/names_kr.csv'      # symbol,name_kr (한국투자 해외주식 종목 마스터의 한글 종목명)


def kr_names(symbols):
    """처음 보는 종목의 한글명을 한국투자 종목 마스터 파일에서 찾아 data/names_kr.csv 에 쌓음 (실패해도 조용히 넘어감)"""
    known = pd.read_csv(NAMES_FILE, dtype=str, keep_default_na=False) if os.path.exists(NAMES_FILE) else pd.DataFrame(columns=['symbol', 'name_kr'])
    need = sorted(set(symbols) - set(known['symbol']))
    if not need:
        return
    import io, zipfile
    found = {}
    for mk in ('nas', 'nys', 'ams'):
        try:
            r = requests.get(f'https://new.real.download.dws.co.kr/common/master/{mk}mst.cod.zip', timeout=30)
            z = zipfile.ZipFile(io.BytesIO(r.content))
            raw = z.read(z.namelist()[0]).decode('cp949', errors='ignore')
            for line in raw.splitlines():
                f = line.split('\t')
                if len(f) > 7 and f[4] in need and f[6].strip():
                    found[f[4]] = f[6].strip()
        except Exception as e:
            print('  종목 마스터 받기 실패:', mk, type(e).__name__)
    if found:
        known = pd.concat([known, pd.DataFrame([{'symbol': k, 'name_kr': v} for k, v in found.items()])], ignore_index=True)
        known.drop_duplicates('symbol', keep='last').sort_values('symbol').to_csv(NAMES_FILE, index=False)
        print(f'  한글 종목명 {len(found)}개 추가')


def _match_lots(d, fills):
    """체결을 기록 행(주문)별로 나눔. 같은 종목을 팔고 다시 사도 섞이지 않게 (2026-11-25 SUPX: 손절 2주 판 돈이
    같은 날 다시 산 19주의 매도에 합쳐져 '만기 +4.3%'로 잘못 기록됨).
    - 매수 체결 → 주문일이 체결일 이하인 행 중 가장 최근 행
    - 매도 체결 → 먼저 산 행부터 차례로(선입선출)
    - 같은 날 매도와 매수가 섞이면: 매도는 먼저 '그 전부터 들고 있던 것'을 판 것으로 보고(봇은 장중·15:40 에 팔고 마감에 삼),
      남는 매도 수량은 그날 산 것을 판 것으로 본다(마감에 사서 장후 +15% 에 바로 팔린 경우 — 2026-12-18 BVC:
      예전에는 이 매도를 버려서 이미 판 종목이 '보유 중'으로 남았다).
    반환 {행 번호: (매수 체결들, 매도 체결들)}"""
    out = {}
    for sym, g in d[d['status'] != 'unfilled'].groupby('symbol'):
        rows = sorted(g.index, key=lambda i: (g.at[i, 'order_date'], i))
        fs = [f for f in fills if f['symbol'] == sym]
        open_ = []                                   # [행, 남은 수량]

        def sell(f, q):
            for o in open_:
                if q <= 0:
                    break
                if o[1] <= 0:
                    continue
                take = min(q, o[1]); o[1] -= take; q -= take
                out.setdefault(o[0], ([], []))[1].append(dict(f, qty=take))
            return q

        for fd in sorted({f['date'] for f in fs}):
            left = [(f, sell(f, f['qty'])) for f in fs if f['date'] == fd and f['side'] == 'sell']
            for f in (f for f in fs if f['date'] == fd and f['side'] == 'buy'):
                cand = [i for i in rows if g.at[i, 'order_date'].replace('-', '') <= fd]
                if not cand:
                    continue
                i = cand[-1]; out.setdefault(i, ([], []))[0].append(dict(f))
                for o in open_:
                    if o[0] == i:
                        o[1] += f['qty']; break
                else:
                    open_.append([i, f['qty']])
            for f, q in left:
                if q > 0:
                    sell(f, q)
    return out


def run_record(b):
    """체결 내역·잔고로 실매매 기록 갱신 (조회만, 주문 없음)"""
    d = live_load()
    if d.empty:
        log('  실매매 기록 없음'); return
    today = now_et().date(); ts = today.strftime('%Y-%m-%d')
    start = min(d['order_date']).replace('-', '')
    fills = b.k.fills(start, today.strftime('%Y%m%d')) if b.has_keys else []
    hold = {h['symbol']: h for h in (b.holdings() if b.has_keys else [])}
    fx = ''; krw_total = ''
    try:                                                    # 원화 표시용 환율(한국투자 고시 환율)
        o2, o3_ = b.k.present_balance() if b.has_keys else ([], {})
        krw_total = str(int(float(o3_.get('tot_asst_amt') or 0))) if o3_.get('tot_asst_amt') else ''   # 한국투자가 계산한 총자산(원)
        u = [x for x in o2 if (x.get('crcy_cd') or '') == 'USD']
        if u and float(u[0].get('frst_bltn_exrt') or 0) > 0:
            fx = f"{float(u[0]['frst_bltn_exrt']):.2f}"
    except (KISError, ValueError, AttributeError):
        fx = ''
    eq_now = None
    if b.has_keys and (d['weight_pct'] == '').any():       # 비중이 비어 있는 행(직접 넣은 기록)만 지금 계좌로 추정
        try:
            eq_now = b.cash('SPY', 'AMEX', 500) + sum(h['qty'] * (h['price'] or h['avg']) for h in hold.values())
        except KISError:
            eq_now = None
    lots = _match_lots(d, fills)
    for i, r in d.iterrows():
        if r['status'] == 'closed' and r['qty'] != '':
            if fx and r['buy_fx'] == '': d.at[i, 'buy_fx'] = fx          # 예전 기록은 지금 환율로 채움(근사)
            if fx and r['sell_fx'] == '': d.at[i, 'sell_fx'] = fx
            continue
        if r['status'] == 'unfilled':
            continue
        buys, sells = lots.get(i, ([], []))
        if not buys:
            if ts > r['order_date']:
                d.at[i, 'status'] = 'unfilled'; d.at[i, 'updated'] = ts
            continue
        bd = min(f['date'] for f in buys); bq = sum(f['qty'] for f in buys); bpx = sum(f['qty'] * f['price'] for f in buys) / bq
        sq = sum(f['qty'] for f in sells)
        d.at[i, 'buy_date'] = f'{bd[:4]}-{bd[4:6]}-{bd[6:]}'; d.at[i, 'buy_px'] = f'{bpx:.4f}'
        d.at[i, 'qty'] = str(bq); d.at[i, 'buy_usd'] = f'{bq * bpx:.2f}'
        if fx and r['buy_fx'] == '': d.at[i, 'buy_fx'] = fx
        try:
            lim = float(r['limit_px'] or 0); w = float(r['weight_pct'] or 0)
            if lim > 0 and w > 0:
                d.at[i, 'weight_pct'] = f'{w * min(bpx / lim, 1.0):.1f}'      # 실제 체결가로 비중 보정
                d.at[i, 'limit_px'] = ''
        except ValueError:
            pass
        if r['weight_pct'] == '' and eq_now:
            pnl = sum(f['qty'] * f['price'] for f in sells) - bpx * min(sq, bq) if sells else 0.0
            d.at[i, 'weight_pct'] = f'{bq * bpx / max(eq_now - pnl, 1e-9) * 100:.1f}'
        if sq >= bq:
            spx = sum(f['qty'] * f['price'] for f in sells) / sq; sd = max(f['date'] for f in sells)
            ret = (spx / bpx - 1) * 100
            d.at[i, 'sell_date'] = f'{sd[:4]}-{sd[4:6]}-{sd[6:]}'; d.at[i, 'sell_px'] = f'{spx:.4f}'; d.at[i, 'ret_pct'] = f'{ret:.2f}'
            d.at[i, 'result'] = '익절' if ret >= TP * 100 - 0.5 else ('손절' if ret <= SL * 100 + 1 else '만기')
            d.at[i, 'status'] = 'closed'; d.at[i, 'cur_pct'] = ''
            d.at[i, 'sell_usd'] = f'{sq * spx:.2f}'; d.at[i, 'pnl_usd'] = f'{sq * spx - bq * bpx:.2f}'; d.at[i, 'value_usd'] = ''
            if fx and r['sell_fx'] == '': d.at[i, 'sell_fx'] = fx
        else:
            h = hold.get(r['symbol'])
            nt = now_et(); mins = nt.hour * 60 + nt.minute
            if r['cur_pct'] != '' and r['status'] == 'holding' and not (570 <= mins <= 965 and nt.weekday() < 5):
                continue                     # 장 밖에서는 시세가 엉뚱하게(0% 등) 올 수 있어 장중·마감 직후 값 유지
            px = (b.price(r['symbol'], h['excg']) or h['price']) if h else None
            d.at[i, 'status'] = 'holding'; d.at[i, 'cur_pct'] = f'{(px / bpx - 1) * 100:.2f}' if px else ''
            d.at[i, 'value_usd'] = f'{(bq - sq) * px:.2f}' if px else ''; d.at[i, 'pnl_usd'] = f'{(bq - sq) * (px - bpx):.2f}' if px else ''
        d.at[i, 'updated'] = ts
    d.to_csv(LIVE_FILE, index=False)
    if b.has_keys:
        open(STAMP_FILE, 'w').write(datetime.now(timezone(timedelta(hours=9))).strftime('%Y-%m-%d %H:%M'))   # 앱에 '계좌 확인 시각(한국)'으로 표시
    try:
        import glob as _g
        sig = sorted(_g.glob('data/signal_*.csv'))
        extra = list(pd.read_csv(sig[-1], dtype=str)['ticker'].dropna()) if sig else []
        kr_names(list(d['symbol']) + extra)                 # 오늘 추천 종목 이름도 같이
    except Exception as e:
        print('  한글 종목명 갱신 실패:', type(e).__name__)
    # 계좌 금액 스냅샷 (하루 한 줄, 같은 날이면 덮어씀)
    missing = sorted(set(d.loc[d['status'] == 'holding', 'symbol']) - set(hold))
    if b.has_keys and missing:
        print(f'  ::warning title=record::기록은 보유 중인데 잔고에 없는 종목 {missing} — 체결 짝짓기 확인 필요 (계좌 금액은 잔고 기준으로 적음)')
    if b.has_keys:
        try:
            # 현금 = 주문가능금액. 외화예수금(frcr_dncl_amt_2)은 결제(T+1) 전 매수·매도가 반영되지 않아
            # 산 날에는 현금과 주식이 이중으로 잡힘(2026-10-28 UPC: 76 + 83 = 159 로 잘못 표시). 주문가능금액은 바로 반영되고 수수료도 빠짐.
            cash = b.cash('SPY', 'AMEX', 500)
            stock = sum(h['qty'] * ((b.price(h['symbol'], h['excg']) or h['price']) or h['avg']) for h in hold.values())
            a = pd.read_csv(ACCT_FILE, dtype=str, keep_default_na=False) if os.path.exists(ACCT_FILE) else pd.DataFrame(columns=['date', 'equity_usd', 'cash_usd', 'stock_usd', 'usdkrw', 'krw_total'])
            if 'usdkrw' not in a.columns: a['usdkrw'] = fx
            if 'krw_total' not in a.columns: a['krw_total'] = ''
            a = a[a['date'] != ts]
            a = pd.concat([a, pd.DataFrame([{'date': ts, 'equity_usd': f'{cash + stock:.2f}', 'cash_usd': f'{cash:.2f}', 'stock_usd': f'{stock:.2f}', 'usdkrw': fx, 'krw_total': krw_total}])], ignore_index=True)
            a.sort_values('date').to_csv(ACCT_FILE, index=False)
        except KISError as e:
            log(f'  계좌 금액 조회 실패: {str(e)[:60]}')
    n = d['status'].value_counts().to_dict()
    log(f'  실매매 기록 갱신: 끝 {n.get("closed", 0)} · 보유 {n.get("holding", 0)} · 주문 {n.get("ordered", 0)} · 미체결 {n.get("unfilled", 0)}')


# ─── 브로커 래퍼 (dry 면 주문만 막음) ──────────────────────────────────────────
class Broker:
    def __init__(self, kis=None):
        self.k = kis or KIS()
        self.live = MODE == 'live'
        self.has_keys = self.k.ready()
        if self.live and not self.has_keys:
            raise SystemExit('BOT_MODE=live 인데 KIS 키가 없음 (KIS_APP_KEY / KIS_APP_SECRET / KIS_ACCOUNT)')

    def holdings(self):
        return self.k.balance() if self.has_keys else []

    def open_orders(self):
        return self.k.open_orders() if self.has_keys else []

    def price(self, sym, ex):
        return self.k.price(sym, ex) if self.has_keys else None

    def cash(self, sym, ex, px):
        return self.k.buying_power(sym, ex, px) if self.has_keys else DRY_EQUITY

    def order(self, side, sym, ex, qty, px, dvsn, why):
        tag = {'34': 'LOC', '33': 'MOC', '00': '지정가'}.get(dvsn, dvsn)
        if not self.live:
            log(f'  [연습] {why}: {sym} {"매수" if side == "buy" else "매도"} {tag}', f'  [연습] {why}: {sym} {side} {tag} {qty}주 @ {px}')
            return 'DRY'
        odno = self.k.order(side, sym, ex, qty, px, dvsn)
        log(f'  ✓ {why}: {sym} {"매수" if side == "buy" else "매도"} {tag} 주문 접수', f'  ✓ {why}: {sym} {side} {tag} {qty}주 @ {px} (#{odno})')
        return odno

    def order_day(self, side, sym, ex, qty, px, why):
        """한국 낮 주간거래 지정가 주문"""
        if not self.live:
            log(f'  [연습] {why}: {sym} 매도 지정가(주간)', f'  [연습] {why}: {sym} {side} 주간 {qty}주 @ {px}')
            return 'DRY'
        odno = self.k.daytime_order(side, sym, ex, qty, px)
        log(f'  ✓ {why}: {sym} 매도 지정가(주간) 주문 접수', f'  ✓ {why}: {sym} {side} 주간 {qty}주 @ {px} (#{odno})')
        return odno

    def cancel_sells(self, sym, orders=None):
        for o in (orders if orders is not None else self.open_orders()):
            if o['symbol'] == sym and o['side'] == 'sell':
                if self.live:
                    try:                     # 한 건 취소가 실패해도(이미 취소·체결됨 등) 손절 주문은 계속 진행
                        self.k.cancel(o['odno'], sym, o['excg'], o['qty_left'])
                    except KISError as e:
                        log(f'  {sym} 주문 취소 실패(계속 진행): {str(e)[:60]}')
                log(f'  {"[연습] " if not self.live else ""}{sym} 걸어 둔 매도 취소')

    def entry_dates(self, today):
        """보유 종목의 매수 체결일(현지) — 최근 14일 체결 내역에서 가장 최근 매수"""
        if not self.has_keys:
            return {}
        d0 = (today - timedelta(days=14)).strftime('%Y%m%d')
        out = {}
        for f in self.k.fills(d0, today.strftime('%Y%m%d')):
            if f['side'] == 'buy' and f['date']:
                d = datetime.strptime(f['date'], '%Y%m%d').date()
                out[f['symbol']] = max(out.get(f['symbol'], d), d)
        return out


# ─── 마감 전: 만기 매도 + 새 매수 ─────────────────────────────────────────────
def run_preclose(b, now=None):
    now = now or now_et(); today = now.date(); ts = today.strftime('%Y-%m-%d')
    if not is_us_trading_day(today):
        log('  오늘은 미국 휴장일 → 종료'); return
    hm = now.hour * 60 + now.minute
    if not (15 * 60 + 40 <= hm <= 15 * 60 + 49):
        log(f'  ET {now:%H:%M} — 15:40~15:49 밖이라 주문하지 않음'); return
    try:                                                  # 조기 마감일(13:00) 등 장이 이미 닫혔으면 아무것도 안 함
        import alpaca_data
        if alpaca_data.have_keys() and alpaca_data.clock().get('is_open') is False:
            log('  장이 이미 닫혀 있음(조기 마감일 등) → 주문하지 않음'); return
    except Exception:
        pass
    hold = b.holdings(); orders = b.open_orders(); entries = b.entry_dates(today)

    # 1) 2거래일째 종목 → 종가 매도
    exiting = set()
    for h in hold:
        d0 = entries.get(h['symbol'])
        # 걸어 둔 익절 주문이 있으면 증권사가 '팔 수 있는 수량'을 0으로 보여 줌 → 보유 수량(qty)으로 판단하고, 먼저 취소한 뒤 판다
        # (2026-11-02 CRVO: 익절 주문 때문에 sellable=0 이라 만기 매도를 건너뛴 버그)
        if d0 is None or trading_days_after(d0, today) < MAX_HOLD or h['qty'] <= 0:
            continue
        exiting.add(h['symbol'])
        b.cancel_sells(h['symbol'], orders); time.sleep(2 if b.live else 0)
        qty = h['qty']
        try:
            b.order('sell', h['symbol'], h['excg'], qty, 0, '33', '2일 만기' if trading_days_after(d0, today) == MAX_HOLD else '만기 지남')
        except KISError as e:
            px = b.price(h['symbol'], h['excg']) or h['price']
            log(f'  MOC 거부({str(e)[:40]}) → 지정가로')
            try:
                b.order('sell', h['symbol'], h['excg'], qty, round_px(px * 0.97), '00', '2일 만기')
            except KISError as e2:
                log(f'  {h["symbol"]} 만기 매도 실패: {str(e2)[:60]}')
                if os.environ.get('GITHUB_ACTIONS'): print(f'::warning title=expiry::{h["symbol"]} 만기 매도 실패: {str(e2)[:80]}')

    # 2) 새 신호 매수
    sigs = todays_signals(ts)
    if not sigs:
        log('  오늘 마감 전 신호 없음 → 매수 없음'); return
    if PAUSE:
        log('  BOT_PAUSE=1 → 새 매수 중지'); return
    ok, msg = live_check()
    if msg:
        log('  ' + msg)
    if not ok:
        return
    held = {h['symbol'] for h in hold} | {o['symbol'] for o in orders if o['side'] == 'buy'}   # 이미 낸 매수 주문(아직 미체결)도 보유로 침 — 두 번 사지 않게
    hold_val = sum(h['qty'] * (h['price'] or h['avg']) for h in hold)
    ex0 = exchange_of(sigs[0][0]); px0 = b.price(sigs[0][0], ex0) or sigs[0][1] or 1.0
    cash = b.cash(sigs[0][0], ex0, px0)
    equity = cash + hold_val
    if START_EQ > 0 and equity < START_EQ * (1 - MAX_DD):
        log(f'  계좌가 시작 대비 −{MAX_DD*100:.0f}% 아래 → 새 매수 중지', f'  계좌 {equity:,.0f} < 시작 {START_EQ:,.0f} × {1-MAX_DD:.2f} → 새 매수 중지'); return
    slots = MAX_POS - (len(held) - len(exiting))
    # 살 후보: 이미 보유·주문 중이 아닌 신호, 빈자리·하루 한도 안에서
    room = max(0, min(MAX_NEW, slots))
    pool = []   # 자리 수와 상관없이 일단 가격까지 모음 — 비싸서 빠지는 종목이 생기면 다음 신호가 그 자리를 채우게 (11/19 SNEX 빠지고 UPLD 못 산 문제)
    for sym, px1530 in sigs:
        if sym in held:
            log(f'  {sym} 이미 보유 → 건너뜀'); continue
        ex = exchange_of(sym)
        px = b.price(sym, ex) or px1530
        if not px:
            log(f'  {sym} 가격 없음 → 건너뜀'); continue
        pool.append([sym, ex, px, round_px(px * (1 + LOC_CAP), up=True)])
    cands = pool[:room]
    for c in pool[room:]:
        log(f'  자리 없음 → {c[0]} 건너뜀')
    if SIZING == 'split':
        # 그날 쓸 수 있는 현금을 살 종목 수로 똑같이 나눔. 1주도 못 사는 종목(비싼 것부터)은 빼고, 빈자리는 다음 신호로 채운 뒤 다시 나눔
        while cands and min(cash / len(cands), cash) < max(c[3] for c in cands):
            drop = max(cands, key=lambda c: c[3]); cands.remove(drop); pool.remove(drop)
            log(f'  {drop[0]} 나눈 금액으로 1주도 못 삼 → 건너뜀')
            nxt = [c for c in pool if c not in cands]
            if nxt and len(cands) < room:
                cands.append(nxt[0]); log(f'  빈자리 → {nxt[0][0]} 추가')
        per = cash / len(cands) if cands else 0.0
        log(f'  신호 {len(sigs)}종목 · 살 종목 {len(cands)} · 현금을 {len(cands)}등분', f'  현금 {cash:,.2f} ÷ {len(cands)} = 종목당 {per:,.2f} (계좌 {equity:,.2f})')
    else:
        per = equity * POS_PCT
        log(f'  신호 {len(sigs)}종목 · 빈자리 {max(slots, 0)}', f'  신호 {len(sigs)} · 빈자리 {slots} · 계좌 {equity:,.0f} · 종목당 {per:,.0f} · 현금 {cash:,.0f}')
    qtys = {c[0]: math.floor(min(per, cash) / c[3]) for c in cands}
    if SIZING == 'split' and cands:
        # 주식은 1주 단위라 나누고 남는 돈이 생김 → 남은 돈으로 금액이 가장 적게 담긴 종목부터 1주씩 더 (11/19 현금이 $15 남은 문제)
        left = cash - sum(qtys[c[0]] * c[3] for c in cands)
        while True:
            fit = [c for c in cands if c[3] <= left + 1e-9]
            if not fit:
                break
            c = min(fit, key=lambda c: (qtys[c[0]] * c[3], c[3]))
            qtys[c[0]] += 1; left -= c[3]
    for sym, ex, px, lim in cands:
        qty = qtys[sym] if SIZING == 'split' else math.floor(min(per, cash) / lim)
        qty = min(qty, math.floor(cash / lim + 1e-9))
        if qty < 1:
            log(f'  {sym} 살 돈 부족 → 건너뜀'); continue
        used = lim
        try:
            b.order('buy', sym, ex, qty, lim, '34', '신호 종가 매수')
        except KISError as e:
            log(f'  LOC 거부({str(e)[:40]}) → 지정가로')
            try:
                used = round_px(px * 1.01, up=True)
                b.order('buy', sym, ex, qty, used, '00', '신호 매수')
            except KISError as e2:
                log(f'  {sym} 매수 실패: {str(e2)[:60]}'); continue
        if b.live and equity > 0:
            live_record_order(ts, sym, qty * used / equity * 100, used)
        cash -= qty * lim


# ─── 장중: 익절 주문 걸기 + 손절 감시 ─────────────────────────────────────────
def place_take_profits(b):
    """+5% 익절 지정가. 이미 목표보다 높게 거래 중이면(갭 상승) 현재가 −1% 로 바로 팔리게 건다
    (현재가와 너무 먼 지정가는 증권사가 거부할 수 있음 — 2026-10-27 BRAI 사례). 감시 루프에서 5분마다 다시 불러 빠진 주문을 채운다."""
    hold = b.holdings(); orders = b.open_orders()
    has_sell = {o['symbol'] for o in orders if o['side'] == 'sell'}
    gh = os.environ.get('GITHUB_ACTIONS')
    for h in hold:
        if h['symbol'] in has_sell or h['avg'] <= 0:
            continue
        if h['sellable'] <= 0:
            if gh: print(f'::notice title=take-profit::{h["symbol"]} 팔 수 있는 수량 0 → 익절 주문 못 검(다음 확인 때 다시)')
            continue
        tgt = round_px(h['avg'] * (1 + TP) + 1e-9)
        px = b.price(h['symbol'], h['excg'])
        lim, why = tgt, '+5% 익절 주문'
        if px and px >= tgt:
            # 현재가 −1% 로 바로 팔리게 하되, 목표가(+5%)보다 낮게는 걸지 않음 (11/3 XTND: 목표 바로 위에서 −1% 해서 +3.85% 에 팔린 문제)
            lim, why = max(tgt, round_px(px * 0.99)), f'목표 이미 넘음({px / h["avg"] * 100 - 100:+.1f}%) → 현재가 근처 매도'
        try:
            b.order('sell', h['symbol'], h['excg'], h['sellable'], lim, '00', why)
            if gh: print(f'::notice title=take-profit::{h["symbol"]} 익절 매도 주문 접수 — {why}')
        except KISError as e:
            msg = f'  {h["symbol"]} 익절 주문 실패: {str(e)[:80]}'
            log(msg)
            if gh:
                print(f'::warning title=take-profit::{msg.strip()}')
    return hold


KST = timezone(timedelta(hours=9))


def ext_session(now=None):
    """지금이 본장 밖 어느 시간대인지: 'after'(장후 16:00~16:55 ET) · 'day'(주간거래, 한국 10:00~16:50) · 'pre'(장전 04:00~09:20 ET) · None.
    한국투자 안내 기준: 주간 10:00~18:00(서머타임 ~17:00), 프리 18:00~23:30, 애프터 06:00~07:00(연장 신청 안 한 기본값)."""
    n = now or now_et(); t = n.hour * 60 + n.minute
    if n.weekday() < 5 and is_us_trading_day(n.date()):
        if 16 * 60 <= t < 16 * 60 + 55: return 'after'
        if 4 * 60 <= t < 9 * 60 + 20: return 'pre'
    k = n.astimezone(KST); tk = k.hour * 60 + k.minute
    if k.weekday() < 5 and is_us_trading_day(k.date()) and 10 * 60 <= tk < 16 * 60 + 50:   # 그날 밤 미국장이 열리는 날만
        return 'day'
    return None


def ext_target(avg):
    return round_px(avg * (1 + EXT_TP) - 1e-9, up=True)


def read_retry(fn, live=True, tries=4, wait=30):
    """조회(잔고·미체결)만 다시 시도한다. 주문은 다시 보내지 않는다 — 응답만 늦고 주문은 들어갔을 수 있어서(중복 주문 방지)."""
    for a in range(tries):
        try:
            return fn()
        except KISError as e:
            if a + 1 >= tries:
                raise
            print(f'  조회 실패({str(e)[:60]}) → {wait}초 뒤 다시 ({a + 1}/{tries - 1})')
            time.sleep(wait if live else 0)


def run_ext(b, now=None):
    """본장 밖 시간에 보유 종목마다 '산 가격 +15%' 지정가 매도를 걸어 둔다. 그 가격 위로 거래되면 팔린다.
    주문은 시간대가 끝나면 증권사가 지움(주간·장후). 장전 주문은 본장으로 넘어가므로 감시 작업이 09:30 에 지우고 +5% 익절로 바꾼다."""
    ses = ext_session(now); gh = os.environ.get('GITHUB_ACTIONS')
    if not ses:
        log('  지금은 본장 밖 거래 시간이 아님 → 종료'); return
    name = {'after': '장후', 'day': '주간거래', 'pre': '장전'}[ses]
    tries = 3 if ses == 'after' else 1        # 장후: 방금 마감에 산 종목이 잔고에 잡힐 때까지 조금 기다림
    done = set()
    for a in range(tries):
        # 잔고·미체결 조회가 한국투자 시간 초과로 실패하면 조금 쉬고 다시 (2026-12-23·12-29: 여기서 작업이 통째로 죽어 그 시간대 +15% 주문이 안 걸렸다)
        hold = read_retry(b.holdings, b.live); has_sell = {o['symbol'] for o in read_retry(b.open_orders, b.live) if o['side'] == 'sell'}
        todo = [h for h in hold if h['symbol'] not in done and h['symbol'] not in has_sell and h['avg'] > 0]
        for h in todo:
            if h['sellable'] <= 0:
                continue
            tgt = ext_target(h['avg']); why = f'{name} +{EXT_TP * 100:.0f}% 매도'
            try:
                if ses == 'day': b.order_day('sell', h['symbol'], h['excg'], h['sellable'], tgt, why)
                else: b.order('sell', h['symbol'], h['excg'], h['sellable'], tgt, '00', why)
                done.add(h['symbol'])
                if gh: print(f'::notice title=ext-sell::{h["symbol"]} {why} 주문 접수')
            except KISError as e:
                msg = f'  {h["symbol"]} {why} 주문 실패: {str(e)[:80]}'; log(msg)
                if gh: print(f'::warning title=ext-sell::{msg.strip()}')
        if a + 1 < tries and b.live:
            time.sleep(300)
    log(f'  {name}: +{EXT_TP * 100:.0f}% 매도 {len(done)}건 걸어 둠')
    if b.live and os.environ.get('GITHUB_ACTIONS'):
        watch_ext(b, ses)


def record_and_commit(b, msg, tries=3):
    """계좌를 조회해 기록을 고치고 저장소에 올린다. 한국투자 응답이 늦으면(ConnectTimeout 등) 조금 쉬었다 다시. 됐으면 True"""
    for i in range(tries):
        try:
            run_record(b); live_commit(msg); return True
        except Exception as e:
            print(f'  기록 갱신 실패({i + 1}/{tries}):', type(e).__name__, str(e)[:80])
            time.sleep(20)
    return False


def watch_ext(b, ses, max_minutes=330, poll=120, every=600):
    """본장 밖 시간대가 끝날 때까지 2분마다 보유 종목을 확인하고, 바뀌면 바로 기록을 올린다. 주문은 내지 않는다 — 보고 기록만.
    - 시작하자마자 한 번 기록(마감에 산 종목이 앱에 바로 나오게. 2026-12-22 LGVN: 마감 뒤 기록이 한국투자 시간 초과로 실패해
      산 종목이 앱에 안 나왔고, 다시 시도하는 곳이 없었다)
    - 바뀐 게 없어도 10분마다 한 번(앱의 '계좌 확인 시각'이 오래되지 않게), 실패하면 다음 2분 뒤에 다시"""
    start = time.time(); prev = _held_set(b)
    ok = record_and_commit(b, f'live: {now_et():%Y-%m-%d %H:%M} ET 본장 밖 갱신'); last = time.time()
    while prev and ext_session() == ses:
        if time.time() - start > max_minutes * 60:
            log('  작업 시간 한도 → 다음 작업으로 넘김'); redispatch('bot_ext.yml'); return
        time.sleep(poll)
        cur = _held_set(b)
        if cur is None:
            continue
        if cur != prev or not ok or time.time() - last > every:
            if cur != prev: log('  보유 종목이 바뀜 → 기록 갱신')
            ok = record_and_commit(b, f'live: {now_et():%Y-%m-%d %H:%M} ET 본장 밖 갱신', tries=1); last = time.time()
            prev = cur
    if not ok:
        record_and_commit(b, f'live: {now_et():%Y-%m-%d %H:%M} ET 본장 밖 갱신')
    log('  본장 밖 지켜보기 끝')


def cancel_ext_sells(b, only=None):
    """장전에 걸어 둔 본장 밖 매도가 본장에 남아 있으면 지운다 — 남아 있으면 +5% 익절 주문을 못 건다.
    가격이 '지금 설정값(+15%)과 정확히 같은지'로 고르지 않는다: 2026-12-14 에 기준을 +20%→+15% 로 바꾼 날, 앞서 걸린 +20% 주문을
    못 알아보고 남겨 둬서 그날 익절 주문이 안 걸렸다. → 본장 시작 때 남아 있는, 평균가보다 8% 넘게 높은 매도 주문은 모두 지운다
    (본장 익절 +5% 주문은 그보다 낮아서 남는다. 갭 상승 때 봇이 건 높은 매도가 지워져도 바로 다음 줄에서 다시 건다).
    only: 주문번호 묶음 — 주면 그 주문만 다시 시도(봇이 본장에서 새로 건 주문은 건드리지 않게). 반환: 지우려 한 주문번호들"""
    hold = {h['symbol']: h for h in b.holdings()}; orders = b.open_orders(); hit = set()
    for o in orders:
        h = hold.get(o['symbol'])
        if o['side'] != 'sell' or not h or h['avg'] <= 0:
            continue
        if (only is None and o['price'] >= h['avg'] * (1 + min(0.08, EXT_TP - 0.02))) or (only is not None and o['odno'] in only):
            b.cancel_sells(o['symbol'], [o]); hit.add(o['odno'])
    if hit and b.live:
        time.sleep(2)
    return hit


def check_stops(b):
    """−20% 이하면 걸어 둔 매도 취소 → 현재가 −3% 지정가, 20초 뒤 남아 있으면 −7%"""
    hold = b.holdings()
    for h in hold:
        if h['avg'] <= 0:
            continue
        px = b.price(h['symbol'], h['excg']) or h['price']
        if not px or px > h['avg'] * (1 + SL):
            continue
        log(f'  ▼ {h["symbol"]} {px / h["avg"] * 100 - 100:+.1f}% → 손절', f'  ▼ {h["symbol"]} 현재 {px} / 평균 {h["avg"]} → 손절')
        sell_now(b, h, px, '−20% 손절')
    return hold


def sell_now(b, h, px, why):
    """걸어 둔 매도를 지우고 바로 판다: 현재가 −3% 지정가, 20초 뒤 남아 있으면 −7%. 다 팔렸으면 True"""
    b.cancel_sells(h['symbol']); time.sleep(1 if b.live else 0)
    qty = h['qty']
    for disc in (0.97, 0.93):
        try:
            b.order('sell', h['symbol'], h['excg'], qty, round_px(px * disc), '00', why)
        except KISError as e:
            log(f'  {why} 주문 실패: {str(e)[:60]}'); return False
        if not b.live:
            return True
        time.sleep(20)
        left = next((x['qty'] for x in b.holdings() if x['symbol'] == h['symbol']), 0)
        if left <= 0:
            return True
        b.cancel_sells(h['symbol']); time.sleep(1)
        qty = left; px = b.price(h['symbol'], h['excg']) or px
    return False


def expire_early(b, today):
    """15:40 — 2거래일째 종목을 마감가(MOC)를 기다리지 않고 지금 판다. 2026-12-17 사용자 결정.
    마감가 매도는 판 돈이 마감 뒤에야 들어와서 같은 날 15:46 새 매수에 못 썼다(12-16: BALY 만기 → DUKR 1주만 삼).
    과거 신호 161건: 한 건당 평균 +2.21% → +2.10~2.17%(조금 낮음), 계좌는 돈이 하루 안 쉬어 조금 높음.
    여기서 못 판 종목은 15:46 마감 전 작업이 예전처럼 마감가(MOC)로 판다."""
    try:
        import alpaca_data
        if alpaca_data.have_keys() and alpaca_data.clock().get('is_open') is False:
            log('  장이 닫혀 있음(조기 마감일 등) → 만기 매도 안 함'); return []
    except Exception:
        pass
    entries = b.entry_dates(today); sold = []; gh = os.environ.get('GITHUB_ACTIONS')
    for h in b.holdings():
        d0 = entries.get(h['symbol'])
        if d0 is None or trading_days_after(d0, today) < MAX_HOLD or h['qty'] <= 0:
            continue
        px = b.price(h['symbol'], h['excg']) or h['price']
        if not px:
            continue
        ok = sell_now(b, h, px, '2일 만기(15:40)')
        sold.append(h['symbol'])
        if gh: print(f'::notice title=expiry::{h["symbol"]} 15:40 만기 매도 {"완료" if ok else "주문 — 남으면 마감가로"}')
    return sold


def redispatch(wf='bot_monitor.yml'):
    """GitHub Actions 한 작업은 6시간까지라, 다 못 했으면 같은 워크플로를 다시 띄운다"""
    repo, tok = os.environ.get('GITHUB_REPOSITORY'), os.environ.get('GITHUB_TOKEN')
    if not (repo and tok):
        return
    try:
        r = requests.post(f'https://api.github.com/repos/{repo}/actions/workflows/{wf}/dispatches', timeout=20,
                          headers={'Authorization': f'Bearer {tok}', 'Accept': 'application/vnd.github+json'}, json={'ref': 'main'})
        print('  다음 감시 작업 예약:', r.status_code)
    except Exception as e:
        print('  다음 감시 작업 예약 실패:', type(e).__name__)


def live_commit(msg):
    """장중 실매매 기록을 저장소에 바로 올림(앱 '성적 → 실제 매매'가 장중에도 갱신되게). GitHub Actions 에서만."""
    if not os.environ.get('GITHUB_ACTIONS'):
        return
    import subprocess
    run = lambda *a: subprocess.run(list(a), capture_output=True, text=True)
    run('git', 'config', 'user.name', 'github-actions[bot]'); run('git', 'config', 'user.email', 'github-actions[bot]@users.noreply.github.com')
    run('git', 'add', LIVE_FILE, ACCT_FILE, NAMES_FILE, STAMP_FILE)
    if run('git', 'diff', '--staged', '--quiet').returncode == 0:
        return
    run('git', 'commit', '-m', msg)
    for _ in range(4):
        if run('git', 'pull', '--rebase', 'origin', 'main').returncode == 0 and run('git', 'push', 'origin', 'HEAD:main').returncode == 0:
            print('  실매매 기록 올림'); return
        run('git', 'rebase', '--abort'); time.sleep(5)
    print('  실매매 기록 올리기 실패(다음에 다시)')


def _held_set(b):
    try:
        return {h['symbol'] for h in b.holdings()}
    except KISError:
        return None


def run_monitor(b, max_minutes=350):
    start = time.time(); n0 = now_et(); today = n0.date()
    if not is_us_trading_day(today):
        log('  오늘은 미국 휴장일 → 종료'); return
    end = n0.replace(hour=15, minute=40, second=0, microsecond=0)
    if n0 >= end:
        log('  15:40 ET 지남 → 종료'); return
    open_t = n0.replace(hour=9, minute=30, second=30, microsecond=0)
    sleep_until(open_t)
    log(f'  감시 시작 ET {now_et():%H:%M}')
    ext_left = set()
    try:
        ext_left = cancel_ext_sells(b)
    except KISError as e:
        print('  장전 매도 정리 실패:', str(e)[:80])
    try:                                       # 여기서 한국투자 시간 초과가 나면 감시가 통째로 죽었다(2026-12-21) → 넘어가고 1분 뒤 확인 때 다시 건다
        place_take_profits(b)
    except KISError as e:
        print('  익절 주문 걸기 실패(1분 뒤 다시):', str(e)[:80])
    prev = _held_set(b); last_rec = time.time()
    nxt = max(now_et(), n0.replace(hour=9, minute=31, second=5, microsecond=0))
    while True:
        sleep_until(nxt)
        if now_et() >= end:
            try:
                expire_early(b, today)
            except KISError as e:
                print('  15:40 만기 매도 실패:', str(e)[:80])
            log('  15:40 ET — 감시 끝 (못 판 만기 종목과 새 매수는 마감 전 작업이 처리)'); return
        try:
            if ext_left and now_et() < open_t + timedelta(minutes=5):
                cancel_ext_sells(b, ext_left)    # 09:30 에 못 지웠으면(취소 실패 등) 처음 5분 동안 그 주문만 다시 시도
            check_stops(b)
            place_take_profits(b)      # 빠진 익절 주문(거부·실패·갭 상승) 다시 걸기 — 이미 걸려 있으면 건너뜀
        except KISError as e:
            print('  확인 실패:', str(e)[:80])
        # 팔린 종목이 생겼거나 5분마다 → 실매매 기록 갱신해서 앱에 바로 반영 (2026-11-04 30분→5분)
        try:
            cur = _held_set(b)
            if b.live and os.path.exists(LIVE_FILE) and ((cur is not None and prev is not None and cur != prev) or time.time() - last_rec > 300):
                time.sleep(20)                 # 체결 내역 반영 대기
                run_record(b); live_commit(f'live: {now_et():%Y-%m-%d %H:%M} ET 장중 갱신')
                last_rec = time.time()
            if cur is not None:
                prev = cur
        except Exception as e:
            print('  장중 기록 갱신 실패:', type(e).__name__, str(e)[:60])
        if (time.time() - start) / 60 > max_minutes:
            log('  작업 시간 한도 → 다음 작업으로 넘김'); redispatch(); return
        nxt = nxt + timedelta(minutes=POLL_MIN)


def run_status(b):
    today = now_et().date(); hold = b.holdings(); entries = b.entry_dates(today)
    if not hold:
        log('  보유 없음'); return
    for h in hold:
        d0 = entries.get(h['symbol']); n = trading_days_after(d0, today) if d0 else '?'
        r = (h['price'] / h['avg'] - 1) * 100 if h['avg'] else 0
        log(f'  {h["symbol"]} {n}/{MAX_HOLD}일 {r:+.1f}%', f'  {h["symbol"]} {h["qty"]}주 평균 {h["avg"]} 현재 {h["price"]} {n}/{MAX_HOLD}일 {r:+.1f}%')


def run_check(b):
    """연결 확인 — 조회만 하고 주문은 하지 않는다. 금액은 출력하지 않는다."""
    k = b.k
    if not b.has_keys:
        print('  ✗ 키가 비어 있음 — Secrets 이름(KIS_APP_KEY / KIS_APP_SECRET / KIS_ACCOUNT)과 계좌번호 10자리 확인'); raise SystemExit(1)
    ok = True
    def step(name, fn):
        nonlocal ok
        try:
            msg = f'✓ {name}: {fn()}'
        except Exception as e:
            ok = False; msg = f'✗ {name}: {str(e)[:120]}'
        print('  ' + msg)
        if os.environ.get('GITHUB_ACTIONS'):
            print(f'::notice title=check::{msg}')        # 결과를 실행 요약(annotation)에도 남김 — 금액 없음
    step('토큰 발급(앱키·시크릿)', lambda: '성공' if k.auth() else '실패')
    step('미국 주식 현재가(SPY)', lambda: '받음' if k.price('SPY', 'AMEX') else '값 없음 — 해외 시세 신청 확인')
    step('잔고 조회(계좌번호)', lambda: f'보유 {len(k.balance())}종목')
    step('주문가능금액', lambda: '있음' if k.buying_power('SPY', 'AMEX', 500) > 0 else '0 — 입금·통합증거금·환전 확인')
    step('미체결 조회', lambda: f'{len(k.open_orders())}건')
    def detail():
        oo = k.open_orders(); out = []
        for h in k.balance():
            px = k.price(h['symbol'], h['excg']) or h['price']
            pct = f'{(px / h["avg"] - 1) * 100:+.1f}%' if h['avg'] and px else '?'
            so = [o for o in oo if o['symbol'] == h['symbol'] and o['side'] == 'sell']; sells = len(so)
            at = ' (' + ', '.join(f'${o["price"]:.2f} = 평균 {(o["price"] / h["avg"] - 1) * 100:+.1f}%' for o in so if h['avg']) + ')' if so else ''
            out.append(f'{h["symbol"]} 평균 ${h["avg"]:.4f} · 현재 ${px:.4f} ({pct}) · 팔 수 있음 {"예" if h["sellable"] > 0 else "아니오"} · 걸린 매도 {sells}건{at}')
        return ' / '.join(out) or '없음'
    step('보유 상세(금액·수량 없음)', detail)
    def cash_detail():
        o2, o3 = k.present_balance()
        usd = [x for x in o2 if (x.get('crcy_cd') or '') == 'USD']
        keys2 = ('crcy_cd', 'frcr_dncl_amt_2', 'frcr_drwg_psbl_amt_1', 'frst_bltn_exrt', 'frcr_evlu_amt2')
        keys3 = ('tot_asst_amt', 'tot_dncl_amt', 'wdrw_psbl_tot_amt', 'frcr_evlu_tota', 'evlu_amt_smtl_amt', 'tot_frcr_cblc_smtl')
        a = ' | '.join(', '.join(f'{k_}={x.get(k_)}' for k_ in keys2 if k_ in x) for x in (usd or o2[:2]))
        b_ = ', '.join(f'{k_}={o3.get(k_)}' for k_ in keys3 if k_ in o3)
        return f'USD: {a or "없음"} / 합계: {b_ or "없음"} / 주문가능(USD)={k.buying_power("SPY", "AMEX", 500)}'
    step('현금 상세(금액 공개 — 사용자 결정)', cash_detail)
    def krw_detail():
        o = k.psamount_raw(); a = ', '.join(f'{x}={o.get(x)}' for x in ('ord_psbl_frcr_amt', 'ovrs_ord_psbl_amt', 'frcr_ord_psbl_amt1', 'echm_af_ord_psbl_amt', 'sll_ruse_psbl_amt', 'exrt'))
        m = [x for x in k.foreign_margin() if any(float(x.get(c) or 0) for c in ('frcr_dncl_amt1', 'frcr_ord_psbl_amt1', 'itgr_ord_psbl_amt', 'ustl_sll_amt'))]
        b_ = ' | '.join(', '.join(f'{c}={x.get(c)}' for c in ('natn_name', 'crcy_cd', 'frcr_dncl_amt1', 'ustl_buy_amt', 'ustl_sll_amt', 'frcr_gnrl_ord_psbl_amt', 'frcr_ord_psbl_amt1', 'itgr_ord_psbl_amt', 'bass_exrt') if c in x) for x in m[:4])
        return f'매수가능: {a} / 증거금: {b_ or "없음"}'
    step('원화 환산 상세', krw_detail)
    def today_fills():
        d = now_et().strftime('%Y%m%d'); y = (now_et() - timedelta(days=4)).strftime('%Y%m%d')
        f = k.fills(y, d)
        return ', '.join(f'{x["date"]} {x["symbol"]} {"매수" if x["side"] == "buy" else "매도"}' for x in f) or '없음'
    step('최근 체결(최근 4일, 금액·수량 없음)', today_fills)
    print('\n결과:', '✓ 연결 정상 (주문은 하지 않았어요)' if ok else '✗ 위 실패 항목 확인')
    if not ok:
        raise SystemExit(1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('cmd', choices=['preclose', 'monitor', 'status', 'check', 'record', 'ext'])
    a = ap.parse_args()
    print(f'봇 {a.cmd} · 모드 {MODE}{" · 새 매수 중지" if PAUSE else ""} · ET {now_et():%Y-%m-%d %H:%M}')
    if MODE == 'off':
        print('  BOT_MODE=off → 아무것도 하지 않음'); return
    b = Broker()
    if not b.has_keys:
        print('  KIS 키 없음 → 계좌 조회 없이 연습만')
    try:
        {'preclose': run_preclose, 'monitor': run_monitor, 'status': run_status, 'check': run_check, 'record': run_record, 'ext': run_ext}[a.cmd](b)
    finally:
        flush_notes(a.cmd)


if __name__ == '__main__':
    main()
