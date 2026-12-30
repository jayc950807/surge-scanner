#!/usr/bin/env python3
"""
지금 봇(core/bot.py)이 하는 그대로 과거 신호를 1분 단위로 따라가는 시뮬레이션 — 앱 '현황 → 시뮬레이션'에 쓰임. 주문·계좌와는 무관.
규칙 숫자(+5% · +15% · −20% · 2일 · +3% 한도 · 최대 10종목)는 bot.py 에서 그대로 가져온다 → 봇을 바꾸면 여기도 같이 바뀐다.

하루 흐름 (뉴욕 시각, bot.py 와 같게)
  04:03~09:30  장전: 보유 종목마다 '산 가격 +15%' 지정가 매도가 걸려 있음(봇이 04:02 에 주문)
  09:30:30     장전 주문을 지우고 +5% 지정가 매도. 시작 가격이 이미 +5% 위면 max(+5% 가격, 시작가 −1%) 에 매도(안 팔린 것은 그 가격에 걸린 채로 남음)
  09:31~15:39  1분마다 현재가가 산 가격 −20% 이하면 바로 매도
  15:40        산 뒤 2거래일째면 현재가에 매도 → 이 돈은 15:46 매수에 쓰임
  15:46        그날 신호를 삼: 15:46 가격 ×1.03(센트 올림) 한도의 종가 주문. 종가가 한도보다 높으면 안 사짐.
               현금을 종목 수로 똑같이 나누고(1주 단위, 수량은 한도가 기준), 남는 돈으로 적게 담긴 종목부터 1주씩 더.
  16:09~17:00  장후: 보유 종목(방금 산 것 포함)에 +15% 지정가 매도(봇이 16:08 에 주문)
  20:04~04:00  한국 낮 주간거래(여름에는 21:04 부터): +15% 지정가 매도(봇이 한국 10:03 에 주문)
  조기 마감일(13:00 폐장)에는 15:40 만기 매도도, 새 매수도 하지 않는다(봇이 '장이 닫혀 있음'으로 건너뜀).

체결 가정 — 실제 계좌의 체결 65건과 하나씩 대조해서 정함 (2026-12-30)
  · 매수가: 종가 경매 체결(16:00 봉)이 있던 날은 공식 종가(실제 60건 전부 일치). 없던 날은 마지막 거래가
    (경매가 없던 날의 실제 주문 6건: 5건 체결 — 마지막 거래가보다 평균 2.8% 싸게, 1건 미체결).
  · 지정가 매도(+5%, +15%): 그 분의 고가가 지정가보다 높으면 체결, 가격은 지정가(실제 +5% 익절 32건 중 29건이 같은 날 같은 가격).
    수량이 있으면 '지정가 위에서 거래된 양'만큼만 팔린다 — 100만 원 규모에서는 얇은 거래 한 번으로 전부 팔리지 않는다.
  · 09:30 봉: 주문이 30초에 들어가므로 시가가 목표 위면 '현재가 −1%' 매도(실제 13건과 평균 0.5% 차이, 시뮬레이션이 낮게),
    아니면 그 봉이 목표 위에서 끝났을 때만 체결.
  · 손절·만기처럼 바로 파는 주문: 현재가보다 SLIP(만기 1%) · SLIP×1.5(손절 1.5%) 불리하게 (실제 손절 3건 평균 1.4%).
  · 수수료: 매수 0.25% · 매도 0.29% (한국투자 체결 내역·기간손익과 계좌 현금 변화를 맞춰서 확인한 값, 2026-12-30).
  · 한국 낮 주간거래(한국 10:04 ~ 뉴욕 04:00)의 +15% 매도: 야간 거래소(Blue Ocean) 1분봉(Alpaca feed=boats)으로 같은 방식으로 판정.
  · 보유 중 액면분할·병합이 있으면 그 뒤 가격을 분할 전 기준으로 되돌려서 본다(가짜 급등·급락 방지).
  알려진 한계: 1분봉에는 100주 미만 거래가 가격에 안 잡힌다. 실제로는 그런 거래로 본장 밖 +15% 가 체결된 적이 있다(2026-12-18 BVC).
              → 본장 밖 매도는 실제보다 적게 잡히는 쪽이다.

신호 (core/build_sim_data.py 가 스캐너 코드 그대로 과거 날짜마다 다시 만든 것 — data/preclose_rescan.csv)
  검증: 저장소의 실제 캐시·분할 표로 다시 돌리면 2026-10-26 뒤 실제 마감 전 신호 97건(전략별 120행)이 전부 똑같이 나온다.
  · live (기본): 2026-10-26 전은 'raw'(분할 정보 없이도 나오는 신호), 그 뒤는 실제 기록. 지금 스캐너는 분할 표가 대부분 비어 있어
    주식 병합 직후 종목의 신호를 거의 못 낸다(2026-10 말~) — 그 상태에 가장 가까운 것.
  · fix: 분할 정보를 전부 반영했을 때의 신호(병합 직후 종목 포함).
  다시 만든 날(data/preclose_rescan.json 의 through) 뒤의 날짜는 실제 기록(data/signal_*.csv)을 이어 붙인다.

출력: data/sim_realistic.csv(신호별 결과) · data/sim_equity.csv(날짜별 잔고) · data/sim_realistic.json(요약)
실행: python core/sim_realistic.py            (Alpaca 에서 1분봉을 받아 계산 — GitHub Actions)
      SIM_DATA=/path python core/sim_realistic.py   (build_sim_data.py 가 저장한 폴더로 계산 — 검증용)
"""
import os, sys, math, json, glob
import numpy as np, pandas as pd
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(__file__))
from kis import round_px
from bot import TP, SL, MAX_HOLD, LOC_CAP, EXT_TP, MAX_POS, MAX_NEW, MAX_DD
from shared_config import is_us_trading_day

FEE_BUY = 0.0025                                     # 매수 수수료 0.25% — 실제 계좌의 현금 변화와 체결 내역을 맞춰 보면 1센트 안에서 맞음(2026-12-18~12-23)
FEE_SELL = 0.0029                                    # 매도 제비용 0.29% — 한국투자 기간손익의 제비용 ÷ 매도 금액, 100달러 넘는 매도 5건 합계(본장·장전 0.25%, 장후 1건 0.46%)
FEE = None                                           # 숫자를 주면 양쪽에 같은 비율(민감도·테스트용)
SLIP = float(os.environ.get('SIM_SLIP', '0.01'))     # 15:40 만기처럼 '지금 바로' 팔 때 현재가보다 불리한 정도
SLIP_SL_X = 1.5                                      # 손절은 급락 중이라 더 불리: SLIP 의 1.5배(=1.5%). 실제 손절 3건(ATHR·SUPX·IMUX)의 평균 1.4%
HOLD = 0.0055                                        # 주문가능금액 = 현금 ÷ 1.0055 (실제 계좌 2026-12-30: 현금 268.27 → 주문가능 266.80)
LIVE_FROM = '2026-10-26'                             # 실제 마감 전 스캔이 시작된 날
START_KRW = 1_000_000.0; USDKRW = 1350.0             # 100만 원 → 달러(주 수 계산용). 결과는 같은 환율로 다시 원으로 → 환율 변동은 뺀 값
PRE0, PRE1 = 4 * 60 + 3, 9 * 60 + 30                 # 장전 +15% 주문이 살아 있는 시간(분): 04:03 ~ 09:30
AFT0, AFT1 = 16 * 60 + 9, 17 * 60                    # 장후: 16:09 ~ 17:00 (한국투자 기본 애프터마켓이 한국 07:00 까지)
T_BUY = 15 * 60 + 46; T_EXP = 15 * 60 + 40
DAY_END = 4 * 60                                     # 주간거래 끝(뉴욕 04:00 = 한국 18:00, 서머타임 17:00)
KST = timezone(timedelta(hours=9)); NY = ZoneInfo('America/New_York')
WHY = {'held': '이미 보유 중', 'no_slot': '자리 없음(최대 10종목)', 'too_expensive': '나눈 금액으로 1주도 못 삼', 'no_cash': '살 돈 부족', 'no_price': '가격 없음'}


# ─── 신호 ────────────────────────────────────────────────────────────────────
RESCAN = 'data/preclose_rescan.csv'          # core/build_sim_data.py 가 만든 '그날 15:46 에 스캐너가 냈을 신호' (world 열: fix · raw)
RESCAN_META = 'data/preclose_rescan.json'    # {"through": 마지막으로 다시 만든 날}


def _rows(df, src):
    out = []
    for (d, tk), g in df.groupby(['date', 'ticker']):
        p = g['price_1530'].iloc[0]
        out.append(dict(date=d, ticker=tk, n=g['strategy'].nunique(), strategy='+'.join(sorted(g['strategy'].astype(str).unique())),
                        px1530=float(p) if p not in ('', None) else np.nan, src=src))
    return out


def live_signals(sig_glob='data/signal_*.csv', after=''):
    """실제 마감 전 스캔 기록(봇이 실제로 본 것). after: 이 날짜 뒤의 것만"""
    rows = []
    for f in sorted(glob.glob(sig_glob)):
        d = os.path.basename(f)[7:17]
        if d < LIVE_FROM or d <= after:
            continue
        x = pd.read_csv(f, dtype=str, keep_default_na=False)
        if 'scan_type' not in x.columns:
            continue
        x = x[x['scan_type'] == 'preclose'].copy(); x['date'] = d
        if 'price_1530' not in x.columns:
            x['price_1530'] = ''
        rows += _rows(x, 'live')
    return rows


def load_signals(world='fix', rescan_path=RESCAN, sig_glob='data/signal_*.csv', meta_path=RESCAN_META):
    """[date, ticker, n(걸린 전략 수), strategy('1'·'3'·'1+3'), px1530, src] — 봇의 todays_signals 와 같은 순서(n 큰 것 먼저, 그다음 종목명).
    world: 'fix' = 분할 정보를 전부 반영한 신호(스캐너가 뜻한 대로) · 'raw' = 분할 정보가 없을 때도 나오는 신호만
           'live' = 2026-10-26 부터는 실제 기록, 그 전은 raw (지금까지 실제로 돌아간 모습에 가장 가까움)
    다시 만든 날(through) 뒤의 날짜는 실제 기록을 이어 붙인다 → 매일 갱신할 때 다시 만들 필요가 없다."""
    rows = []; through = ''
    if rescan_path and os.path.exists(rescan_path):
        r = pd.read_csv(rescan_path, dtype=str, keep_default_na=False)
        if os.path.exists(meta_path):
            through = json.load(open(meta_path)).get('through', '')
        through = through or (r['date'].max() if len(r) else '')
        w = 'raw' if world == 'live' else world
        x = r[r['world'] == w] if 'world' in r.columns else r
        if world == 'live':
            x = x[x['date'] < LIVE_FROM]; through = min(through, '2026-10-25')
        rows += _rows(x[x['date'] <= through], 'rescan')
    rows += live_signals(sig_glob, after=through)
    s = pd.DataFrame(rows, columns=['date', 'ticker', 'n', 'strategy', 'px1530', 'src'])
    return s.sort_values(['date', 'n', 'ticker'], ascending=[True, False, True]).reset_index(drop=True)


# ─── 달력 ────────────────────────────────────────────────────────────────────
def next_day(d):
    d = d + timedelta(days=1)
    while not is_us_trading_day(d):
        d += timedelta(days=1)
    return d


def trading_days_after(d0, d1):
    """d0 다음 날부터 d1 까지 거래일 수 (bot.trading_days_after 와 같음)"""
    n, d = 0, d0 + timedelta(days=1)
    while d <= d1:
        n += is_us_trading_day(d); d += timedelta(days=1)
    return n


# ─── 한 신호(종목·신호일)의 1분봉 ────────────────────────────────────────────
class Bars:
    """t 는 뉴욕 시각(naive). splits: [(ex_date(date), old_rate, new_rate)] — 신호일 뒤에 효력이 생긴 분할은 그 뒤 가격을 분할 전 기준으로 되돌린다."""
    def __init__(self, df, d0=None, splits=()):
        df = df.sort_values('t').drop_duplicates('t')
        t = pd.DatetimeIndex(df['t'])
        dd = t.normalize(); hm = (t.hour * 60 + t.minute).values
        o, h, l, c, v = (df[k].to_numpy(float).copy() for k in ('o', 'h', 'l', 'c', 'v'))
        self.split_adj = []
        for ex, old, new in splits:
            if d0 is not None and ex > d0 and old > 0 and new > 0:
                m = (dd.date >= ex) if hasattr(dd, 'date') else np.array([x.date() >= ex for x in dd])
                if m.any():
                    f = new / old                                  # 분할 뒤 가격 → 분할 전 기준
                    for a in (o, h, l, c):
                        a[m] *= f
                    v[m] /= f; self.split_adj.append((ex, old, new))
        self.by = {}
        for d in dd.unique():
            m = np.asarray(dd == d)
            self.by[d.date()] = (hm[m], o[m], h[m], l[m], c[m], v[m])

    def day(self, d, lo, hi):
        """그날 lo ≤ 분 ≤ hi 인 봉들 (hm, o, h, l, c, v). 없으면 None"""
        x = self.by.get(d)
        if x is None:
            return None
        m = (x[0] >= lo) & (x[0] <= hi)
        return tuple(a[m] for a in x) if m.any() else None

    def last_close(self, d, hi):
        """그날 정규장 09:30 ~ hi(분) 사이 마지막 봉의 종가"""
        x = self.day(d, 570, hi)
        return float(x[4][-1]) if x else None

    def last_any(self, d):
        """그날까지(포함) 가장 최근 정규장 종가 — 잔고 평가용"""
        for k in sorted((k for k in self.by if k <= d), reverse=True):
            x = self.day(k, 570, 959)
            if x:
                return float(x[4][-1])
        return None


def ts(d, hm):
    return datetime(d.year, d.month, d.day, int(hm) // 60, int(hm) % 60)


def through(h, lim):
    """지정가 매도 체결 판정: 그 분의 고가가 지정가보다 높음(지정가 '위'에서 거래됨).
    실제 체결 대조: 본장 +5% 익절 28건 중 27건이 같은 날 같은 가격. 2026-12-18 TVGN 장전 +15%(1.62)는 고가 1.6293 에서 실제 체결됨."""
    return h > lim + 1e-9


def day_session_start(d):
    """미국 거래일 d 로 넘어가는 밤의 주간거래: 봇이 한국 시간 d 일 10:03:40 에 +15% 주문 → 10:04 부터. 반환 (뉴욕 날짜, 분)
    겨울(EST) 전날 20:04, 여름(EDT) 전날 21:04. 주문은 주간거래가 끝나는 뉴욕 04:00 에 사라진다."""
    t = datetime(d.year, d.month, d.day, 10, 4, tzinfo=KST).astimezone(NY)
    return t.date(), t.hour * 60 + t.minute


def vol_above(h, l, v, lim):
    """그 분에 지정가 '위'에서 거래됐다고 볼 수 있는 양. 봉 전체가 지정가 이상이면 전부, 걸쳐 있으면 가격 폭에 비례, 딱 닿기만 했으면 0."""
    if not h > lim + 1e-9:
        return 0.0
    if l >= lim - 1e-9 or h - l <= 1e-12:
        return float(v)
    return float(v) * (h - lim) / (h - l)


def position_path(bars, d0, avg, early=(), official_close=None, ext=True, slip=None, ext_strict=False, qty=None):
    """d0 종가에 avg 로 산 뒤 봇 규칙대로 언제·얼마에 팔리는지.
    반환 dict(time, px, kind, fills) 또는 None(자료 끝까지 하나도 안 팔림). fills: [(시각, 가격, 수량 비율, 종류)] — 비율의 합이 1 이면 다 팔린 것.
      time = 마지막 체결 시각, px = 체결가의 수량 가중 평균, kind = 가장 많이 팔린 종류, left = 아직 안 팔린 비율(자료 끝까지 보유 중이면 > 0)
    kind: ext_after · ext_day · ext_pre(본장 밖 +15%: 장후 · 한국 낮 주간거래 · 장전) · gap(시작가가 이미 +5% 위) · tp(+5%) · sl(−20%) · exp(15:40 만기) · exp_moc(만기, 종가)
    qty: 보유 수량.
      없으면(None) 지정가 위에서 한 번이라도 거래되면 전부 팔린 것으로 본다(아주 작은 주문에 맞는 가정 — 실제 계좌와 대조할 때 씀).
      있으면 '지정가 위에서 거래된 양'만큼만 팔린다(나머지는 그 주문에 계속 걸려 있음). 큰 수량은 얇은 호가 한 번으로 다 안 팔린다.
    ext_strict: 본장 밖 체결을 더 까다롭게(그 분의 종가도 지정가 이상일 때만) — 민감도 확인용"""
    slip = SLIP if slip is None else slip
    tp = round_px(avg * (1 + TP) + 1e-9); xt = round_px(avg * (1 + EXT_TP) - 1e-9, up=True); slp = avg * (1 + SL)
    left = float(qty) if qty else 1.0; total = left
    fills = []

    def take(t, px, kind, vol=None):
        """vol(지정가 위 거래량)만큼 판다. vol 이 None 이면 남은 것 전부. 다 팔렸으면 True"""
        nonlocal left
        q = left if (vol is None or not qty) else min(left, vol)
        if q > 1e-9:
            fills.append((t, px, q / total, kind)); left -= q
        return left <= 1e-9

    def done():
        if not fills:
            return None
        w = sum(f[2] for f in fills); kinds = {}
        for f in fills:
            kinds[f[3]] = kinds.get(f[3], 0) + f[2]
        return dict(time=max(f[0] for f in fills), px=sum(f[1] * f[2] for f in fills) / w, kind=max(kinds, key=kinds.get), fills=fills, left=max(0.0, left / total))

    def ext_fill(segs, kind):
        """본장 밖 한 시간대의 +15% 지정가. segs: [(날짜, 시작 분, 끝 분)] — 주간거래는 자정을 넘어서 두 토막"""
        if not ext:
            return False
        for dd, lo, hi in segs:
            x = bars.day(dd, lo, hi)
            if x is None:
                continue
            for j in range(len(x[0])):
                if ext_strict and not x[4][j] >= xt - 1e-9:
                    continue
                if through(x[2][j], xt) and take(ts(dd, x[0][j]), xt, kind, vol_above(x[2][j], x[3][j], x[5][j], xt)):
                    return True
        return False

    if ext_fill([(d0, AFT0, AFT1 - 1)], 'ext_after'):         # 산 날 장후
        return done()
    last = max(bars.by) if bars.by else d0
    d = d0
    while True:
        d = next_day(d)
        if d > last:
            return done()
        pd_, lo = day_session_start(d)                        # 한국 낮 주간거래: 전날 저녁(한국 10:04) ~ 뉴욕 04:00
        if ext_fill([(pd_, lo, 1439), (d, 0, DAY_END - 1)], 'ext_day'):
            return done()
        if ext_fill([(d, PRE0, PRE1 - 1)], 'ext_pre'):        # 장전
            return done()
        is_early = d.isoformat() in early
        expiring = trading_days_after(d0, d) >= MAX_HOLD and not is_early
        x = bars.day(d, 570, 779 if is_early else 959)        # 정규장 봉(조기 마감일은 13:00 까지). 16:00 봉은 종가 경매라 지정가 매도와 무관
        if x is not None:
            hm, o, h, l, c, v = x
            lim, kind = tp, 'tp'                              # 09:30:30 에 거는 +5% 지정가 (하루짜리 주문)
            for j in range(len(hm)):
                t = int(hm[j])
                if expiring and t >= T_EXP:
                    break
                hit = False
                if t == 570:
                    if o[j] >= tp - 1e-9:                     # 09:30:30 에 이미 목표 위 → 현재가 −1% (목표보다 낮게는 안 검). 남으면 그 가격에 걸린 채로 남는다
                        lim, kind = max(tp, round_px(o[j] * 0.99)), 'gap'
                        # 바로 팔리는 주문: 그 분에 이 가격 이상에서 거래된 양만큼 (봉 전체가 이 가격 위면 전부)
                        va = float(v[j]) if l[j] >= lim - 1e-9 else float(v[j]) * max(0.0, h[j] - lim) / max(h[j] - l[j], 1e-12)
                        hit = take(ts(d, t), lim, kind, va if qty else None)
                    elif c[j] > tp + 1e-9:                    # 주문이 30초에 들어가므로 그 분이 목표 위에서 끝났을 때만
                        hit = take(ts(d, t), lim, kind, vol_above(h[j], l[j], v[j], lim))
                elif through(h[j], lim):
                    hit = take(ts(d, t), lim, kind, vol_above(h[j], l[j], v[j], lim))
                if hit:
                    return done()
                if 571 <= t + 1 < T_EXP and c[j] <= slp + 1e-12:      # 다음 분 :05 의 손절 확인 (그때 현재가 = 이 봉의 종가)
                    take(ts(d, t + 1), c[j] * (1 - slip * SLIP_SL_X), 'sl'); return done()
            if expiring:
                m = hm < T_EXP
                if m.any():
                    take(ts(d, T_EXP), float(c[m][-1]) * (1 - slip), 'exp'); return done()
                oc = (official_close or {}).get(d)                    # 15:40 전에 거래가 없었음 → 15:46 의 종가 매도
                take(ts(d, 960), float(oc if oc else c[-1]), 'exp_moc'); return done()
        if ext_fill([(d, AFT0, AFT1 - 1)], 'ext_after'):      # 장후
            return done()


# ─── 15:46 매수 (bot.run_preclose 의 '2) 새 신호 매수' 와 같은 계산) ─────────
def plan_buys(sigs, held, cash, max_pos=None, max_new=None, exiting=0):
    """sigs: [(sym, px)] 봇이 보는 순서. held: 지금 들고 있는 종목 이름들. cash: 주문가능금액.
    반환 (orders [(sym, qty, lim, px)], skipped {sym: 이유 코드})"""
    max_pos = MAX_POS if max_pos is None else max_pos; max_new = MAX_NEW if max_new is None else max_new
    skipped = {}
    room = max(0, min(max_new, max_pos - (len(held) - exiting)))
    pool = []
    for sym, px in sigs:
        if sym in held:
            skipped[sym] = 'held'; continue
        if not px or not np.isfinite(px):
            skipped[sym] = 'no_price'; continue
        pool.append([sym, px, round_px(px * (1 + LOC_CAP), up=True)])
    cands = pool[:room]
    for c in pool[room:]:
        skipped[c[0]] = 'no_slot'
    while cands and min(cash / len(cands), cash) < max(c[2] for c in cands):
        drop = max(cands, key=lambda c: c[2]); cands.remove(drop); pool.remove(drop)
        skipped[drop[0]] = 'too_expensive'
        nxt = [c for c in pool if c not in cands]
        if nxt and len(cands) < room:
            cands.append(nxt[0]); skipped.pop(nxt[0][0], None)
    per = cash / len(cands) if cands else 0.0
    qtys = {c[0]: math.floor(min(per, cash) / c[2]) for c in cands}
    if cands:
        left = cash - sum(qtys[c[0]] * c[2] for c in cands)
        while True:
            fit = [c for c in cands if c[2] <= left + 1e-9]
            if not fit:
                break
            c = min(fit, key=lambda c: (qtys[c[0]] * c[2], c[2]))
            qtys[c[0]] += 1; left -= c[2]
    orders = []
    for sym, px, lim in cands:
        qty = min(qtys[sym], math.floor(cash / lim + 1e-9))
        if qty < 1:
            skipped[sym] = 'no_cash'; continue
        orders.append((sym, qty, lim, px)); cash -= qty * lim
    return orders, skipped


# ─── 종가 경매 체결가(틱 기록) ────────────────────────────────────────────────
# 봇은 종가에 사는 주문을 내고, 실제 체결가는 그날 종가 경매 가격이다. 1분 가격 기록·일봉에는 100주 미만 체결이 안 잡혀서
# 경매가 작게 열린 날은 16:00 봉이 없고 종가도 '마지막 큰 체결가'로 남는다. 틱 기록의 경매 체결('6')은 수량과 관계없이 남는다.
# 대조(2026-12-30): 실제 계좌 매수 65건의 체결가 = 틱 기록의 경매 체결가, 65건 전부 일치(1분 기록으로는 60건만 일치).
CLOSE_PRINTS = 'data/close_prints.csv'
PRINT_COLS = ['date', 'ticker', 't_et', 'px', 'size', 'cond', 'exch']
PRINTS = {}          # {(ticker, 'YYYY-MM-DD'): (가격, '6' = 종가 경매 체결 · 'M' = 경매 없이 공식 종가만, 수량)} — main() 이 채운다
LISTING = ('Q', 'N', 'A')   # 상장 거래소(Nasdaq · NYSE · NYSE American). 다른 거래소(P·T)가 내는 'M'은 그 거래소 안의 마지막 가격일 뿐이다
REAL_LIMIT = {}      # {(ticker, 'YYYY-MM-DD'): 실제로 낸 매수 주문의 한도} — 실제 주문이 있던 신호는 추정(1분 기록의 15:46 가격 × 1.03) 대신 이것을 쓴다
FACTS_FILE = 'data/live_trade_facts.json'
LIVE_TRADES = 'data/live_trades.csv'


def load_real_limits(facts_path=FACTS_FILE, trades_path=LIVE_TRADES):
    """실제 매수 주문의 한도: 체결된 주문은 한국투자 체결 내역의 주문가, 안 사진 주문은 봇이 주문 때 남긴 한도."""
    out = {}
    if os.path.exists(trades_path):
        t = pd.read_csv(trades_path, dtype=str, keep_default_na=False)
        for r in t.itertuples():
            try:
                if r.limit_px:
                    out[(r.symbol, r.order_date)] = float(r.limit_px)
            except ValueError:
                pass
    if os.path.exists(facts_path):
        for k, v in json.load(open(facts_path)).items():
            if v.get('buy') and v['buy'][0].get('cap'):
                d, t = k.split('|'); out[(t, d)] = float(v['buy'][0]['cap'])
    return out


def load_close_prints(path=CLOSE_PRINTS):
    """data/close_prints.csv → {(ticker, date): (px, kind, size)}. 경매 체결('6')이 있으면 그 가격(여러 개면 상장 거래소·수량 큰 것), 없으면 상장 거래소의 공식 종가('M')."""
    if not os.path.exists(path):
        return {}
    c = pd.read_csv(path, dtype=str, keep_default_na=False)
    c = c[c['px'] != ''].copy()
    c['p'] = c['px'].astype(float); c['s'] = pd.to_numeric(c['size'], errors='coerce').fillna(0); c['six'] = c['cond'].str.contains('6'); c['home'] = c['exch'].isin(LISTING)
    out = {}
    for (d, t), g in c.groupby(['date', 'ticker']):
        a = g[g['six']]
        if len(a):
            r = a.sort_values(['home', 's'], ascending=[False, False]).iloc[0]; out[(t, d)] = (float(r['p']), '6', int(r['s']))
        else:
            m = g[g['home']]
            if len(m):
                r = m.sort_values('s', ascending=False).iloc[0]; out[(t, d)] = (float(r['p']), 'M', int(r['s']))
    return out


def fetch_close_prints(signals, path=CLOSE_PRINTS, refetch=False):
    """신호가 난 날의 마감 1분 전 ~ 20분 뒤 체결 중 종가 표시('6'·'M')가 붙은 것을 받아 path 에 더한다(시세 조회만). 이미 있는 (날짜, 종목)은 건너뜀."""
    import alpaca_data as ad
    utc = timezone.utc
    old = pd.read_csv(path, dtype=str, keep_default_na=False) if os.path.exists(path) and not refetch else pd.DataFrame(columns=PRINT_COLS)
    have = set(zip(old['date'], old['ticker']))
    todo = [(str(r.date)[:10], r.ticker) for r in signals.itertuples() if (str(r.date)[:10], r.ticker) not in have]
    if not todo:
        return 0
    cal = {}
    try:
        for c in ad.calendar(min(d for d, _ in todo), max(d for d, _ in todo)).itertuples():
            cal[str(c.date)[:10]] = str(c.close)
    except Exception as e:
        print('  달력 조회 실패(16:00 마감으로 봄):', type(e).__name__)
    rows = []; none = 0; bad = 0
    for day, sym in todo:
        cm = (int(cal[day][:2]) * 60 + int(cal[day][3:5])) if cal.get(day) else 960
        d = datetime.strptime(day, '%Y-%m-%d')
        t0 = datetime(d.year, d.month, d.day, cm // 60, cm % 60, tzinfo=ad.NY) - timedelta(minutes=1)
        q = dict(start=t0.astimezone(utc).strftime('%Y-%m-%dT%H:%M:%SZ'), end=(t0 + timedelta(minutes=21)).astimezone(utc).strftime('%Y-%m-%dT%H:%M:%SZ'), feed='sip', limit=10000)
        got = []; ok = True
        try:
            while True:
                j = ad.get(f'{ad.DATA_URL}/v2/stocks/{sym}/trades', q, allow_400=True)
                if j is None:
                    ok = False; break
                for t in j.get('trades') or []:
                    c = t.get('c') or []
                    if '6' in c or 'M' in c:
                        ts = pd.Timestamp(t['t']).tz_convert(ad.NY)
                        got.append((day, sym, ts.strftime('%H:%M:%S.%f')[:12], repr(float(t['p'])), str(int(t.get('s') or 0)), ''.join(c), t.get('x', '')))
                if not j.get('next_page_token'):
                    break
                q['page_token'] = j['next_page_token']
        except Exception as e:
            print(f'  {day} {sym} 종가 체결 조회 실패: {type(e).__name__}'); ok = False
        if not ok:
            bad += 1; continue
        if not got:
            got = [(day, sym, '', '', '', '', '')]; none += 1          # 기록이 없음(다시 묻지 않도록 빈 줄)
        rows += got
    df = pd.concat([old, pd.DataFrame(rows, columns=PRINT_COLS)], ignore_index=True).drop_duplicates().sort_values(['date', 'ticker', 't_et']).reset_index(drop=True)
    os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    df.to_csv(path, index=False)
    print(f'종가 경매 체결 기록: 새로 {len(todo)}건 확인(기록 없음 {none} · 실패 {bad}) → {path} {len(df)}행')
    return len(todo) - bad


# ─── 신호 하나를 '샀다면' (계좌와 무관한 건별 결과) ──────────────────────────
def fees(fee=None):
    """(매수 비율, 매도 비율). fee 를 주면 양쪽 같은 값"""
    return (FEE_BUY, FEE_SELL) if fee is None else (fee, fee)


def solo(sig, bars, official, early, ext=True, slip=None, fee=None, ext_strict=False, need_cross=False, solo_usd=None):
    """solo_usd: 건별 결과를 볼 때 가정하는 매수 금액(달러). 주면 그 금액만큼의 수량이 팔릴 거래량이 있어야 지정가 체결로 본다.
    need_cross: True 면 '종가 경매가 없었거나 100주 미만으로 열린 날'은 안 사진 것으로 본다(민감도 확인용 — 큰 주문은 작은 경매에서 다 안 사질 수 있다).
    매수가 = 틱 기록의 종가 경매 체결가(PRINTS). 실제 계좌의 매수 65번 전부 이 가격에 체결됐고, 한도보다 높아 안 사진 6번도 이 가격으로 설명된다.
    틱 기록이 없는 신호(자료를 아직 못 받은 날)만 예전 방식: 16:00 봉이 있으면 공식 종가, 없으면 마지막 거래가."""
    d = datetime.strptime(sig['date'], '%Y-%m-%d').date()
    rec = dict(signal_date=sig['date'], ticker=sig['ticker'], strategy=sig['strategy'], n_strat=int(sig['n']), src=sig['src'], px1530=sig['px1530'])
    if bars is None or bars.day(d, 570, 959) is None:
        rec.update(solo='no_data'); return rec
    if sig['date'] in early:
        rec.update(solo='early_close'); return rec
    px = bars.last_close(d, T_BUY - 1) or sig['px1530']       # 15:46:00 의 현재가(15:45 봉까지의 마지막 거래가)
    lim = REAL_LIMIT.get((sig['ticker'], sig['date'])) or round_px(px * (1 + LOC_CAP), up=True)      # 실제로 낸 주문이 있으면 그 한도
    cp = PRINTS.get((sig['ticker'], sig['date']))
    if cp:                                                    # 틱 기록: 종가 경매 체결가('6'), 경매가 없던 날은 상장 거래소 공식 종가('M')
        close, cross, csz = cp[0], cp[1] == '6', cp[2]
    else:
        x16 = bars.day(d, 960, 960); cross = x16 is not None; csz = 100 if cross else 0
        close = (official.get((sig['ticker'], d)) or float(x16[1][0])) if cross else bars.last_close(d, 959)
    rec.update(px1546=px, limit=lim, close=close, cross=cross, cross_sz=csz)
    if close > lim + 1e-9 or (need_cross and (not cross or csz < 100)):
        rec.update(solo='unfilled'); return rec
    oc = {k[1]: v for k, v in official.items() if k[0] == sig['ticker']}
    ex = position_path(bars, d, close, early=early, official_close=oc, ext=ext, slip=slip, ext_strict=ext_strict, qty=(solo_usd / close if solo_usd else None))
    rec.update(solo='filled', entry=close, _oc=oc)
    rec.update(_path(ex, bars, close, fee, d, ''))
    return rec


def _path(ex, bars, entry, fee, d0, pre):
    """매도 경로 → 기록용 열. 다 안 팔린 부분은 마지막 가격으로 평가(보유 중)."""
    if ex is None:
        return {pre + 'exit': 'holding', pre + 'exit_time': '', pre + 'exit_px': bars.last_any(max(bars.by)), pre + 'ret_pct': np.nan, pre + 'sold': 0.0}
    out = {pre + 'exit': ex['kind'], pre + 'exit_time': ex['time'].strftime('%Y-%m-%d %H:%M'), pre + 'exit_px': ex['px'], pre + 'sold': 1 - ex['left'],
           pre + 'parts': '+'.join(sorted({f[3] for f in ex['fills']})) if len({f[3] for f in ex['fills']}) > 1 else ''}
    if ex['left'] > 1e-9:
        out[pre + 'exit'] = 'holding'; out[pre + 'ret_pct'] = np.nan
    else:
        fb, fs = fees(fee)
        out[pre + 'ret_pct'] = ((ex['px'] * (1 - fs)) / (entry * (1 + fb)) - 1) * 100
        if not pre:
            out['hold_days'] = trading_days_after(d0, ex['time'].date())
    return out


# ─── 계좌 시뮬레이션 ─────────────────────────────────────────────────────────
def remaining(p, t):
    """시각 t 에 아직 안 팔린 수량"""
    return p['qty'] - sum(q for ft, _, q in p['fills'] if ft <= t)


def simulate(signals, minutes, official, early=(), start_usd=START_KRW / USDKRW, ext=True, slip=None, fee=None, ext_strict=False, end_day=None, need_cross=False, solo_usd='start', liq=True,
             deposits=None, dd_base=None):
    """signals: load_signals() 결과. minutes: {(ticker, 'YYYY-MM-DD'): Bars}. official: {(ticker, date): 공식 종가}. early: 조기 마감일 문자열 집합.
    deposits: {'YYYY-MM-DD': 달러} — 그날 장 시작 전에 계좌에 더 넣은 돈(실제 계좌와 나란히 볼 때)
    반환 (신호별 DataFrame, 날짜별 잔고 DataFrame, 요약 dict)"""
    fb, fs = fees(fee)
    deposits = dict(deposits or {})
    early = set(early)
    solo_usd = start_usd if solo_usd == 'start' else solo_usd       # 건별 결과: '시작 금액을 한 종목에 다 넣었을 때' 기준(가장 까다로운 수량)
    if not liq:                                                     # liq=False: 주문이 아주 작아서 지정가 위에서 거래되기만 하면 전부 팔린다고 봄
        solo_usd = None
    recs = [solo(r._asdict() if hasattr(r, '_asdict') else r, minutes.get((r.ticker, r.date)), official, early, ext, slip, fee, ext_strict, need_cross, solo_usd)
            for r in signals.itertuples(index=False)]
    by_day = {}
    for rec in recs:
        rec.update(status='', why=''); by_day.setdefault(rec['signal_date'], []).append(rec)
    first = datetime.strptime(signals['date'].min(), '%Y-%m-%d').date()
    last_data = max((max(b.by) for b in minutes.values() if b.by), default=first)
    end_day = end_day or last_data
    cash = start_usd; pend = []           # pend: [(시각, 금액)] — 팔았지만 아직 그날 15:46 매수에 반영 안 된 돈
    pos = []                              # [dict(sym, qty, avg, d0, key, exit)]
    eq_rows = []; peak = start_usd; mdd = 0.0; dd_stop_days = 0
    d = first
    while not is_us_trading_day(d):
        d += timedelta(days=1)
    while d <= end_day:
        ds = d.isoformat(); t_buy = ts(d, T_BUY)
        cash += sum(p[1] for p in pend if p[0] < t_buy); pend = [p for p in pend if p[0] >= t_buy]
        still = [p for p in pos if p['end'] is None or p['end'] >= t_buy]               # 15:46 에 아직 들고 있는 것(일부만 팔린 것 포함)
        held = {p['sym'] for p in still}
        todays = by_day.get(ds, [])
        sigs = []
        for rec in todays:
            if rec['solo'] == 'no_data':
                rec.update(status='no_data', why='1분 자료 없음')
            elif rec['solo'] == 'early_close':
                rec.update(status='skipped', why='조기 마감일(봇이 매수하지 않음)')
            else:
                sigs.append((rec['ticker'], rec['px1546']))
        if sigs:
            meta = {rec['ticker']: rec for rec in todays}
            hold_val = sum(remaining(p, t_buy) * (minutes[p['key']].last_close(d, T_BUY - 1) or minutes[p['key']].last_any(d) or p['avg']) for p in still)
            orderable = cash / (1 + HOLD)                        # 한국투자 '주문가능금액'은 현금보다 조금 적게 잡힌다
            if orderable + hold_val < (dd_base or start_usd) * (1 - MAX_DD):
                dd_stop_days += 1
                for s, _ in sigs:
                    meta[s].update(status='skipped', why=f'계좌가 시작 대비 −{MAX_DD * 100:.0f}% 아래(봇이 매수 중지)')
            else:
                exiting = sum(1 for p in still if p['end'] is not None and p['kind'] == 'exp_moc' and p['end'].date() == d)
                orders, skipped = plan_buys(sigs, held, orderable, exiting=exiting)
                for s, w in skipped.items():
                    meta[s].update(status='skipped', why=WHY.get(w, w))
                for sym, qty, lim, px in orders:
                    rec = meta[sym]; rec.update(qty=qty)
                    if rec['solo'] == 'unfilled':
                        rec.update(status='unfilled', why='종가가 한도(+3%)보다 높아 안 사짐'); continue
                    cost = qty * rec['entry'] * (1 + fb); cash -= cost
                    ex = position_path(minutes[(sym, ds)], d, rec['entry'], early=early, official_close=rec['_oc'], ext=ext, slip=slip, ext_strict=ext_strict, qty=qty if liq else None)
                    rec.update(_path(ex, minutes[(sym, ds)], rec['entry'], fee, d, 'acct_'))
                    fl = [(f[0], f[1], f[2] * qty) for f in ex['fills']] if ex else []          # (시각, 가격, 수량)
                    closed = ex is not None and ex['left'] <= 1e-9
                    p = dict(sym=sym, qty=qty, avg=rec['entry'], d0=d, key=(sym, ds), fills=fl, end=ex['time'] if closed else None, kind=ex['kind'] if ex else '')
                    pos.append(p); rec.update(status='bought' if closed else 'holding', cost=cost)
                    for t, px, q in fl:
                        pend.append((t, q * px * (1 - fs)))
                    if closed:
                        proceeds = sum(q * px for _, px, q in fl) * (1 - fs)
                        rec.update(proceeds=proceeds, pnl=proceeds - cost)
        if ds in deposits:
            cash += deposits.pop(ds); peak += 0.0
        # 그날 끝(20:00): 잔고 = 현금 + 판 돈 + 보유 종목 평가(가장 최근 정규장 종가)
        eod = ts(d, 20 * 60)
        pos = [p for p in pos if p['end'] is None or p['end'] > eod]
        val = sum(remaining(p, eod) * (minutes[p['key']].last_any(d) or p['avg']) for p in pos)
        free = cash + sum(x[1] for x in pend if x[0] <= eod)
        eq = free + val
        peak = max(peak, eq); mdd = min(mdd, eq / peak - 1)
        eq_rows.append(dict(date=ds, equity_usd=eq, cash_usd=free, stock_usd=val, n_pos=len(pos)))
        d = next_day(d)
    for rec in recs:
        rec.pop('_exit', None); rec.pop('_oc', None)
    T = pd.DataFrame(recs); E = pd.DataFrame(eq_rows)
    final = eq_rows[-1]['equity_usd'] if eq_rows else start_usd
    return T, E, dict(start_usd=start_usd, final_usd=final, mdd=mdd, dd_stop_days=dd_stop_days)


# ─── 자료 읽기 ───────────────────────────────────────────────────────────────
def load_dir(path):
    """build_sim_data.py 가 저장한 폴더 → (minutes{key: Bars}, official{(tk, date): close}, early set, splits DataFrame)"""
    M = pd.read_parquet(os.path.join(path, 'minutes.parquet'))
    sp = pd.read_csv(os.path.join(path, 'splits.csv'), dtype=str, keep_default_na=False) if os.path.exists(os.path.join(path, 'splits.csv')) else pd.DataFrame()
    cal = pd.read_csv(os.path.join(path, 'calendar.csv'), dtype=str) if os.path.exists(os.path.join(path, 'calendar.csv')) else pd.DataFrame()
    early = set(cal.loc[cal['close'].astype(str).str[:5] < '16:00', 'date']) if len(cal) else set()
    D = pd.read_parquet(os.path.join(path, 'daily.parquet'))
    bp = os.environ.get('SIM_BOATS', os.path.join(path, 'boats.parquet'))
    if os.path.exists(bp):
        M = merge_overnight(M, pd.read_parquet(bp))
    return build_inputs(M, D, sp, early)


def build_inputs(M, D, sp, early):
    splits = {}
    if sp is not None and len(sp):
        for r in sp.itertuples():
            try:
                splits.setdefault(r.symbol, []).append((datetime.strptime(str(r.ex_date)[:10], '%Y-%m-%d').date(), float(r.old_rate), float(r.new_rate)))
            except (ValueError, TypeError):
                pass
    minutes = {}
    for (tk, sd), g in M.groupby(['sym', 'sd'], sort=False):
        d0 = datetime.strptime(sd, '%Y-%m-%d').date()
        minutes[(tk, sd)] = Bars(g, d0, splits.get(tk, ()))
    if D is not None and len(D) and 'volume' in D.columns:
        D = D[D['volume'] > 0]                                # 거래가 없던 날(전날 종가가 그대로 적힌 행)은 뺀다
    official = {(r.ticker, datetime.strptime(r.date, '%Y-%m-%d').date()): float(r.close) for r in D.itertuples()} if D is not None and len(D) else {}
    return minutes, official, set(early), sp


def fetch_overnight(signals):
    """한국 낮 주간거래가 체결되는 야간 거래소(Blue Ocean, 뉴욕 20:00~04:00)의 1분봉 — Alpaca feed=boats. 신호일 저녁 ~ +10일."""
    import alpaca_data as ad
    parts = []
    for r in signals.itertuples():
        d0 = datetime.strptime(r.date, '%Y-%m-%d')
        try:
            m = ad.bars([r.ticker], '1Min', d0.replace(hour=20, minute=0, tzinfo=ad.NY).isoformat(),
                        ad.end_cap((d0 + timedelta(days=10)).replace(hour=4, minute=0, tzinfo=ad.NY)), 'raw', feed='boats', chunk=1)
        except Exception as e:
            print(f'  {r.ticker} {r.date} 야간 1분봉 실패: {type(e).__name__} {str(e)[:80]}'); continue
        if m.empty:
            continue
        m = m[['t', 'o', 'h', 'l', 'c', 'v']].copy(); m['t'] = m['t'].dt.tz_convert(ad.NY).dt.tz_localize(None); m['sym'] = r.ticker; m['sd'] = r.date
        parts.append(m)
    B = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=['t', 'o', 'h', 'l', 'c', 'v', 'sym', 'sd'])
    return B


def merge_overnight(M, B):
    """통합 시세(M)의 야간 시간대(20:00~04:00) 봉을 야간 거래소(Blue Ocean) 봉(B)으로 바꿔 넣는다.
    2026-12 부터는 통합 시세에도 야간 봉이 있지만 다른 야간 거래소들의 거래가 섞여 있다(예: 2026-12-07 SDOT 통합 27만 주 / Blue Ocean 1.8만 주).
    한국투자 주간거래 주문이 닿는 것이 확실한 곳은 Blue Ocean 이라, 전 기간을 같은 기준(Blue Ocean 만)으로 본다 — 적게 잡는 쪽."""
    night = lambda t: ((t.dt.hour * 60 + t.dt.minute) >= 20 * 60) | ((t.dt.hour * 60 + t.dt.minute) < DAY_END)
    if len(M):
        M = M[~night(pd.to_datetime(M['t']))]
    if B is None or not len(B):
        return M
    B = B.copy(); B['t'] = pd.to_datetime(B['t'])
    B = B[night(B['t'])]
    return pd.concat([M, B[[c for c in M.columns if c in B.columns]] if len(M.columns) else B], ignore_index=True)


def fetch_inputs(signals):
    """Alpaca 에서 직접 받기 (GitHub Actions). 신호마다 신호일 04:00 ~ +10일 1분봉(장전·장후 포함) + 공식 종가 + 분할 + 달력."""
    import alpaca_data as ad
    parts = []
    for r in signals.itertuples():
        d0 = datetime.strptime(r.date, '%Y-%m-%d')
        try:
            m = ad.minute_bars([r.ticker], d0.replace(hour=4, minute=0, tzinfo=ad.NY), (d0 + timedelta(days=10)).replace(hour=20, minute=0, tzinfo=ad.NY), adjustment='raw', chunk=1)
        except Exception as e:
            print(f'  {r.ticker} {r.date} 1분봉 실패: {type(e).__name__}'); continue
        if m.empty:
            continue
        m = m[['t', 'o', 'h', 'l', 'c', 'v']].copy(); m['t'] = m['t'].dt.tz_convert(ad.NY).dt.tz_localize(None); m['sym'] = r.ticker; m['sd'] = r.date
        parts.append(m)
    M = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=['t', 'o', 'h', 'l', 'c', 'v', 'sym', 'sd'])
    M = merge_overnight(M, fetch_overnight(signals))
    syms = sorted(set(signals['ticker'])); a = signals['date'].min(); today = ad.now_ny().date()
    db = ad.daily_bars(syms, a, today, adjustment='raw', chunk=200)
    lost = [t for t in syms if t not in set(db['symbol'])] if len(db) else syms
    extra = []
    for t in lost:                                           # 묶음 요청에서 빠지는 종목(지금은 상장폐지된 종목 등)은 하나씩 다시
        try:
            x = ad.daily_bars([t], a, today, adjustment='raw', chunk=1)
        except Exception:
            continue
        if len(x):
            extra.append(x)
    if extra:
        db = pd.concat([db] + extra, ignore_index=True)
    D = db.rename(columns={'symbol': 'ticker', 'c': 'close', 'v': 'volume'})[['ticker', 'date', 'close', 'volume']] if len(db) else pd.DataFrame(columns=['ticker', 'date', 'close', 'volume'])
    sp = ad.corporate_actions(pd.to_datetime(a).date() - timedelta(days=5), today + timedelta(days=10))
    sp = sp[sp['type'].astype(str).str.contains('split')]
    cal = ad.calendar(a, (today + timedelta(days=14)).isoformat())
    early = set(cal.loc[cal['close'].astype(str).str[:5] < '16:00', 'date'].astype(str)) if len(cal) else set()
    return build_inputs(M, D, sp, early)


# ─── 요약 ────────────────────────────────────────────────────────────────────
KIND_KR = {'tp': '익절(+5%)', 'gap': '익절(시작가)', 'ext_pre': '익절(장전 +15%)', 'ext_after': '익절(장후 +15%)', 'ext_day': '익절(주간거래 +15%)', 'sl': '손절(−20%)', 'exp': '만기(2일)', 'exp_moc': '만기(2일)', 'holding': '보유 중'}
WORLD_KR = {'live': '지금 돌아가는 그대로(병합 직후 종목은 대부분 안 잡힘)', 'fix': '병합 직후 종목까지 전부 잡았다면', 'raw': '병합·분할에 기대는 신호는 전부 뺌'}


def krw(usd, S):
    return usd / S['start_usd'] * START_KRW


def summarize(T, E, S, signals):
    """T 의 열: solo·ret_pct·exit (건별 — 계좌와 무관하게 '그 신호를 샀다면'), status·acct_exit·acct_ret_pct·pnl (계좌 — 실제로 산 것)"""
    b = T[T['status'].isin(['bought', 'holding'])] if len(T) else T
    done = b[b['acct_ret_pct'].notna()] if len(b) else b
    fd = T[(T['solo'] == 'filled') & T['ret_pct'].notna()] if len(T) else T
    month = []
    if len(E):
        e = E.assign(m=E['date'].str[:7])
        prev = S['start_usd']
        for m, g in e.groupby('m'):
            end = float(g['equity_usd'].iloc[-1]); x = done[done['signal_date'].str[:7] == m] if len(done) else done
            month.append(dict(month=m, end_krw=round(krw(end, S)), ret_pct=round((end / prev - 1) * 100, 1), n=int(len(x)),
                              win=round(float((x['acct_ret_pct'] > 0).mean()) * 100) if len(x) else None))
            prev = end
    return dict(
        start_krw=START_KRW, final_krw=krw(S['final_usd'], S), mdd=S['mdd'], usdkrw=USDKRW,
        start_usd=S['start_usd'], final_usd=S['final_usd'], dd_stop_days=S['dd_stop_days'],
        peak_krw=float(krw(E['equity_usd'].max(), S)) if len(E) else START_KRW, peak_date=str(E.loc[E['equity_usd'].idxmax(), 'date']) if len(E) else '',
        low_krw=float(krw(E['equity_usd'].min(), S)) if len(E) else START_KRW, low_date=str(E.loc[E['equity_usd'].idxmin(), 'date']) if len(E) else '',
        first=signals['date'].min() if len(signals) else '', last=str(E['date'].iloc[-1]) if len(E) else '',
        n_signals=int(len(T)), n_bought=int(len(b)), n_done=int(len(done)), n_holding=int((b['acct_exit'] == 'holding').sum()) if len(b) else 0,
        n_unfilled=int((T['status'] == 'unfilled').sum()), n_skipped=int((T['status'] == 'skipped').sum()), n_no_data=int((T['status'] == 'no_data').sum()),
        skipped_why=T.loc[T['status'] == 'skipped', 'why'].value_counts().to_dict() if len(T) else {},
        exits=done['acct_exit'].map(KIND_KR).value_counts().to_dict() if len(done) else {},
        exit_avg={KIND_KR.get(k, k): round(float(v), 2) for k, v in done.groupby('acct_exit')['acct_ret_pct'].mean().items()} if len(done) else {},
        acct_mean=float(done['acct_ret_pct'].mean()) if len(done) else None, acct_median=float(done['acct_ret_pct'].median()) if len(done) else None,
        acct_win=float((done['acct_ret_pct'] > 0).mean()) if len(done) else None,
        acct_worst=float(done['acct_ret_pct'].min()) if len(done) else None, acct_best=float(done['acct_ret_pct'].max()) if len(done) else None,
        solo_n=int(len(fd)), solo_mean=float(fd['ret_pct'].mean()) if len(fd) else None, solo_median=float(fd['ret_pct'].median()) if len(fd) else None,
        solo_win=float((fd['ret_pct'] > 0).mean()) if len(fd) else None,
        buy_days=int(b['signal_date'].nunique()) if len(b) else 0, one_stock_days=int((b.groupby('signal_date').size() == 1).sum()) if len(b) else 0,
        no_cross=int((b['cross'] == False).sum()) if len(b) and 'cross' in b.columns else 0,
        small_cross=int(((b['cross'] == True) & (b['cross_sz'] < 100)).sum()) if len(b) and 'cross_sz' in b.columns else 0,
        month=month,
        rules=dict(tp=TP, ext_tp=EXT_TP, sl=SL, hold=MAX_HOLD, loc_cap=LOC_CAP, max_pos=MAX_POS, fee_buy=FEE_BUY, fee_sell=FEE_SELL, slip=SLIP, slip_sl=SLIP * SLIP_SL_X),
        updated=datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC'))


VARIANTS = (('ext_off', '본장 밖 매도가 한 번도 안 됐다면', dict(ext=False)),
            ('ext_strict', '본장 밖 매도를 더 까다롭게(그 분이 목표 위에서 끝나야 체결)', dict(ext_strict=True)),
            ('slip_half', '급하게 팔 때 손해가 절반이라면', dict(slip=SLIP / 2)),
            ('slip_double', '급하게 팔 때 손해가 2배라면', dict(slip=SLIP * 2)),
            ('need_cross', '종가 경매가 없었거나 100주 미만으로 열린 날은 못 샀다면', dict(need_cross=True)),
            ('tiny', '주문이 아주 작아서 지정가에 닿으면 늘 다 팔린다면', dict(liq=False)))
MAIN_WORLD = os.environ.get('SIM_WORLD', 'live')
OUT_COLS = ['signal_date', 'ticker', 'strategy', 'n_strat', 'src', 'status', 'why', 'solo', 'px1530', 'px1546', 'limit', 'close', 'cross', 'cross_sz', 'qty', 'entry',
            'acct_exit', 'acct_exit_time', 'acct_exit_px', 'acct_ret_pct', 'cost', 'proceeds', 'pnl', 'exit', 'exit_time', 'exit_px', 'ret_pct', 'hold_days']


def live_compare(minutes, official, early):
    """실제 계좌와 나란히 볼 것: 같은 날 같은 돈으로 시작해 '지금 규칙'으로 굴렸다면의 잔고 → data/sim_live_equity.csv
    시작 금액·입금은 data/live_summary.json(넣은 돈) · data/live_deposits.csv 에서. 실제 주문이 작으므로 '닿으면 다 팔림'(liq=False)으로 본다."""
    if not (os.path.exists('data/live_summary.json') and os.path.exists('data/live_balance.json')):
        return None
    sm = json.load(open('data/live_summary.json')); bal = json.load(open('data/live_balance.json'))
    H = (bal['usd_cash'] / bal['usd_orderable']) if bal.get('usd_cash') and bal.get('usd_orderable') and not bal.get('holdings') else 1.0055
    dep = {}
    if os.path.exists('data/live_deposits.csv'):
        x = pd.read_csv('data/live_deposits.csv', dtype=str, keep_default_na=False)
        dep = {r.date: float(r.usd) * H for r in x.itertuples() if r.usd}       # 기록된 입금액은 '주문가능' 기준 → 실제 예수금 기준으로
    start = float(sm['principal']) - sum(dep.values())
    sig = pd.DataFrame(live_signals(), columns=['date', 'ticker', 'n', 'strategy', 'px1530', 'src']).sort_values(['date', 'n', 'ticker'], ascending=[True, False, True]).reset_index(drop=True)
    if not len(sig) or start <= 0:
        return None
    T, E, S = simulate(sig, minutes, official, early, start_usd=start, liq=False, deposits=dict(dep), dd_base=float(os.environ.get('BOT_START_EQUITY', '72')))
    if not len(E):
        return None
    E = E[['date', 'equity_usd']].copy(); E['equity_usd'] = E['equity_usd'].round(2)
    E['principal'] = [round(start + sum(v for k, v in dep.items() if k <= d_), 2) for d_ in E['date']]
    E.to_csv('data/sim_live_equity.csv', index=False)
    b = T[T['status'].isin(['bought', 'holding'])]
    return dict(start_usd=round(start, 2), deposits={k: round(v, 2) for k, v in dep.items()}, final_usd=round(float(E['equity_usd'].iloc[-1]), 2), n_bought=int(len(b)), first=str(E['date'].iloc[0]), last=str(E['date'].iloc[-1]))


def live_detail(minutes):
    """실제로 산 종목이 들고 있는 동안 어디까지 갔었나(시장 가격 기록) → data/live_detail.csv
    한국투자 체결 내역에는 '주문을 낸 시각'만 있고 '체결된 시각'은 없다. 그래서 체결 시각은 1분 가격 기록으로 추정한다:
      주문 뒤 처음으로 체결가 이상에서 거래된 분(없으면 주문 시각). fill_kst 열이 그 추정값.
    최고·최저는 산 날 16:00 부터 그 시각까지. 100주 미만 거래는 1분 가격 기록에 안 잡힌다."""
    if not os.path.exists('data/live_trade_facts.json'):
        return 0
    F = json.load(open('data/live_trade_facts.json'))
    hm_of = lambda t: t.hour * 60 + t.minute
    ses = lambda t: '장전' if 240 <= hm_of(t) < 570 else ('본장' if 570 <= hm_of(t) < 960 else ('장후' if 960 <= hm_of(t) < 1200 else '주간거래'))
    kst_s = lambda t: t.replace(tzinfo=NY).astimezone(KST).strftime('%m-%d %H:%M')
    rows = []
    for key, v in F.items():
        b = minutes.get((v['symbol'], v['order_date']))
        if b is None or not v.get('buy'):
            continue
        d0 = datetime.strptime(v['order_date'], '%Y-%m-%d').date()
        t0 = datetime(d0.year, d0.month, d0.day, 16, 0)
        bars = [(ts(dd, int(hm)), float(h), float(l)) for dd in sorted(b.by) for hm, h, l in zip(b.by[dd][0], b.by[dd][2], b.by[dd][3])]
        t1 = None; est = False
        if v.get('closed') and v.get('sell'):
            last = max(v['sell'], key=lambda x: x['et'])
            t_ord = datetime.strptime(last['et'], '%Y-%m-%d %H:%M'); t1 = t_ord
            if last['kind'] in ('익절 +5%', '익절(시작가)') or '+' in last['kind']:      # 걸어 두는 지정가: 주문 뒤 그 가격 이상에서 처음 거래된 분
                nxt = [t for t, h, l in bars if t >= t_ord and t <= t_ord + timedelta(hours=16) and h >= float(last['px']) - 1e-9]
                if nxt:
                    t1 = nxt[0]; est = t1 != t_ord
        win = [(t, h, l) for t, h, l in bars if t >= t0 and (t1 is None or t <= t1)]
        if not win:
            continue
        hi = max(win, key=lambda x: x[1]); lo = min(win, key=lambda x: x[2])
        px = float(v['buy_px'])
        rows.append(dict(order_date=v['order_date'], symbol=v['symbol'], max_px=round(hi[1], 4), max_pct=round((hi[1] / px - 1) * 100, 1), max_kst=kst_s(hi[0]), max_ses=ses(hi[0]),
                         min_px=round(lo[2], 4), min_pct=round((lo[2] / px - 1) * 100, 1), min_kst=kst_s(lo[0]), min_ses=ses(lo[0]),
                         fill_kst=kst_s(t1) if (t1 is not None and est) else '', fill_ses=ses(t1) if (t1 is not None and est) else ''))
    if rows:
        pd.DataFrame(rows).to_csv('data/live_detail.csv', index=False)
    return len(rows)


def fidelity(minutes, facts_path=FACTS_FILE, trades_path=LIVE_TRADES):
    """시뮬레이션의 가정을 실제 계좌 기록과 맞춰 본다(앱에 그대로 보여 준다). 실제 기록이 없으면 None.
      buy_px   실제 매수 체결가 = 시뮬레이션 매수가(틱 기록의 종가 경매 체결가)인 건수
      buy_fill 실제 주문(체결 + 미체결)의 체결 여부 = '종가 경매 가격 ≤ 주문 한도' 로 맞는 건수
      tp       실제 본장 익절 중, 그날 1분 기록에 그 가격 이상의 거래가 있는 건수
      tp_miss  반대 경우: 1분 기록으로는 +5% 목표가 위 거래가 있었는데(시뮬레이션이라면 익절) 실제로는 안 팔린 것 — 시뮬레이션이 실제보다 좋게 나오는 쪽"""
    if not (os.path.exists(facts_path) and os.path.exists(trades_path)):
        return None
    F = json.load(open(facts_path)); lt = pd.read_csv(trades_path, dtype=str, keep_default_na=False)
    out = dict(buy_n=0, buy_px_ok=0, buy_px_diff=[], order_n=0, order_fill_ok=0, order_fill_diff=[], tp_n=0, tp_ok=0, tp_diff=[], other_n=0, tp_miss=[])
    for k, v in F.items():
        d, t = k.split('|'); cp = PRINTS.get((t, d))
        if not v.get('buy'):
            continue
        out['buy_n'] += 1
        if cp and abs(cp[0] - float(v['buy_px'])) < 0.00051:
            out['buy_px_ok'] += 1
        else:
            out['buy_px_diff'].append(dict(key=k, real=v['buy_px'], sim=cp[0] if cp else None))
    for r in lt.itertuples():
        lim = REAL_LIMIT.get((r.symbol, r.order_date)); cp = PRINTS.get((r.symbol, r.order_date))
        if lim is None or cp is None or r.status not in ('closed', 'open', 'unfilled'):
            continue
        out['order_n'] += 1; real = r.status != 'unfilled'; sim = cp[0] <= lim + 1e-9
        if real == sim:
            out['order_fill_ok'] += 1
        else:
            out['order_fill_diff'].append(dict(key=f'{r.order_date}|{r.symbol}', real='체결' if real else '미체결', close=cp[0], limit=lim))
    for k, v in F.items():
        if not v.get('closed'):
            continue
        d, t = k.split('|'); bars = minutes.get((t, d))
        if bars is None:
            continue
        d0 = datetime.strptime(d, '%Y-%m-%d').date(); avg = float(v['buy_px']); tgt = round_px(avg * (1 + TP) + 1e-9)
        last = max(v['sell'], key=lambda x: x['et']); t_exit = datetime.strptime(last['et'], '%Y-%m-%d %H:%M')
        if v['kind'] in ('익절 +5%', '익절(시작가)'):                # 실제 본장 익절 → 그날 1분 기록에 그 가격 이상 거래가 있나
            out['tp_n'] += 1; ok = True
            for s_ in v['sell']:
                if not s_['kind'].startswith('익절'):
                    continue
                x = bars.day(datetime.strptime(s_['et'][:10], '%Y-%m-%d').date(), 570, 959)
                if x is None or not (x[2] >= float(s_['px']) - 0.0051).any():
                    ok = False
            out['tp_ok'] += ok
            if not ok:
                out['tp_diff'].append(k)
            continue
        if v['kind'].startswith('직접 매도') or '+' in v['kind']:      # 사람이 직접 판 것 · 본장 밖 매도는 본장 익절과 견줄 수 없음
            continue
        out['other_n'] += 1
        dd = d0; hit = None
        while hit is None:
            dd = next_day(dd)
            if dd > t_exit.date():
                break
            x = bars.day(dd, 570, 959)
            if x is None:
                continue
            for j in range(len(x[0])):
                tm = datetime(dd.year, dd.month, dd.day, int(x[0][j]) // 60, int(x[0][j]) % 60)
                if tm >= t_exit:
                    break
                first = int(x[0][j]) == 570                       # 09:30 봉: 주문이 30초쯤 들어가므로 시작가가 목표 위이거나 그 분이 목표 위에서 끝났을 때만
                if (first and (x[1][j] >= tgt - 1e-9 or x[4][j] > tgt + 1e-9)) or (not first and through(x[2][j], tgt)):
                    hit = dict(key=k, when=tm.strftime('%Y-%m-%d %H:%M'), high=float(x[2][j]), target=tgt, vol=int(x[5][j]), real=v['kind'], real_pct=v['ret_pct']); break
        if hit:
            out['tp_miss'].append(hit)
    return out


def main():
    sigs = {w: load_signals(w) for w in ('live', 'fix')}
    union = pd.concat(sigs.values()).drop_duplicates(['date', 'ticker'])
    src = os.environ.get('SIM_DATA', '')
    if not src:                                              # GitHub Actions: 새 신호의 종가 경매 체결 기록을 받아 둔다(시세 조회만)
        try:
            fetch_close_prints(union)
        except Exception as e:
            print('  종가 경매 체결 기록 받기 실패(있는 것만 씀):', type(e).__name__, str(e)[:100])
    PRINTS.clear(); PRINTS.update(load_close_prints())
    REAL_LIMIT.clear(); REAL_LIMIT.update(load_real_limits())
    minutes, official, early, _ = load_dir(src) if src else fetch_inputs(union)
    out = {}
    for w, sig in sigs.items():
        T, E, S = simulate(sig, minutes, official, early)
        out[w] = (T, E, S, summarize(T, E, S, sig))
    T, E, S, J = out[MAIN_WORLD]
    J['world'] = MAIN_WORLD; J['world_kr'] = WORLD_KR[MAIN_WORLD]
    J['alt'] = {}
    for key, label, kw in VARIANTS:                          # 가정을 바꿨을 때(앱에 범위로 표시)
        T2, E2, S2 = simulate(sigs[MAIN_WORLD], minutes, official, early, **kw)
        j2 = summarize(T2, E2, S2, sigs[MAIN_WORLD])
        J['alt'][key] = dict(label=label, final_krw=j2['final_krw'], mdd=j2['mdd'], acct_mean=j2['acct_mean'], acct_win=j2['acct_win'], n_done=j2['n_done'])
    J['worlds'] = {w: dict(label=WORLD_KR[w], final_krw=v[3]['final_krw'], mdd=v[3]['mdd'], n_signals=v[3]['n_signals'], n_done=v[3]['n_done'],
                           acct_mean=v[3]['acct_mean'], acct_win=v[3]['acct_win'], solo_mean=v[3]['solo_mean'], solo_n=v[3]['solo_n']) for w, v in out.items()}
    # 병합·분할에 기대는 신호만 따로 (fix 에만 있는 신호의 건별 결과)
    if os.path.exists(RESCAN):
        r = pd.read_csv(RESCAN, dtype=str, keep_default_na=False)
        raw = set(zip(r.loc[r['world'] == 'raw', 'date'], r.loc[r['world'] == 'raw', 'ticker']))
        Tf = out['fix'][0]
        dep = Tf[[(a, b) not in raw and c == 'rescan' for a, b, c in zip(Tf['signal_date'], Tf['ticker'], Tf['src'])]]
        rest = Tf[[(a, b) in raw for a, b in zip(Tf['signal_date'], Tf['ticker'])]]
        def st(x):
            x = x[(x['solo'] == 'filled') & x['ret_pct'].notna()]
            return dict(n=int(len(x)), mean=float(x['ret_pct'].mean()) if len(x) else None, win=float((x['ret_pct'] > 0).mean()) if len(x) else None,
                        sl=float((x['exit'] == 'sl').mean()) if len(x) else None)
        J['split_dep'] = dict(dep=st(dep), rest=st(rest))
    os.makedirs('data', exist_ok=True)
    for c in OUT_COLS:
        if c not in T.columns:
            T[c] = np.nan
    T[OUT_COLS].to_csv('data/sim_realistic.csv', index=False, float_format='%.6g')
    Eo = E.copy()
    Eo['equity_krw'] = (E['equity_usd'] / S['start_usd'] * START_KRW).round(0)
    Ef = out['fix'][1].set_index('date')['equity_usd'] / out['fix'][2]['start_usd'] * START_KRW
    Eo['equity_krw_fix'] = Eo['date'].map(Ef).round(0)
    for c in ('equity_usd', 'cash_usd', 'stock_usd'):
        Eo[c] = Eo[c].round(2)
    Eo.to_csv('data/sim_equity.csv', index=False)
    try:                                                     # 실제 계좌와 나란히 볼 것 + 보유 중 최고·최저가
        J['live_compare'] = live_compare(minutes, official, early)
        J['live_detail_rows'] = live_detail(minutes)
        J['fidelity'] = fidelity(minutes)
    except Exception as e:
        print('  실제 계좌 비교 자료 만들기 실패:', type(e).__name__, str(e)[:120]); J['live_compare'] = None
    json.dump(J, open('data/sim_realistic.json', 'w'), ensure_ascii=False, indent=1, default=str)
    a = J['alt']
    msg = (f"시뮬레이션({J['first']}~{J['last']}, {WORLD_KR[MAIN_WORLD]}): 신호 {J['n_signals']} → 산 것 {J['n_bought']} · 안 사짐 {J['n_unfilled']} · 건너뜀 {J['n_skipped']} · 자료 없음 {J['n_no_data']} | "
           f"{' · '.join(f'{k} {v}' for k, v in J['exits'].items())} | 100만 원 → {J['final_krw']:,.0f}원 (최대 낙폭 {J['mdd'] * 100:.0f}%) | "
           f"산 것 한 건당 평균 {J['acct_mean']:+.2f}% · 이긴 비율 {J['acct_win'] * 100:.0f}% | "
           f"본장 밖 매도 없으면 {a['ext_off']['final_krw']:,.0f}원 · 까다롭게 {a['ext_strict']['final_krw']:,.0f}원 · 병합 종목 포함 {J['worlds']['fix']['final_krw']:,.0f}원")
    print(msg); print(f'::notice title=sim::{msg}')


if __name__ == '__main__':
    try:
        main()
    except Exception:
        import traceback; tb = traceback.format_exc()
        print(tb); print('::error title=sim::' + tb.replace('\n', ' | ')[-900:]); raise
