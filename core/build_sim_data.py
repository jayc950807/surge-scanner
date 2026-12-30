#!/usr/bin/env python3
"""
시뮬레이션용 데이터 만들기 (GitHub Actions 에서 실행 — Alpaca 키 필요). 주문·계좌와는 무관.

왜 필요한가:
  2026-10-26 전에는 '마감 전(15:46) 스캔'이 없었다. 그때 기록된 신호는 '마감 뒤 스캔'에서 잡힌 것 중 15:30 에도 조건이
  맞았던 것뿐이라, '15:30 에는 맞았지만 마감 때는 안 맞은' 신호가 통째로 빠져 있다(실제 봇은 이런 신호도 산다).
  → 지금 스캐너 코드(check_signals 등)를 그대로 써서 과거 날짜마다 '그날 15:46 에 봇이 봤을 신호'를 다시 만든다.

하는 일:
  1) 종목 목록(지금 대상 + 그때는 상장돼 있었지만 지금은 빠진 종목), 원시 일봉, 분할·종목코드 변경 내역을 받는다.
  2) 날짜 D 마다: 전날 기준 감시목록(RSI7<45 · 연속하락≥3 …) → D 의 09:30~15:30 1분봉으로 임시 일봉 → check_signals.
     (빠르게 하려고 'D 일봉의 고저 폭 > 15%'인 종목만 본다 — 신호 조건이 15:30 까지 폭 > 20% 라 빠지는 것이 없다.)
  3) 실제 마감 전 스캔 기록(2026-10-26~)과 비교한다. 'asis'(저장소의 실제 캐시·분할 표 그대로)는 실제 기록과 똑같이 나와야 한다.
  4) 모든 신호(다시 만든 것 + 실제 기록)의 1분봉(장전·장후 포함)과 공식 종가, 거래소 달력을 저장한다.

출력: /tmp/simdata/  rescan_signals.csv · rescan_compare.txt · minutes.parquet · daily.parquet · calendar.csv · watch_sizes.csv
"""
import os, sys, glob, time, re
import numpy as np, pandas as pd
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(__file__))
import alpaca_data as ad
import ohlcv_cache as cache
import scanner as sc
from shared_config import LEVERAGED_ETF, MIN_PRICE, MIN_VOLUME, WATCHLIST_RSI7, WATCHLIST_CONSEC, calc_rsi_wilder, is_us_trading_day

OUT = '/tmp/simdata'
START = os.environ.get('RESCAN_START', '2026-03-11')        # 시뮬레이션 시작일 (v6 기록이 시작된 날)
HIST_FROM = os.environ.get('RESCAN_HIST_FROM', '2025-08-18')   # 일봉을 받기 시작하는 날 (130거래일 창 + 여유)
LIVE_FROM = '2026-10-26'                                    # 실제 마감 전 스캔이 시작된 날
MIN_DAY_ROWS = 500
DEBUG_SYMS = ['UPLD', 'IPXG', 'KPTI', 'AES', 'ELRY', 'AOMC', 'NXTT', 'TOP']   # 종목 목록에 어떻게 나오는지 기록(검증용)
MEMBER_FROM = '2026-10-21'                                  # 이 날부터는 실제 캐시가 '그날 저녁' 받은 것만 쌓였다 → 그날의 대상 종목을 캐시로 알 수 있다
PRE_RANGE = 0.15                                            # 빠른 거르기: D 일봉 (고가−저가)/저가 > 15%
t00 = time.time()


def log(*a):
    print(f'[{time.time() - t00:6.0f}s]', *a, flush=True)


def universe():
    """지금 스캐너와 같은 기준(ohlcv_cache.filter_universe) + '그때는 상장돼 있었지만 지금은 빠진 종목'.
    지금 빠진 종목(상장폐지·장외 이동·거래 정지)은 이름·종목코드 기준만 본다 — 거래소 일봉(SIP)은 상장돼 있던 동안만 있어서 장외 시절은 저절로 빠진다."""
    act = ad.assets('active'); ina = ad.assets('inactive')
    u1 = cache.filter_universe(act); u1['active'] = True
    b = pd.concat([act, ina], ignore_index=True)
    b['symbol'] = b['symbol'].astype(str); b['name'] = b['name'].fillna('').astype(str)
    ok = (b['symbol'].str.fullmatch(r'[A-Z]{1,5}') & ~b['symbol'].str.endswith('W')
          & ~b['symbol'].isin(LEVERAGED_ETF) & ~b['name'].str.contains(cache.NON_COMMON))
    u2 = b.loc[ok, ['symbol', 'name', 'exchange']].drop_duplicates('symbol'); u2['active'] = False
    u2 = u2[~u2['symbol'].isin(set(u1['symbol']))]
    u1['src'] = 'now'; u2['src'] = 'assets'
    u = pd.concat([u1, u2], ignore_index=True)
    # Alpaca 종목 목록에서 아예 사라진 종목(인수·상장폐지 뒤 삭제)도 있다 → 실제 캐시에 있던 종목과 옛 신호 기록의 종목을 더한다.
    # 실제 캐시의 종목은 그때 스캐너가 이름까지 걸러서 넣은 것. 옛 기록 종목은 이름을 알 수 없어 출처(legacy)를 남기고 결과에서 따로 확인한다.
    have = set(u['symbol']); extra = []
    ok_sym = lambda t: bool(re.fullmatch(r'[A-Z]{1,5}', t)) and not t.endswith('W') and t not in LEVERAGED_ETF
    for t in sorted(cache_tickers()):
        if t not in have and ok_sym(t):
            extra.append(dict(symbol=t, name='', exchange='', active=False, src='cache')); have.add(t)
    for t in sorted(legacy_tickers()):
        if t not in have and ok_sym(t):
            extra.append(dict(symbol=t, name='', exchange='', active=False, src='legacy')); have.add(t)
    if extra:
        u = pd.concat([u, pd.DataFrame(extra)], ignore_index=True)
    log(f'종목: 지금 대상 {len(u1)} + 지금은 빠진 종목 {len(u2)} + 실제 캐시에만 {sum(e["src"] == "cache" for e in extra)} + 옛 기록에만 {sum(e["src"] == "legacy" for e in extra)} = {len(u)}')
    u['active'] = u['active'].astype(bool)
    for t in DEBUG_SYMS:
        a = b[b['symbol'].astype(str).str.startswith(t)]
        log(f'  [확인] {t}: ' + ('; '.join(f"{r.symbol}|{r.name[:40]}|{r.exchange}|{getattr(r, 'status', '')}|{getattr(r, 'tradable', '')}" for r in a.head(4).itertuples()) or '종목 목록에 없음'))
    return u


def cache_tickers():
    out = set()
    for p in glob.glob(os.path.join(cache.CACHE_DIR, '????-??-??.parquet')):
        out |= set(pd.read_parquet(p, columns=['ticker'])['ticker'].astype(str))
    return out


def legacy_tickers():
    out = set(); etf = set()
    files = glob.glob('data/signal_*.csv') + ['data/closed_positions.csv', 'data/preclose_backfill.csv', 'data/open_positions.csv']
    for f in files:
        try:
            x = pd.read_csv(f, dtype=str, keep_default_na=False)
        except Exception:
            continue
        if 'ticker' not in x.columns:
            continue
        out |= set(x['ticker'])
        if 'etf' in x.columns:
            etf |= set(x.loc[x['etf'].str.lower() == 'true', 'ticker'])
    return out - etf


def raw_actions(start, end, types):
    """기업행위 원본(모든 열). alpaca_data.corporate_actions 는 분할용 열만 남겨서 종목코드 변경에는 못 쓴다."""
    rows = []
    s = pd.to_datetime(start).date(); e = pd.to_datetime(end).date()
    while s <= e:
        seg_end = min(s + timedelta(days=89), e)
        p = {'types': ','.join(types), 'start': s.isoformat(), 'end': seg_end.isoformat(), 'limit': 1000}
        while True:
            j = ad.get(f'{ad.DATA_URL}/v1/corporate-actions', p)
            for typ, lst in (j.get('corporate_actions') or {}).items():
                for x in lst:
                    x = dict(x); x['type'] = typ; rows.append(x)
            if not j.get('next_page_token'):
                break
            p['page_token'] = j['next_page_token']
        s = seg_end + timedelta(days=1)
    return pd.DataFrame(rows)


def watchlist(frames):
    """전날 마감 뒤 스캔이 만드는 감시목록 — scanner.scan_frames 와 같은 조건."""
    wl = []
    for tk, df in frames.items():
        if len(df) < 12:
            continue
        close = df['Close'].astype(float)
        raw_last = float(df['raw_close'].iloc[-1]); avg_vol = float(df['Volume'].astype(float).tail(20).mean())
        if raw_last < MIN_PRICE * 0.9 or avg_vol < MIN_VOLUME:
            continue
        r7 = calc_rsi_wilder(close, 7)
        if pd.isna(r7.iloc[-1]) or float(r7.iloc[-1]) >= WATCHLIST_RSI7:
            continue
        if sc.calc_consec_down(close) >= WATCHLIST_CONSEC:
            wl.append(tk)
    return wl


class World:
    """한 가지 '데이터 조건'. by: 종목→일봉(날짜순), days: 거래일 목록, sp: 분할 표, ren: 종목코드가 바뀐 날(그날부터의 일봉만 새 코드로 쌓임),
    member: {날짜: 그날 마감 전 스캔 때 대상이던 종목들} — 있는 날짜만 적용(실제 캐시로 알 수 있는 기간)"""
    def __init__(self, name, db, days, sp, ren=None, first=None, last=None, member=None):
        self.name = name; self.days = days; self.sp = sp; self.ren = ren or {}; self.member = member or {}
        self.by = {tk: g for tk, g in db.groupby('ticker', sort=False)}
        self.day_rows = {d: g for d, g in db.groupby('date', sort=False)}
        self.didx = {d: i for i, d in enumerate(days)}
        self.first = first; self.last = last
        self.signals = []; self.watch = []

    def prepare(self, D, full=False):
        """→ (감시목록∩후보, 그 종목들의 일봉(전날까지), 후보 수, 감시목록 전체 크기 또는 None)"""
        if D not in self.didx or (self.first and D < self.first) or (self.last and D > self.last):
            return [], None, 0, None
        i = self.didx[D]
        if i < 30 or D not in self.day_rows:
            return [], None, 0, None
        prev = self.days[i - 1]; w0 = self.days[max(0, i - sc.HISTORY_DAYS)]      # 캐시의 마지막 130거래일(전날까지)
        tb = self.day_rows[D]
        rng = (tb['high'] - tb['low']) / tb['low'].where(tb['low'] > 0)
        cand = tb.loc[rng > PRE_RANGE, 'ticker'].tolist()
        mem = self.member.get(D)
        if mem is not None:                                 # 그날 스캐너의 대상이 아니던 종목(거래 불가·이름 기준 등으로 빠져 있던 것)은 뺀다
            cand = [t for t in cand if t in mem]
        pool = sorted(set(self.by) if full else set(cand))
        parts = []
        for tk in pool:
            g = self.by[tk]
            lo = w0
            x = self.ren.get(tk)
            if x and D >= x:                                # 종목코드가 바뀐 뒤: 실제 캐시에는 바뀐 날부터의 일봉만 새 코드로 쌓인다
                lo = max(lo, x)
            h = g[(g['date'] >= lo) & (g['date'] <= prev)]
            if len(h) >= 12:
                parts.append(h)
        if not parts:
            return [], None, len(cand), (0 if full else None)
        long = pd.concat(parts, ignore_index=True); long['raw_close'] = long['close']
        wl = watchlist(cache.per_ticker(cache.adjust_splits(long, self.sp, prev).sort_values(['ticker', 'date'])))
        wl_c = sorted(set(wl) & set(cand))
        self.watch.append(dict(world=self.name, date=D, candidates=len(cand), watch_and_cand=len(wl_c), watchlist_full=(len(wl) if full else None)))
        return wl_c, long[long['ticker'].isin(wl_c)], len(cand), (len(wl) if full else None)

    def judge(self, D, wl_c, long, intra):
        """마감 전 스캔과 같게: 일봉(전날까지, D 기준 분할 보정) + 15:30 까지의 임시 일봉 → check_signals"""
        if not wl_c:
            return
        fr = cache.per_ticker(cache.adjust_splits(long, self.sp, D).sort_values(['ticker', 'date']))
        for tk in wl_c:
            df = fr.get(tk)
            if df is None or len(df) < 25:
                continue
            bar = sc.partial_bar(intra.get(tk))
            if bar is None:
                continue
            df2 = pd.concat([df[['Open', 'High', 'Low', 'Close', 'Volume']], pd.DataFrame([bar], index=[pd.Timestamp(D)])])
            for strat, f in sc.check_signals(df2, True, True):
                rec = dict(world=self.name, date=D, ticker=tk, strategy=strat, price_1530=bar['Close'], hist_rows=len(df)); rec.update(f); self.signals.append(rec)


def load_repo_cache():
    """저장소에 남아 있는 실제 캐시(봇이 실제로 본 일봉) — 재현 검증용."""
    fr = []
    for p in sorted(glob.glob(os.path.join(cache.CACHE_DIR, '????-??-??.parquet'))):
        f = pd.read_parquet(p); f['date'] = os.path.basename(p)[:10]; fr.append(f)
    if not fr:
        return pd.DataFrame(columns=['ticker', 'date', 'open', 'high', 'low', 'close', 'volume']), []
    db = pd.concat(fr, ignore_index=True)[['ticker', 'date', 'open', 'high', 'low', 'close', 'volume']]
    return db.sort_values(['ticker', 'date']).reset_index(drop=True), sorted(db['date'].unique())


def main():
    os.makedirs(OUT, exist_ok=True)
    today = ad.now_ny().date()
    last_day = today if (ad.now_ny().hour, ad.now_ny().minute) >= (16, 30) and is_us_trading_day(today) else None
    uni = universe()
    syms = uni['symbol'].tolist()
    # ── 일봉(원시) + 분할 ──
    db = ad.daily_bars(syms, HIST_FROM, today, adjustment='raw', chunk=200)
    db = db.rename(columns={'symbol': 'ticker', 'o': 'open', 'h': 'high', 'l': 'low', 'c': 'close', 'v': 'volume'})[['ticker', 'date', 'open', 'high', 'low', 'close', 'volume']]
    db = db.drop_duplicates(['ticker', 'date']).sort_values(['ticker', 'date']).reset_index(drop=True)
    cnt = db.groupby('date').size()
    days = [d for d in sorted(cnt.index) if cnt[d] >= MIN_DAY_ROWS]             # 캐시와 같은 기준: 500종목 미만인 날은 버림
    if last_day is None:                                               # 오늘 장이 안 끝났으면 오늘 일봉은 쓰지 않음
        days = [d for d in days if d < today.isoformat()]
    db = db[db['date'].isin(days)]
    nz = int((db['volume'] == 0).sum())
    have = set(db['ticker'])
    log(f'일봉 {len(db):,}행 · {len(have)}종목 (지금 대상 {len(have & set(uni.loc[uni["active"], "symbol"]))} · 지금은 빠진 종목 {len(have & set(uni.loc[~uni["active"], "symbol"]))}) · {days[0]} ~ {days[-1]} ({len(days)}거래일) · 거래량 0인 행 {nz:,}')
    # 실제 캐시는 '그날 저녁'에 받은 일봉만 쌓는다 → 거래가 없던 날(거래량 0)의 행은 없다. 똑같이 뺀다.
    db_nz = db[db['volume'] > 0]
    sp = ad.corporate_actions(pd.to_datetime(HIST_FROM).date() - timedelta(days=30), today + timedelta(days=10))
    sp = sp[sp['type'].astype(str).str.contains('split')].copy()
    sp['old_rate'] = pd.to_numeric(sp['old_rate'], errors='coerce'); sp['new_rate'] = pd.to_numeric(sp['new_rate'], errors='coerce')
    sp = sp.drop_duplicates('id')
    log(f'분할 {len(sp)}건')
    sp.to_csv(f'{OUT}/splits.csv', index=False)
    # 종목코드 변경: 바뀐 뒤에는 실제 캐시에 새 코드의 일봉이 바뀐 날부터만 쌓인다(그 전 것은 옛 코드에 남음)
    ren = {}
    try:
        nc = raw_actions(pd.to_datetime(HIST_FROM).date() - timedelta(days=30), today + timedelta(days=10), ('name_change',))
        log(f'종목코드·이름 변경 {len(nc)}건 · 열 {list(nc.columns)}')
        nc.to_csv(f'{OUT}/renames.csv', index=False)
        if len(nc) and {'old_symbol', 'new_symbol', 'process_date'} <= set(nc.columns):
            x = nc[nc['old_symbol'].astype(str) != nc['new_symbol'].astype(str)]
            for r in x.sort_values('process_date').itertuples():
                ren[str(r.new_symbol)] = str(r.process_date)[:10]
            log(f'종목코드가 바뀐 것 {len(ren)}건 (예: {list(ren.items())[-5:]})')
    except Exception as e:
        log(f'종목코드 변경 내역을 못 받음: {type(e).__name__}: {str(e)[:200]}')
    cal = ad.calendar('2026-01-01', (today + timedelta(days=14)).isoformat())
    cal.to_csv(f'{OUT}/calendar.csv', index=False)
    early = set(cal.loc[cal['close'].astype(str).str[:5] < '16:00', 'date'].astype(str)) if len(cal) else set()
    log(f'달력 {len(cal)}일 · 조기 마감일 {sorted(d for d in early if d >= START)}')

    cdb, cdays = load_repo_cache()
    # ── 데이터 조건 ──
    #   fix  : 분할을 전부 아는 상태(스캐너가 뜻한 대로)            raw : 분할을 하나도 모르는 상태(분할에 기대는 신호 가려내기)
    #   asis : 저장소의 실제 캐시·실제 분할 표 그대로(2026-10-26~) — 실제 기록과 똑같이 나오는지 검증
    member = {}; nlate = 0
    if cdays:
        per_day = {d: set(g['ticker']) for d, g in cdb.groupby('date', sort=False)}
        first_seen = cdb.groupby('ticker')['date'].min()
        for tk, d in first_seen.items():                               # 캐시에 늦게 들어온 종목: 실제 캐시에는 들어온 날부터의 일봉만 있다
            if d > cdays[0] and (tk not in ren or ren[tk] < d):
                ren[tk] = d; nlate += 1
        for i, d in enumerate(cdays):
            if d >= MEMBER_FROM and i >= 5:                            # D 의 대상 = 직전 5거래일 안에 캐시에 있던 종목(거래 없는 날이 끼어도 되게)
                member[d] = set().union(*[per_day[x] for x in cdays[i - 5:i]])
        log(f'실제 캐시로 대상 종목을 아는 날 {len(member)}일 ({min(member) if member else "-"} ~ {max(member) if member else "-"}) · 늦게 들어온 종목 {nlate}')
    worlds = [World('fix', db_nz, days, sp, ren, member=member), World('raw', db_nz, days, sp.iloc[0:0], ren, member=member)]
    if cdays:
        worlds.append(World('asis', cdb, cdays, cache.load_splits(), None, first=LIVE_FROM))
        log(f'실제 캐시 {len(cdb):,}행 · {cdays[0]} ~ {cdays[-1]} · 실제 분할 표 {len(cache.load_splits())}건')
    scan_days = [d for d in days if d >= START]
    full_days = set(scan_days[-4:])                                    # 마지막 며칠은 감시목록 전체를 만들어 실제 로그의 종목 수와 비교
    for n, D in enumerate(scan_days):
        prep = {}
        for w in worlds:
            prep[w.name] = w.prepare(D, full=(w.name == 'asis' and D in full_days))
        union = sorted(set().union(*[set(p[0]) for p in prep.values()]))
        if union:
            # 그날 15:30 까지의 1분봉 → 임시 일봉 (실제 스캔이 보는 것: 봉 시각 ≤ 15:30, 기록 85건과 100% 일치 확인)
            d0 = datetime.strptime(D, '%Y-%m-%d')
            mb = ad.minute_bars(union, d0.replace(hour=9, minute=30, tzinfo=ad.NY), d0.replace(hour=15, minute=31, tzinfo=ad.NY), adjustment='raw', chunk=100)
            intra = {}
            if not mb.empty:
                ts = mb['t'].dt.tz_convert(ad.NY); hm = ts.dt.hour * 60 + ts.dt.minute
                mb = mb[(hm >= 570) & (hm <= 930) & (ts.dt.strftime('%Y-%m-%d') == D)].sort_values('t')
                intra = {tk: g.rename(columns={'o': 'Open', 'h': 'High', 'l': 'Low', 'c': 'Close', 'v': 'Volume'})[['Open', 'High', 'Low', 'Close', 'Volume']].astype(float)
                         for tk, g in mb.groupby('symbol', sort=False)}
            lost = [t for t in union if t not in intra]
            if lost and D >= LIVE_FROM:
                refetched = []
                for t in lost:                                         # 묶음 요청에서 빠지는 종목이 있다(지금은 상장폐지된 종목 등) → 하나씩 다시
                    try:
                        m1 = ad.minute_bars([t], d0.replace(hour=9, minute=30, tzinfo=ad.NY), d0.replace(hour=15, minute=31, tzinfo=ad.NY), adjustment='raw', chunk=1)
                    except Exception:
                        continue
                    if m1.empty:
                        continue
                    ts1 = m1['t'].dt.tz_convert(ad.NY); hm1 = ts1.dt.hour * 60 + ts1.dt.minute
                    m1 = m1[(hm1 >= 570) & (hm1 <= 930) & (ts1.dt.strftime('%Y-%m-%d') == D)].sort_values('t')
                    if len(m1):
                        intra[t] = m1.rename(columns={'o': 'Open', 'h': 'High', 'l': 'Low', 'c': 'Close', 'v': 'Volume'})[['Open', 'High', 'Low', 'Close', 'Volume']].astype(float)
                        refetched.append(t)
                if refetched:
                    log(f'  {D}: 묶음 요청에서 빠져 하나씩 다시 받은 종목 {refetched}')
            for w in worlds:
                w.judge(D, prep[w.name][0], prep[w.name][1], intra)
        if n % 20 == 0:
            log(f'{D}: ' + ' · '.join(f'{w.name} 후보 {prep[w.name][2]} 감시∩후보 {len(prep[w.name][0])} 누적 {len(w.signals)}' for w in worlds))
    R = pd.DataFrame([r for w in worlds for r in w.signals])
    R = R.merge(uni.rename(columns={'symbol': 'ticker', 'src': 'univ_src'})[['ticker', 'name', 'exchange', 'active', 'univ_src']], on='ticker', how='left')
    R.to_csv(f'{OUT}/rescan_signals.csv', index=False)
    pd.DataFrame([r for w in worlds for r in w.watch]).to_csv(f'{OUT}/watch_sizes.csv', index=False)
    uni.to_csv(f'{OUT}/universe.csv', index=False)
    for w in worlds:
        x = R[R['world'] == w.name]
        log(f'[{w.name}] 신호 {len(x)}행 · {x.drop_duplicates(["date", "ticker"]).shape[0]}건(종목·날짜)')

    # ── 실제 마감 전 스캔 기록과 비교 ──
    live = set(); live_px = {}
    for f in sorted(glob.glob('data/signal_*.csv')):
        d = os.path.basename(f)[7:17]
        if d < LIVE_FROM:
            continue
        x = pd.read_csv(f, dtype=str, keep_default_na=False)
        if 'scan_type' not in x.columns:
            continue
        for r in x[x['scan_type'] == 'preclose'].itertuples():
            live.add((d, r.ticker, str(r.strategy))); live_px[(d, r.ticker)] = getattr(r, 'price_1530', '')
    lp = {(a, b) for a, b, _ in live}
    lines = [f'실제 마감 전 스캔 기록({LIVE_FROM}~): 종목·날짜 {len(lp)}건 (전략별 {len(live)}행)']
    mp_all = set()
    for w in worlds:
        x = R[(R['world'] == w.name) & (R['date'] >= LIVE_FROM)]
        mine = set(zip(x['date'], x['ticker'], x['strategy'].astype(str)))
        mp = {(a, b) for a, b, _ in mine}; mp_all |= mp
        lines += [f'[{w.name}] 같은 기간: 종목·날짜 {len(mp)}건 (전략별 {len(mine)}행) · 둘 다 {len(lp & mp)} · 실제에만 {len(lp - mp)} · 여기에만 {len(mp - lp)} · 전략까지 같은 행 {len(live & mine)}/{len(live)}',
                  f'[{w.name}] 실제에만: ' + ', '.join(f'{a} {b}' for a, b in sorted(lp - mp)),
                  f'[{w.name}] 여기에만: ' + ', '.join(f'{a} {b}' for a, b in sorted(mp - lp))]
        if w.name == 'asis':
            for a, b in sorted(lp & mp):
                try:
                    p0 = float(live_px[(a, b)]); p1 = float(x[(x['date'] == a) & (x['ticker'] == b)]['price_1530'].iloc[0])
                    if abs(p0 - p1) > 1e-6:
                        lines.append(f'  15:30 가격 다름: {a} {b} 실제 {p0} / 다시 {p1}')
                except (ValueError, KeyError):
                    pass
            fw = [r for r in w.watch if r['watchlist_full'] is not None]
            lines.append('[asis] 감시목록 전체 크기(다음 날 쓰는 목록): ' + ', '.join(f"{r['date']} {r['watchlist_full']}" for r in fw))
    open(f'{OUT}/rescan_compare.txt', 'w').write('\n'.join(lines) + '\n')
    for ln in lines:
        log(ln[:900])

    # ── 시뮬레이션에 쓸 신호: 2026-10-26 전은 다시 만든 것, 그 뒤는 실제 기록 ──
    pairs = sorted(set(zip(R['date'], R['ticker'])) | lp)
    log(f'1분봉 받을 신호 {len(pairs)}건 (장전·장후 포함, 신호일 04:00 ~ +10일)')
    parts = []; miss = []
    for n, (D, tk) in enumerate(pairs):
        d0 = datetime.strptime(D, '%Y-%m-%d')
        try:
            m = ad.minute_bars([tk], d0.replace(hour=4, minute=0, tzinfo=ad.NY), (d0 + timedelta(days=10)).replace(hour=20, minute=0, tzinfo=ad.NY), adjustment='raw', chunk=1)
        except Exception as e:
            miss.append((D, tk, f'{type(e).__name__}')); continue
        if m.empty:
            miss.append((D, tk, 'empty')); continue
        m = m[['t', 'o', 'h', 'l', 'c', 'v']].copy()
        m['t'] = m['t'].dt.tz_convert(ad.NY).dt.tz_localize(None)
        m['sym'] = tk; m['sd'] = D
        parts.append(m)
        if n % 50 == 0:
            log(f'  1분봉 {n}/{len(pairs)}')
    M = pd.concat(parts, ignore_index=True)
    M['t'] = M['t'].astype('datetime64[s]')
    for c in 'ohlc':
        M[c] = M[c].astype('float64')
    M['v'] = M['v'].astype('int64')
    M.to_parquet(f'{OUT}/minutes.parquet', index=False, compression='zstd')
    pd.DataFrame(miss, columns=['date', 'ticker', 'why']).to_csv(f'{OUT}/minutes_missing.csv', index=False)
    # 공식 종가(일봉): 신호 종목의 신호일부터 14일
    need = pd.DataFrame(pairs, columns=['date', 'ticker'])
    dd = db[db['ticker'].isin(set(need['ticker']))][['ticker', 'date', 'open', 'high', 'low', 'close', 'volume']]
    dd.to_parquet(f'{OUT}/daily.parquet', index=False)
    pd.DataFrame({'date': days}).to_csv(f'{OUT}/trading_days.csv', index=False)
    msg = f'신호 {len(pairs)}건 · 1분봉 {len(M):,}행 · 못 받음 {len(miss)}건 · ' + ' / '.join(l for l in lines[1:] if '같은 기간' in l)[:600]
    log(msg); print(f'::notice title=simdata::{msg}')


if __name__ == '__main__':
    main()
