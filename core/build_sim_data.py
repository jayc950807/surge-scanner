#!/usr/bin/env python3
"""
시뮬레이션용 데이터 만들기 (GitHub Actions 에서 실행 — Alpaca 키 필요). 주문·계좌와는 무관.

왜 필요한가:
  2026-10-26 전에는 '마감 전(15:46) 스캔'이 없었다. 그때 기록된 신호는 '마감 뒤 스캔'에서 잡힌 것 중 15:30 에도 조건이
  맞았던 것뿐이라, '15:30 에는 맞았지만 마감 때는 안 맞은' 신호가 통째로 빠져 있다(실제 봇은 이런 신호도 산다).
  → 지금 스캐너 코드(check_signals 등)를 그대로 써서 과거 날짜마다 '그날 15:46 에 봇이 봤을 신호'를 다시 만든다.

하는 일:
  1) 종목 목록(지금 상장 + 상장폐지), 원시 일봉, 분할 내역을 받는다.
  2) 날짜 D 마다: 전날 기준 감시목록(RSI7<45 · 연속하락≥3 …) → D 의 09:30~15:30 1분봉으로 임시 일봉 → check_signals.
     (빠르게 하려고 'D 일봉의 고저 폭 > 15%'인 종목만 본다 — 신호 조건이 15:30 까지 폭 > 20% 라 빠지는 것이 없다.)
  3) 실제 마감 전 스캔 기록(2026-10-26~)과 비교해 재현이 되는지 확인한다.
  4) 모든 신호(다시 만든 것 + 실제 기록)의 1분봉(장전·장후 포함)과 공식 종가, 거래소 달력을 저장한다.

출력: /tmp/simdata/  rescan_signals.csv · rescan_compare.txt · minutes.parquet · daily.parquet · calendar.csv · watch_sizes.csv
"""
import os, sys, glob, time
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
PRE_RANGE = 0.15                                            # 빠른 거르기: D 일봉 (고가−저가)/저가 > 15%
t00 = time.time()


def log(*a):
    print(f'[{time.time() - t00:6.0f}s]', *a, flush=True)


def universe():
    """지금 스캐너와 같은 기준(ohlcv_cache.filter_universe). 상장폐지 종목은 '그때는 거래됐던 종목'이므로 같은 이름·거래소 기준으로 포함."""
    act = ad.assets('active'); ina = ad.assets('inactive')
    u1 = cache.filter_universe(act); u1['active'] = True
    b = ina.copy()
    b['symbol'] = b['symbol'].astype(str); b['name'] = b['name'].fillna('').astype(str)
    ok = (b['exchange'].isin(cache.EXCHANGES) & b['symbol'].str.fullmatch(r'[A-Z]{1,5}') & ~b['symbol'].str.endswith('W')
          & ~b['symbol'].isin(LEVERAGED_ETF) & ~b['name'].str.contains(cache.NON_COMMON))
    u2 = b.loc[ok, ['symbol', 'name', 'exchange']].drop_duplicates('symbol'); u2['active'] = False
    u2 = u2[~u2['symbol'].isin(set(u1['symbol']))]
    u = pd.concat([u1, u2], ignore_index=True)
    log(f'종목: 상장 {len(u1)} + 상장폐지 {len(u2)} = {len(u)}')
    return u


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
    days = [d for d in sorted(cnt.index) if cnt[d] >= 500]             # 캐시와 같은 기준: 500종목 미만인 날은 버림
    if last_day is None:                                               # 오늘 장이 안 끝났으면 오늘 일봉은 쓰지 않음
        days = [d for d in days if d < today.isoformat()]
    db = db[db['date'].isin(days)]
    log(f'일봉 {len(db):,}행 · {db["ticker"].nunique()}종목 · {days[0]} ~ {days[-1]} ({len(days)}거래일)')
    sp = ad.corporate_actions(pd.to_datetime(HIST_FROM).date() - timedelta(days=30), today + timedelta(days=10))
    sp = sp[sp['type'].astype(str).str.contains('split')].copy()
    sp['old_rate'] = pd.to_numeric(sp['old_rate'], errors='coerce'); sp['new_rate'] = pd.to_numeric(sp['new_rate'], errors='coerce')
    sp = sp.drop_duplicates('id')
    log(f'분할 {len(sp)}건')
    sp.to_csv(f'{OUT}/splits.csv', index=False)
    cal = ad.calendar('2026-01-01', (today + timedelta(days=14)).isoformat())
    cal.to_csv(f'{OUT}/calendar.csv', index=False)
    early = set(cal.loc[cal['close'].astype(str).str[:5] < '16:00', 'date'].astype(str)) if len(cal) else set()
    log(f'달력 {len(cal)}일 · 조기 마감일 {sorted(d for d in early if d >= START)}')

    by = {tk: g for tk, g in db.groupby('ticker', sort=False)}
    didx = {d: i for i, d in enumerate(days)}
    day_rows = {d: g for d, g in db.groupby('date', sort=False)}
    scan_days = [d for d in days if d >= START]
    sig_rows = []; watch = []; diag = []
    full_wl_days = set(scan_days[-4:])                                 # 마지막 며칠은 감시목록 전체를 만들어 실제 로그의 종목 수와 비교
    for D in scan_days:
        i = didx[D]
        if i < 30:
            continue
        prev = days[i - 1]; win = days[max(0, i - sc.HISTORY_DAYS):i]   # 캐시의 마지막 130거래일(전날까지)
        w0 = win[0]
        today_bars = day_rows[D]
        rng = (today_bars['high'] - today_bars['low']) / today_bars['low'].where(today_bars['low'] > 0)
        cand = today_bars.loc[rng > PRE_RANGE, 'ticker'].tolist()
        pool = sorted(set(by) if D in full_wl_days else set(cand))
        parts = []
        for tk in pool:
            g = by[tk]
            h = g[(g['date'] >= w0) & (g['date'] <= prev)]
            if len(h) >= 12:
                parts.append(h)
        if not parts:
            continue
        long = pd.concat(parts, ignore_index=True); long['raw_close'] = long['close']
        # (가) 전날 마감 뒤 스캔이 만든 감시목록 — scan_frames 와 같은 조건
        fr_prev = cache.per_ticker(cache.adjust_splits(long, sp, prev).sort_values(['ticker', 'date']))
        wl = []
        for tk, df in fr_prev.items():
            close = df['Close'].astype(float)
            raw_last = float(df['raw_close'].iloc[-1]); avg_vol = float(df['Volume'].astype(float).tail(20).mean())
            if raw_last < MIN_PRICE * 0.9 or avg_vol < MIN_VOLUME:
                continue
            r7 = calc_rsi_wilder(close, 7)
            if pd.isna(r7.iloc[-1]) or float(r7.iloc[-1]) >= WATCHLIST_RSI7:
                continue
            if sc.calc_consec_down(close) >= WATCHLIST_CONSEC:
                wl.append(tk)
        n_full = len(wl) if D in full_wl_days else None
        wl_c = sorted(set(wl) & set(cand))
        watch.append(dict(date=D, candidates=len(cand), watch_and_cand=len(wl_c), watchlist_full=n_full))
        if not wl_c:
            continue
        # (나) 그날 15:30 까지의 1분봉 → 임시 일봉 (실제 스캔이 보는 것: 봉 시각 ≤ 15:30, 기록 85건과 100% 일치 확인)
        d0 = datetime.strptime(D, '%Y-%m-%d')
        mb = ad.minute_bars(wl_c, d0.replace(hour=9, minute=30, tzinfo=ad.NY), d0.replace(hour=15, minute=31, tzinfo=ad.NY), adjustment='raw', chunk=100)
        if mb.empty:
            continue
        ts = mb['t'].dt.tz_convert(ad.NY); hm = ts.dt.hour * 60 + ts.dt.minute
        mb = mb[(hm >= 570) & (hm <= 930) & (ts.dt.strftime('%Y-%m-%d') == D)].sort_values('t')
        intra = {tk: g.rename(columns={'o': 'Open', 'h': 'High', 'l': 'Low', 'c': 'Close', 'v': 'Volume'})[['Open', 'High', 'Low', 'Close', 'Volume']].astype(float)
                 for tk, g in mb.groupby('symbol', sort=False)}
        # (다) 판정 — preclose_scan 과 같게: 일봉(전날까지, D 기준 분할 보정) + 임시 일봉 → check_signals
        fr_d = cache.per_ticker(cache.adjust_splits(long[long['ticker'].isin(wl_c)], sp, D).sort_values(['ticker', 'date']))
        for tk in wl_c:
            df = fr_d.get(tk)
            if df is None or len(df) < 25:
                continue
            bar = sc.partial_bar(intra.get(tk))
            if bar is None:
                continue
            df2 = pd.concat([df[['Open', 'High', 'Low', 'Close', 'Volume']], pd.DataFrame([bar], index=[pd.Timestamp(D)])])
            for strat, f in sc.check_signals(df2, True, True):
                rec = dict(date=D, ticker=tk, strategy=strat, price_1530=bar['Close']); rec.update(f); sig_rows.append(rec)
        if len(watch) % 20 == 0:
            log(f'{D}: 후보 {len(cand)} · 감시목록∩후보 {len(wl_c)} · 누적 신호 {len(sig_rows)}')
    R = pd.DataFrame(sig_rows)
    R = R.merge(uni.rename(columns={'symbol': 'ticker'})[['ticker', 'name', 'exchange', 'active']], on='ticker', how='left')
    R.to_csv(f'{OUT}/rescan_signals.csv', index=False)
    pd.DataFrame(watch).to_csv(f'{OUT}/watch_sizes.csv', index=False)
    log(f'다시 만든 신호 {len(R)}행 · {R.drop_duplicates(["date", "ticker"]).shape[0]}건(종목·날짜)')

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
    mine = set(zip(R['date'], R['ticker'], R['strategy'].astype(str))) if len(R) else set()
    mine_live = {k for k in mine if k[0] >= LIVE_FROM}
    lp = {(a, b) for a, b, _ in live}; mp = {(a, b) for a, b, _ in mine_live}
    lines = [f'실제 마감 전 스캔 기록({LIVE_FROM}~): 종목·날짜 {len(lp)}건 (전략별 {len(live)}행)',
             f'다시 만든 것(같은 기간): 종목·날짜 {len(mp)}건 (전략별 {len(mine_live)}행)',
             f'둘 다 {len(lp & mp)} · 실제에만 {len(lp - mp)} · 다시 만든 것에만 {len(mp - lp)}',
             '실제에만: ' + ', '.join(f'{a} {b}' for a, b in sorted(lp - mp)),
             '다시 만든 것에만: ' + ', '.join(f'{a} {b}' for a, b in sorted(mp - lp))]
    for a, b in sorted(lp & mp):
        try:
            p0 = float(live_px[(a, b)]); p1 = float(R[(R['date'] == a) & (R['ticker'] == b)]['price_1530'].iloc[0])
            if abs(p0 - p1) > 1e-6:
                lines.append(f'  15:30 가격 다름: {a} {b} 실제 {p0} / 다시 {p1}')
        except (ValueError, KeyError):
            pass
    open(f'{OUT}/rescan_compare.txt', 'w').write('\n'.join(lines) + '\n')
    for ln in lines:
        log(ln[:600])

    # ── 시뮬레이션에 쓸 신호: 2026-10-26 전은 다시 만든 것, 그 뒤는 실제 기록 ──
    pairs = sorted({(a, b) for a, b in zip(R['date'], R['ticker']) if a < LIVE_FROM} | lp | mp)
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
    msg = f'신호 {len(pairs)}건 · 1분봉 {len(M):,}행 · 못 받음 {len(miss)}건 · 실제 기록과 일치 {len(lp & mp)}/{len(lp)} (다시 만든 것에만 {len(mp - lp)})'
    log(msg); print(f'::notice title=simdata::{msg}')


if __name__ == '__main__':
    main()
