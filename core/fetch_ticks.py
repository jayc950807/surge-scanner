#!/usr/bin/env python3
"""검증용(주문·계좌와 무관): 정해 준 종목·시간대의 체결 내역(틱)을 받아 data/tick_checks.csv 에 더한다. 시세 조회만 한다.
쓰는 곳: 시뮬레이션이 '목표가 위 거래가 있었다'고 본 순간에 실제로 어떤 거래였는지(거래소·조건) 확인할 때.
실행: TICK_SPECS="DUKR,2026-12-17,09:50,10:00;AIRJ,2026-11-19,09:29,09:32" python core/fetch_ticks.py   (시각은 미국 동부)"""
import os, sys
from datetime import datetime, timezone
import pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import alpaca_data as ad

OUT = 'data/tick_checks.csv'
COLS = ['date', 'ticker', 't_et', 'px', 'size', 'cond', 'exch']


def ticks(sym, day, hm0, hm1):
    d = datetime.strptime(day, '%Y-%m-%d')
    t0 = datetime(d.year, d.month, d.day, int(hm0[:2]), int(hm0[3:5]), tzinfo=ad.NY); t1 = datetime(d.year, d.month, d.day, int(hm1[:2]), int(hm1[3:5]), tzinfo=ad.NY)
    q = dict(start=t0.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'), end=t1.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'), feed='sip', limit=10000)
    out = []
    while True:
        j = ad.get(f'{ad.DATA_URL}/v2/stocks/{sym}/trades', q, allow_400=True)
        if j is None:
            return out
        for t in j.get('trades') or []:
            ts = pd.Timestamp(t['t']).tz_convert(ad.NY)
            out.append((day, sym, ts.strftime('%H:%M:%S.%f')[:12], repr(float(t['p'])), str(int(t.get('s') or 0)), ''.join(t.get('c') or []), t.get('x', '')))
        if not j.get('next_page_token'):
            return out
        q['page_token'] = j['next_page_token']


def main():
    specs = [s.split(',') for s in os.environ.get('TICK_SPECS', '').split(';') if s.strip()]
    rows = []
    for sym, day, a, b in specs:
        r = ticks(sym.strip(), day.strip(), a.strip(), b.strip()); rows += r
        print(f'{sym} {day} {a}~{b}: {len(r)}건')
        for x in r[:400]:
            print('   ', x[2], x[3], x[4], repr(x[5]), x[6])
    old = pd.read_csv(OUT, dtype=str, keep_default_na=False) if os.path.exists(OUT) else pd.DataFrame(columns=COLS)
    df = pd.concat([old, pd.DataFrame(rows, columns=COLS)], ignore_index=True).drop_duplicates().sort_values(['date', 'ticker', 't_et']).reset_index(drop=True)
    os.makedirs('data', exist_ok=True); df.to_csv(OUT, index=False)
    print(f'{OUT} {len(df)}행')


if __name__ == '__main__':
    main()
