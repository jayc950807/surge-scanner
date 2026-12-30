#!/usr/bin/env python3
"""확인용(주문·계좌와 무관): 한국 낮 주간거래 시간대(뉴욕 20:00~04:00, Blue Ocean 야간 거래소)의 과거 1분봉을 받을 수 있는지 본다.
시뮬레이션 신호 중 달마다 몇 건씩 골라 feed=boats / sip 로 요청해 봉 수를 비교한다."""
import os, sys
import pandas as pd
from datetime import datetime, timedelta
sys.path.insert(0, os.path.dirname(__file__))
import alpaca_data as ad

r = pd.read_csv('data/preclose_rescan.csv', dtype=str, keep_default_na=False)
r = r[r['world'] == 'fix'].drop_duplicates(['date', 'ticker'])
pick = pd.concat([g.head(4) for _, g in r.groupby(r['date'].str[:7])])
pick = pd.concat([pick, r[r['ticker'].isin(['TVGN', 'BVC', 'LGVN', 'JAGX', 'BRAI']) & (r['date'] >= '2026-10-26')]]).drop_duplicates(['date', 'ticker'])
rows = []
for x in pick.itertuples():
    d0 = datetime.strptime(x.date, '%Y-%m-%d')
    a = d0.replace(hour=20, minute=0, tzinfo=ad.NY); b = (d0 + timedelta(days=4)).replace(hour=4, minute=0, tzinfo=ad.NY)
    out = dict(date=x.date, ticker=x.ticker)
    for feed in ('boats', 'sip'):
        try:
            m = ad.bars([x.ticker], '1Min', a.isoformat(), b.isoformat(), 'raw', feed=feed, chunk=1)
            if len(m):
                t = m['t'].dt.tz_convert(ad.NY); hm = t.dt.hour * 60 + t.dt.minute
                on = m[(hm >= 1200) | (hm < 240)]
                out[feed + '_all'] = len(m); out[feed + '_night'] = len(on); out[feed + '_night_vol'] = int(on['v'].sum())
                if feed == 'boats' and len(on):
                    out['first'] = t[on.index[0]].strftime('%m-%d %H:%M'); out['hi'] = float(on['h'].max()); out['lo'] = float(on['l'].min())
            else:
                out[feed + '_all'] = 0; out[feed + '_night'] = 0
        except Exception as e:
            out[feed + '_err'] = f'{type(e).__name__}: {str(e)[:120]}'
    rows.append(out)
    print(out, flush=True)
R = pd.DataFrame(rows)
print(R.to_string())
n = len(R); got = int((R.get('boats_night', pd.Series([0] * n)).fillna(0) > 0).sum())
msg = f'야간(20:00~04:00) 1분봉: {n}건 중 boats 로 받은 것 {got}건 · 달별 ' + ', '.join(f"{k} {int((g.get('boats_night', pd.Series(dtype=float)).fillna(0) > 0).sum())}/{len(g)}" for k, g in R.groupby(R['date'].str[:7]))
print(msg); print(f'::notice title=overnight::{msg}')
