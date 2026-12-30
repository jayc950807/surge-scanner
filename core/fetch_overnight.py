#!/usr/bin/env python3
"""검증용(주문·계좌와 무관): 시뮬레이션 신호 전체의 야간 거래소(Blue Ocean) 1분봉을 받아 /tmp/simboats/boats.parquet 로 저장."""
import os, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import sim_realistic as S

sig = pd.concat([S.load_signals(w) for w in ('live', 'fix')]).drop_duplicates(['date', 'ticker'])
B = S.fetch_overnight(sig)
os.makedirs('/tmp/simboats', exist_ok=True)
B['t'] = pd.to_datetime(B['t']).astype('datetime64[s]')
for c in 'ohlc':
    B[c] = B[c].astype('float64')
B['v'] = B['v'].astype('int64')
B.to_parquet('/tmp/simboats/boats.parquet', index=False, compression='zstd')
msg = f'야간 거래소 1분봉: 신호 {len(sig)}건 중 {B.groupby(["sym", "sd"]).ngroups}건에 자료 있음 · {len(B):,}행'
print(msg); print(f'::notice title=boats::{msg}')
