#!/usr/bin/env python3
"""검증용(주문·계좌와 무관): 신호가 난 날의 '종가 경매 체결' 기록을 거래 내역(틱)에서 받아 data/close_prints.csv 로 저장한다.
받는 방법과 쓰는 이유는 core/sim_realistic.py 의 fetch_close_prints · load_close_prints 설명 참고. 이미 받은 (날짜, 종목)은 다시 받지 않는다.
실행: python core/fetch_close_prints.py [--all]"""
import os, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import sim_realistic as S

sig = pd.concat([S.load_signals(w) for w in ('live', 'fix')]).drop_duplicates(['date', 'ticker'])
n = S.fetch_close_prints(sig, refetch='--all' in sys.argv)
P = S.load_close_prints()
msg = f'종가 경매 체결 기록: 신호 {len(sig)}건 중 {len(P)}건에 가격 있음(경매 체결 {sum(1 for v in P.values() if v[1] == "6")} · 공식 종가만 {sum(1 for v in P.values() if v[1] == "M")}) · 이번에 새로 {n}건'
print(msg); print(f'::notice title=close-prints::{msg}')
