#!/usr/bin/env python3
"""검증용(주문·계좌와 무관): 신호가 난 날의 '종가 경매 체결' 기록을 거래 내역(틱)에서 받아 data/close_prints.csv 로 저장한다.

왜 필요한가: 봇은 종가에 사는 주문(LOC)을 내고, 실제 체결가는 그날 종가 경매 가격이다.
  1분 가격 기록에는 100주 미만 체결이 안 잡혀서, 경매가 작게 열린 날은 16:00 봉이 없고 일봉 종가도 '마지막 큰 체결가'로 남는다.
  실제 계좌의 매수 65건 중 5건이 그런 날이었고, 체결가가 1분 기록의 마지막 가격과 달랐다(예: IPXG 12/01 실제 7.13 · 기록 7.22).
  틱 기록에는 경매 체결(조건 '6' 종가 체결, 'M' 공식 종가)이 수량과 관계없이 남는다 → 그것을 쓴다.

이미 받은 (날짜, 종목)은 다시 받지 않는다. 실행: python core/fetch_close_prints.py [--all]"""
import os, sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import pandas as pd
sys.path.insert(0, os.path.dirname(__file__))
import alpaca_data as A
import sim_realistic as S

OUT = 'data/close_prints.csv'
COLS = ['date', 'ticker', 't_et', 'px', 'size', 'cond', 'exch']
NY = ZoneInfo('America/New_York')
UTC = ZoneInfo('UTC')


def close_minute(day, cal):
    """그날 정규장 마감 시각(분) — 조기 마감일은 13:00"""
    c = cal.get(day)
    return (int(c[:2]) * 60 + int(c[3:5])) if c else 960


def prints_for(sym, day, close_min=960):
    """마감 1분 전 ~ 20분 뒤의 체결 중 종가 경매 표시('6' 또는 'M')가 붙은 것 → [(t_et, px, size, cond, exch)]"""
    d = datetime.strptime(day, '%Y-%m-%d')
    t0 = datetime(d.year, d.month, d.day, close_min // 60, close_min % 60, tzinfo=NY) - timedelta(minutes=1)
    p = dict(start=t0.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%SZ'), end=(t0 + timedelta(minutes=21)).astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%SZ'),
             feed='sip', limit=10000)
    out = []
    while True:
        j = A.get(f'{A.DATA_URL}/v2/stocks/{sym}/trades', p, allow_400=True)
        if j is None:
            return None
        for t in j.get('trades') or []:
            c = t.get('c') or []
            if '6' in c or 'M' in c:
                ts = pd.Timestamp(t['t']).tz_convert(NY)
                out.append((ts.strftime('%H:%M:%S.%f')[:12], float(t['p']), int(t.get('s') or 0), ''.join(c), t.get('x', '')))
        if not j.get('next_page_token'):
            return out
        p['page_token'] = j['next_page_token']


def main():
    sig = pd.concat([S.load_signals(w) for w in ('live', 'fix')]).drop_duplicates(['date', 'ticker'])
    sig['date'] = sig['date'].astype(str).str[:10]
    old = pd.read_csv(OUT, dtype=str, keep_default_na=False) if os.path.exists(OUT) and '--all' not in sys.argv else pd.DataFrame(columns=COLS)
    have = set(zip(old['date'], old['ticker']))
    todo = [(r.date, r.ticker) for r in sig.itertuples() if (r.date, r.ticker) not in have]
    cal = {}
    if todo:
        try:
            for c in A.calendar(min(d for d, _ in todo), max(d for d, _ in todo)).itertuples():
                cal[str(c.date)[:10]] = str(c.close)
        except Exception as e:
            print('달력 조회 실패(16:00 마감으로 봄):', type(e).__name__)
    rows = []; none = 0; bad = 0
    for i, (day, sym) in enumerate(todo):
        try:
            pr = prints_for(sym, day, close_minute(day, cal))
        except Exception as e:
            print(f'  {day} {sym} 실패: {type(e).__name__} {str(e)[:80]}'); bad += 1; continue
        if pr is None:
            bad += 1; continue
        if not pr:
            rows.append((day, sym, '', '', '', '', '')); none += 1           # 경매 체결 기록이 없음(다시 묻지 않도록 빈 줄)
        rows += [(day, sym) + x for x in pr]
        if (i + 1) % 50 == 0:
            print(f'  {i + 1}/{len(todo)}')
    df = pd.concat([old, pd.DataFrame(rows, columns=COLS).astype(str)], ignore_index=True).drop_duplicates().sort_values(['date', 'ticker', 't_et']).reset_index(drop=True)
    os.makedirs('data', exist_ok=True)
    df.to_csv(OUT, index=False)
    msg = f'종가 경매 체결 기록: 새로 {len(todo)}건 확인(기록 없음 {none} · 실패 {bad}) → {OUT} {len(df)}행 · {df.groupby(["date", "ticker"]).ngroups}일치'
    print(msg); print(f'::notice title=close-prints::{msg}')


if __name__ == '__main__':
    main()
