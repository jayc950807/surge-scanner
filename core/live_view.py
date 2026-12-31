#!/usr/bin/env python3
"""앱 화면에 쓰는 계산(표시 전용). 여기에는 주문·탐지 코드가 없다 — 저장된 기록 파일을 읽어 보기 좋게 묶기만 한다.
화면에 나오는 숫자는 전부 이 파일의 함수가 '원본 기록'에서 만든다 → tests/test_live_view.py 와 최종 대조가 이 함수들을 검사한다."""
from datetime import datetime, timedelta, timezone, date
from zoneinfo import ZoneInfo

KST = timezone(timedelta(hours=9))
NY = ZoneInfo('America/New_York')
WD = '월화수목금토일'

# 결과 종류(한국투자 주문 시각·주문가로 판단한 것) → 큰 묶음
GROUP = {'익절 +5%': '익절', '익절(시작가)': '익절', '손절': '손절', '만기': '만기', '만기(종가)': '만기', '직접 매도(앱)': '직접 매도'}


def group_of(kind):
    """'장전 +15%' 같은 본장 밖 매도는 '본장 밖 익절'"""
    if not kind:
        return ''
    if kind in GROUP:
        return GROUP[kind]
    return '본장 밖 익절' if ('+' in kind and kind.split(' ')[0] in ('장전', '장후', '주간거래')) else kind


def kind_plain(kind):
    """화면에 쓰는 쉬운 말"""
    m = {'익절 +5%': '익절 (+5% 목표가)', '익절(시작가)': '익절 (장 시작가가 이미 목표 위라서 그 근처에 팜)', '손절': '손절 (기준 아래로 내려가 바로 팜)',
         '만기': '만기 (2일째 15:40에 팜)', '만기(종가)': '만기 (2일째 종가에 팜 — 12/17 전 방식)', '직접 매도(앱)': '직접 판 것 (한국투자 앱에서 낸 주문 — 봇 주문 아님)'}
    if kind in m:
        return m[kind]
    if kind and '+' in kind:
        s, p = kind.split(' ')
        return f'{s} 익절 ({p} 목표가 — 본장 밖 주문)'
    return kind or ''


def fallback_kind(buy_px, sell_px, result):
    """체결 사실 파일이 아직 없을 때(방금 끝난 거래): 가격만으로 추정. 화면에 '추정'이라고 붙인다."""
    try:
        r = sell_px / buy_px - 1
    except (TypeError, ZeroDivisionError):
        return result or ''
    if r >= 0.145:
        return '본장 밖 익절'
    if r >= 0.042:
        return '익절'
    if r <= -0.19:
        return '손절'
    return '만기'


def us_trading_day(d):
    try:
        from shared_config import is_us_trading_day
        return is_us_trading_day(d)
    except Exception:
        return d.weekday() < 5


def kr_of_us_close(us_date):
    """미국 날짜 D 의 마감 전 신호(15:46 ET)가 한국에서는 언제인지 → datetime(KST)"""
    if isinstance(us_date, str):
        us_date = datetime.strptime(us_date, '%Y-%m-%d').date()
    return datetime(us_date.year, us_date.month, us_date.day, 15, 46, tzinfo=NY).astimezone(KST)


def kr_label(us_date):
    """'한국 12/30(수) 새벽 05:46 · 미국 12/29(화) 마감 전'"""
    if isinstance(us_date, str):
        us_date = datetime.strptime(us_date, '%Y-%m-%d').date()
    k = kr_of_us_close(us_date)
    return f'한국 {k.month}/{k.day}({WD[k.weekday()]}) {k:%H:%M} · 미국 {us_date.month}/{us_date.day}({WD[us_date.weekday()]}) 마감 전'


def md(s):
    """'2026-12-18 18:02' → '12/18 18:02'"""
    return f'{int(s[5:7])}/{int(s[8:10])} {s[11:16]}' if s and len(s) >= 16 else (s or '')


def next_events(now, holding=False, expiring=False, n=4):
    """앞으로의 봇 일정(한국 시간). now: tz 있는 datetime. holding: 보유 종목이 있는지,
    expiring: 보유 종목들의 만기 시각 목록(expiry_kst 값) — 그 날짜에만 만기 일정을 보여 준다. (True/False 를 주면 '다음 거래일에 만기가 있다/없다')
    봇이 하는 일은 그대로이고, 여기서는 시간표만 보여 준다. 반환 [(datetime KST, 설명, 보유가 있어야 하는 일인지)]"""
    out = []
    et0 = now.astimezone(NY)
    exp_days = None if isinstance(expiring, bool) else {e.astimezone(NY).date() for e in expiring}
    for k in range(0, 6):
        d = (et0 + timedelta(days=k)).date()
        if not us_trading_day(d):
            continue
        ev = [((4, 2), '장전 +15% 매도 주문을 걸어요', True),
              ((9, 30), '본장 시작 — +5% 익절 주문을 걸고 1분마다 손절(−20%)을 봐요', True),
              ((15, 40), '산 지 2일째인 종목을 팔아요(만기)', True),
              ((15, 46), '마감 전 신호를 확인하고, 있으면 종가에 사요', False),
              ((16, 8), '장후 +15% 매도 주문을 걸어요', True)]
        for (h, m), txt, need in ev:
            t = datetime(d.year, d.month, d.day, h, m, tzinfo=NY)
            if t <= now:
                continue
            if need and not holding and not (h, m) == (16, 8):
                continue
            if (h, m) == (15, 40) and not (expiring if exp_days is None else d in exp_days):
                continue
            if (h, m) == (16, 8) and not holding:
                txt = '(그날 샀다면) 장후 +15% 매도 주문을 걸어요'
            out.append((t.astimezone(KST), txt, need))
        # 한국 낮 주간거래 주문: 한국 날짜가 미국 거래일인 날 10:03
        t = datetime(d.year, d.month, d.day, 10, 3, tzinfo=KST)
        if t > now and holding:
            out.append((t, '주간거래 +15% 매도 주문을 걸어요', True))
    out.sort(key=lambda x: x[0])
    return out[:n]


def until(now, t):
    s = int((t - now).total_seconds())
    if s < 3600:
        return f'{max(1, s // 60)}분 뒤'
    if s < 86400:
        return f'{s // 3600}시간 {s % 3600 // 60}분 뒤'
    return f'{s // 86400}일 뒤'


def strat_bucket(strats):
    """전략 묶음 — 겹치지 않게 셋으로: '1.만', '2.만', '둘 다' (합이 전체와 같아야 하므로)"""
    s = set(strats or ())
    if {'1', '3'} <= s:
        return '둘 다'
    if '1' in s:
        return '1. 급락반등만'
    if '3' in s:
        return '2. 과매도만'
    return '전략 기록 없음'


def periods(eq_rows, deposits):
    """입금으로 나뉜 구간별 수익률(같은 돈으로 굴린 기간끼리). eq_rows: [(date, total)], deposits: {date: usd}
    반환 [dict(start, end, start_usd, end_usd, pct)] — 구간 시작 금액 = 그 전날 잔고 + 입금"""
    if not eq_rows:
        return []
    rows = sorted(eq_rows); out = []; i0 = 0; base = rows[0][1]
    cuts = sorted(d for d in deposits if rows[0][0] < d <= rows[-1][0])
    for c in cuts:
        j = max(k for k, (d, _) in enumerate(rows) if d < c)
        out.append(dict(start=rows[i0][0], end=rows[j][0], start_usd=base, end_usd=rows[j][1], pct=(rows[j][1] / base - 1) * 100))
        base = rows[j][1] + deposits[c]; i0 = j + 1
    out.append(dict(start=rows[i0][0] if i0 < len(rows) else rows[-1][0], end=rows[-1][0], start_usd=base, end_usd=rows[-1][1], pct=(rows[-1][1] / base - 1) * 100))
    return out


def worst_point(eq_rows, principal_at, by='usd'):
    """번 돈(잔고 − 넣은 돈)이 가장 낮았던 날 → (date, 번 돈, 넣은 돈 대비 %). by='usd' 달러 기준 · 'pct' 넣은 돈 대비 % 기준"""
    best = None
    for d, v in eq_rows:
        p = principal_at(d); x = v - p; pc = x / p * 100 if p else 0.0
        if best is None or (x < best[1] if by == 'usd' else pc < best[2]):
            best = (d, x, pc)
    return best


# ─── 보유 종목의 목표가(표시용) — 봇과 같은 식. tests/test_live_view.py 가 봇 함수와 같은 값인지 검사한다 ───
def _tick(price):
    return 0.01 if price >= 1 else 0.0001


def _round_px(price, up=False):
    import math
    t = _tick(price); n = price / t
    n = math.ceil(n - 1e-9) if up else math.floor(n + 1e-9)
    return round(n * t, 2 if t == 0.01 else 4)


def tp_target(avg, tp=0.05):
    """본장 +5% 매도 주문가"""
    return _round_px(avg * (1 + tp) + 1e-9)


def ext_target(avg, ext_tp=0.15):
    """본장 밖 +15% 매도 주문가"""
    return _round_px(avg * (1 + ext_tp) - 1e-9, up=True)


def stop_line(avg, sl=-0.20):
    """현재가가 이 값 이하이면 손절(본장에서 1분마다 확인)"""
    return avg * (1 + sl)


def expiry_kst(order_date, hold=2):
    """산 날(미국 날짜)에서 2거래일째 15:40(미국 동부) → 한국 시간 datetime"""
    if isinstance(order_date, str):
        order_date = datetime.strptime(order_date, '%Y-%m-%d').date()
    d = order_date; n = 0
    while n < hold:
        d += timedelta(days=1)
        if us_trading_day(d):
            n += 1
    return datetime(d.year, d.month, d.day, 15, 40, tzinfo=NY).astimezone(KST)


def with_year(order_date, mmdd_hm):
    """'12-19 06:04' + 산 날 '2026-12-18' → '2026-12-19 06:04' (해가 바뀌면 다음 해)"""
    if not isinstance(mmdd_hm, str) or len(mmdd_hm) < 11:
        return ''
    y = int(order_date[:4]) + (1 if int(mmdd_hm[:2]) < int(order_date[5:7]) else 0)
    return f'{y}-{mmdd_hm}'
