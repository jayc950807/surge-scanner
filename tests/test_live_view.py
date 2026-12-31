#!/usr/bin/env python3
"""앱 표시용 계산(core/live_view.py) · 체결 분류(core/live_facts.py) · 작업 상태 읽기(core/health.py) — 네트워크 없음"""
import os, sys, random
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'core'))
from datetime import datetime, date, timedelta, timezone

import bot, kis
import live_view as V
import live_facts as LF
import health as H

KST = timezone(timedelta(hours=9))


# ─── 화면의 목표가가 봇이 실제로 거는 주문가와 같은가 ─────────────────────────
def test_targets_equal_bot_orders():
    random.seed(7)
    for _ in range(5000):
        avg = round(random.uniform(0.2, 60), random.choice([2, 3, 4]))
        assert V.tp_target(avg) == kis.round_px(avg * (1 + bot.TP) + 1e-9)
        assert V.ext_target(avg) == bot.ext_target(avg)
        assert abs(V.stop_line(avg) - avg * (1 + bot.SL)) < 1e-12


def test_expiry_time_matches_bot_rule():
    # 12/22(화)에 산 것 → 2거래일째는 12/24(목, 조기 마감일도 거래일) 15:40 ET = 한국 12/25 05:40
    e = V.expiry_kst('2026-12-22')
    assert (e.month, e.day, e.hour, e.minute) == (12, 25, 5, 40)
    d0 = date(2026, 12, 22)
    assert bot.trading_days_after(d0, date(2026, 12, 24)) == bot.MAX_HOLD
    # 12/24(목) 에 산 것 → 12/25 휴장 → 12/28(월), 12/29(화) 15:40 ET
    e = V.expiry_kst('2026-12-24'); assert (e.month, e.day) == (12, 30)
    assert bot.trading_days_after(date(2026, 12, 24), date(2026, 12, 29)) == bot.MAX_HOLD


# ─── 날짜 표시 ───────────────────────────────────────────────────────────────
def test_korean_date_labels():
    assert V.kr_label('2026-12-29') == '한국 12/30(수) 05:46 · 미국 12/29(화) 마감 전'       # 겨울: 15:46 ET = 한국 다음 날 05:46
    assert V.kr_label('2026-07-01').startswith('한국 7/2(목) 04:46')                          # 서머타임: 04:46
    assert V.md('2026-12-18 18:02') == '12/18 18:02' and V.md('') == ''
    assert V.with_year('2026-12-31', '01-02 23:30') == '2027-01-02 23:30' and V.with_year('2026-12-18', '12-19 06:04') == '2026-12-19 06:04'


def test_next_events_order_and_filters():
    now = datetime(2026, 12, 30, 16, 40, tzinfo=KST)                 # 수요일 오후(한국) = 미국 12/30 02:40
    ev = V.next_events(now, holding=False, expiring=False, n=4)
    assert [t.strftime('%m-%d %H:%M') for t, _, _ in ev] == ['12-31 05:46', '12-31 06:08', '01-01 05:46', '01-01 06:08']      # 미국 12/30·12/31 은 거래일, 1/1 은 휴장
    ev = V.next_events(now, holding=True, expiring=True, n=6)
    ts = [t for t, _, _ in ev]
    assert ts == sorted(ts) and ts[0].strftime('%m-%d %H:%M') == '12-30 18:02'           # 들고 있으면 장전(04:02 ET) 주문부터
    assert any('만기' in txt for _, txt, _ in ev)
    assert not any('만기' in txt for _, txt, _ in V.next_events(now, holding=True, expiring=False, n=8))
    # 실제 사례: 12/30(수) 종가에 산 HOST 의 만기는 2거래일째 = 1/4(월) 15:40 ET = 한국 1/5 05:40 (1/1 휴장) — 그 전 날짜에는 만기 일정이 없어야 한다
    e = V.expiry_kst('2026-12-30'); assert e.strftime('%m-%d %H:%M') == '01-05 05:40'
    now2 = datetime(2026, 12, 31, 10, 26, tzinfo=KST)
    ev = V.next_events(now2, holding=True, expiring=[e], n=30)
    exp = [t.strftime('%m-%d %H:%M') for t, txt, _ in ev if '만기' in txt]
    assert exp == ['01-05 05:40'], exp


# ─── 묶음: 겹치지 않고 합이 맞아야 한다 ──────────────────────────────────────
def test_strategy_buckets_partition():
    assert V.strat_bucket({'1'}) == '1. 급락반등만' and V.strat_bucket({'3'}) == '2. 과매도만' and V.strat_bucket({'1', '3'}) == '둘 다' and V.strat_bucket(None) == '전략 기록 없음'


def test_groups_and_plain_words():
    assert V.group_of('익절 +5%') == '익절' and V.group_of('익절(시작가)') == '익절' and V.group_of('만기(종가)') == '만기' and V.group_of('손절') == '손절'
    assert V.group_of('장후 +15%') == V.group_of('장전 +20%') == V.group_of('주간거래 +15%') == '본장 밖 익절'
    assert V.group_of('직접 매도(앱)') == '직접 매도' and '봇 주문 아님' in V.kind_plain('직접 매도(앱)')
    assert V.fallback_kind(2.0, 2.31, '') == '본장 밖 익절' and V.fallback_kind(2.0, 2.1, '') == '익절' and V.fallback_kind(2.0, 1.6, '') == '손절' and V.fallback_kind(2.0, 1.9, '') == '만기'


def test_periods_and_worst_point():
    eq = [('2026-10-26', 82.75), ('2026-11-17', 45.65), ('2026-12-10', 53.87), ('2026-12-11', 206.11), ('2026-12-17', 181.65), ('2026-12-30', 268.27)]
    dep = {'2026-12-11': 150.95}
    p = V.periods(eq, dep)
    assert len(p) == 2 and p[0]['start_usd'] == 82.75 and p[0]['end_usd'] == 53.87 and round(p[0]['pct'], 1) == -34.9
    assert round(p[1]['start_usd'], 2) == 204.82 and round(p[1]['pct'], 1) == 31.0
    pr = lambda d: 82.75 + (150.95 if d >= '2026-12-11' else 0)
    assert V.worst_point(eq, pr)[0] == '2026-12-17' and round(V.worst_point(eq, pr)[1], 2) == -52.05          # 달러로는 입금 뒤가 더 큼
    w = V.worst_point(eq, pr, by='pct'); assert w[0] == '2026-11-17' and round(w[2], 1) == -44.8                # % 로는 입금 전


# ─── 매도 분류: 한국투자 주문 시각·주문가·주문 경로로만 ───────────────────────
def _et(s):
    return datetime.strptime(s, '%Y-%m-%d %H:%M').replace(tzinfo=LF._ny())


def test_sell_kind_real_cases():
    assert LF.sell_kind(_et('2026-12-23 09:30'), 1.19, 1.19, 1.14) == '익절 +5%'                 # LGVN: 주문가 = +5% 목표(호가 내림)
    assert LF.sell_kind(_et('2026-12-22 09:30'), 3.42, 3.42, 3.01) == '익절(시작가)'             # BVC: 시작가가 목표 위
    assert LF.sell_kind(_et('2026-11-03 09:30'), 1.35, 1.35, 1.30) == '익절(시작가)'             # XTND: 그때 규칙(현재가 −1%)이라 목표(1.36)보다 낮지만 산 값보다 높음 — 손절 아님
    assert LF.sell_kind(_et('2026-10-27 09:56'), 3.05, 3.05, 2.12, '모바일') == '직접 매도(앱)'  # BRAI: 사람이 앱에서 판 것
    assert LF.sell_kind(_et('2026-12-10 10:59'), 0.8315, 0.8546, 1.08, 'OpenAPI') == '손절'      # IMUX
    assert LF.sell_kind(_et('2026-12-18 15:40'), 1.57, 1.625, 1.79) == '만기'                    # DUKR: 15:40 만기
    assert LF.sell_kind(_et('2026-12-16 15:46'), 0.0, 5.56, 6.43) == '만기(종가)'                # BALY: 종가에 파는 주문
    assert LF.sell_kind(_et('2026-12-18 16:08'), 3.81, 3.81, 3.31) == '장후 +15%'                # BVC
    assert LF.sell_kind(_et('2026-12-18 04:02'), 1.62, 1.625, 1.405) == '장전 +15%'              # TVGN
    assert LF.sell_kind(_et('2026-12-14 20:03'), 1.47, 1.47, 1.22) == '주간거래 +20%'            # 한국 낮(뉴욕 밤) — 12/12~14 는 +20%
    assert LF.sell_kind(None, 1.0, 1.0, 1.0) == ''


def test_et_of_handles_dst():
    assert LF.et_of('2026-12-23', '23:30:36').strftime('%Y-%m-%d %H:%M') == '2026-12-23 09:30'
    assert LF.et_of('2026-07-02', '22:30:36').strftime('%Y-%m-%d %H:%M') == '2026-07-02 09:30'


# ─── 작업 상태: 실패 원인 · 왜 안 샀나 ────────────────────────────────────────
def test_cause_of_failed_job():
    log = ("2026-12-29T21:11:11.5756579Z     raise KISError(f'{path} 요청 실패({last})')\n"
           "2026-12-29T21:11:11.5757030Z kis.KISError: /uapi/overseas-stock/v1/trading/inquire-balance 요청 실패(ConnectTimeout)\n"
           "2026-12-29T21:11:11.6350720Z ##[error]Process completed with exit code 1.")
    assert H.cause_of(log) == '한국투자 잔고 조회 응답이 없었어요(연결 시간 초과)'
    assert H.cause_of('아무 일 없음\n끝') == ''
    assert '12345678' not in H.cause_of('kis.KISError: 계좌 12345678 오류')                       # 긴 숫자는 가린다


def test_parse_preclose_log():
    log = '\n'.join(['2026-11-18T20:46:01.0Z 봇 preclose · ET 2026-11-18 15:46 · 모드 live', '  HY 나눈 금액으로 1주도 못 삼 → 건너뜀', '  자리 없음 → UP 건너뜀',
                     '  ✓ 신호 종가 매수: JMIA 매수 지정가 주문 접수', '  LNZA 이미 보유 → 건너뜀', '##[endgroup]', '  XXX 이미 보유 → 건너뜀'])
    day, rows, ordered = H.parse_preclose_log(log)
    assert day == '2026-11-18' and ordered == ['JMIA']
    assert [(t, w) for t, w, _ in rows] == [('HY', '종목 수로 나눈 돈으로 1주도 살 수 없어서'), ('UP', '보유 종목 수가 꽉 차서(최대 10종목)'), ('LNZA', '이미 들고 있어서')]
    assert H.parse_preclose_log('상관없는 로그') == (None, [], [])


# ─── 현금: 결제(T+1) 전 거래가 있는 날 예수금을 그대로 쓰면 현금·주식이 이중으로 잡힌다 ──────
def test_true_cash_on_unsettled_days():
    # 실제 값(2026-12-31 10:29, HOST 144주를 산 다음 날 아침): 예수금 268.27 이 그대로 남아 있었다
    bal = dict(usd_cash=268.27, usd_stock=266.40, krw_total=357207.0, usdkrw=1334.8)
    cash, basis = LF.true_cash(bal)
    assert cash == 1.21 and '총자산' in basis                       # = 주문가능 외화금액 1.21 = 268.27 − 266.40 − 수수료 0.67
    # 보유·미결제가 없던 날(2026-12-30 17:09): 예수금 그대로
    assert LF.true_cash(dict(usd_cash=268.27, usd_stock=0, krw_total=357552.0, usdkrw=1332.8)) == (268.27, '예수금')
    # 판 날(대금이 아직 예수금에 안 들어옴): 총자산 기준으로 판 돈이 현금에 잡힌다
    cash, basis = LF.true_cash(dict(usd_cash=1.21, usd_stock=0, krw_total=400000.0, usdkrw=1300.0))
    assert round(cash, 2) == 307.69 and '총자산' in basis
    # 환율·총자산 값이 없으면 예수금
    assert LF.true_cash(dict(usd_cash=10.0, usd_stock=5.0)) == (10.0, '예수금')


def test_summary_total_not_double_counted():
    import pandas as pd
    bal = dict(usd_cash=268.27, usd_stock=266.40, krw_total=357207.0, usdkrw=1334.8, usd_orderable=1.2, holdings=[dict(symbol='HOST', qty=144, avg=1.85, price=1.85)], checked_kst='2026-12-31 10:29')
    df = pd.DataFrame([dict(side='buy', amount=1895.90), dict(side='sell', amount=1940.93), dict(side='buy', amount=266.40)])
    rz = pd.DataFrame([dict(cost=5.72)])
    sm = LF.summary(bal, df, rz, {'excc_dfrm_amt': '45.0321'}, {'a': dict(closed=True, gross=45.03), 'b': dict(closed=False)})
    assert sm['usd_total'] == 267.61 and sm['usd_cash'] == 1.21 and sm['usd_stock'] == 266.40
    assert abs(sm['principal'] - 233.70) < 0.02 and abs(sm['net_pnl'] - 33.90) < 0.02      # 넣은 돈은 매수 전(233.70)과 같아야 한다 — 주식을 샀다고 넣은 돈이 늘지 않는다
    assert sm['usd_deposit'] == 268.27
