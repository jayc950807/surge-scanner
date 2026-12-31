#!/usr/bin/env python3
"""실제 계좌의 '사실'을 그대로 받아 앱이 읽는 파일로 저장한다. 조회만 한다 — 주문·취소·정정은 여기 없다.

  data/live_fills.csv     체결 내역(한국투자 원본): 주문일·주문 시각·종목·매수/매도·수량·체결가·주문가
  data/live_balance.json  지금 잔고(한국투자 원본): 달러 예수금·주문가능·보유 주식·총자산(원)·환율·확인 시각
  (--audit) data/live_trades.csv 의 각 행을 체결 내역으로 다시 계산해 다른 곳을 출력만 한다(파일은 안 고침)

계좌번호·키는 출력하지도 저장하지도 않는다. 금액·수량·가격만 다룬다.
매매 코드(bot.py)의 함수는 '기록을 나누는 방법'(_match_lots)과 파일 읽기(live_load)만 빌려 쓴다."""
import os, sys, json
from datetime import datetime, timedelta, timezone
import pandas as pd

sys.path.insert(0, os.path.dirname(__file__))
from kis import KIS, KISError

FILLS = 'data/live_fills.csv'
BAL = 'data/live_balance.json'
REALIZED = 'data/live_realized.csv'          # 한국투자가 계산한 매도 건별 실현손익
REALIZED_TOT = 'data/live_realized.json'
FACTS = 'data/live_trade_facts.json'        # 거래별 실제 체결(시각·주문 종류)과 손익 분해
SUMMARY = 'data/live_summary.json'          # 계좌 요약(잔고·번 돈·수수료·넣은 돈)
EQUITY = 'data/live_equity.csv'             # 날짜별 실제 잔고
KST = timezone(timedelta(hours=9))
COLS = ['ord_date', 'ord_time', 'kr_date', 'kr_time', 'symbol', 'side', 'ord_qty', 'ord_px', 'qty', 'price', 'amount', 'excg', 'market', 'kind', 'media']


def raw_fills(k, start, end):
    """체결 내역 원본 행들(체결 수량 > 0). kis.KIS.fills 와 같은 조회인데 주문 시각·주문가까지 남긴다."""
    out = []; fk = nk = ''; cont = ''; keys = set()
    for _ in range(30):
        j, cont_h = k._req('GET', '/uapi/overseas-stock/v1/trading/inquire-ccnl', 'TTTS3035R',
                           {'CANO': k.cano, 'ACNT_PRDT_CD': k.prod, 'PDNO': '%', 'ORD_STRT_DT': start, 'ORD_END_DT': end, 'SLL_BUY_DVSN': '00',
                            'CCLD_NCCS_DVSN': '01', 'OVRS_EXCG_CD': '%', 'SORT_SQN': 'DS', 'ORD_DT': '', 'ORD_GNO_BRNO': '', 'ODNO': '',
                            'CTX_AREA_NK200': nk, 'CTX_AREA_FK200': fk}, cont)
        for o in j.get('output') or []:
            keys |= set(o.keys())
            if int(float(o.get('ft_ccld_qty') or 0)) > 0:
                out.append(o)
        if cont_h not in ('F', 'M'):
            break
        fk, nk, cont = j.get('ctx_area_fk200', ''), j.get('ctx_area_nk200', ''), 'N'
    return out, sorted(keys)


def _t(s):
    s = (s or '').strip()
    return f'{s[:2]}:{s[2:4]}:{s[4:6]}' if len(s) >= 6 and s[:6].isdigit() else ''


def _d(s):
    s = (s or '').strip()
    return f'{s[:4]}-{s[4:6]}-{s[6:8]}' if len(s) >= 8 and s[:8].isdigit() else ''


def to_rows(raw):
    rows = []
    for o in raw:
        rows.append(dict(
            ord_date=_d(o.get('ord_dt')), ord_time=_t(o.get('ord_tmd')), kr_date=_d(o.get('dmst_ord_dt')), kr_time=_t(o.get('thco_ord_tmd')),
            symbol=o.get('pdno', ''), side='sell' if o.get('sll_buy_dvsn_cd') == '01' else 'buy',
            ord_qty=int(float(o.get('ft_ord_qty') or 0)), ord_px=float(o.get('ft_ord_unpr3') or 0),
            qty=int(float(o.get('ft_ccld_qty') or 0)), price=float(o.get('ft_ccld_unpr3') or 0), amount=float(o.get('ft_ccld_amt3') or 0),
            excg=o.get('ovrs_excg_cd', ''), market=o.get('tr_mket_name', ''), kind=(o.get('rvse_cncl_dvsn_name') or '').strip(), media=(o.get('mdia_dvsn_name') or '').strip()))
    df = pd.DataFrame(rows, columns=COLS)
    return df.sort_values(['ord_date', 'kr_date', 'kr_time', 'symbol', 'side']).reset_index(drop=True)


def balance(k):
    """지금 잔고 — 화면에 그대로 쓸 숫자만."""
    out = {'checked_kst': datetime.now(KST).strftime('%Y-%m-%d %H:%M')}
    o2, o3 = k.present_balance()
    u = [x for x in o2 if (x.get('crcy_cd') or '') == 'USD']
    f = lambda v: float(v) if v not in (None, '') else None
    if u:
        out['usd_cash'] = f(u[0].get('frcr_dncl_amt_2'))                # 달러 예수금
        out['usdkrw'] = f(u[0].get('frst_bltn_exrt'))                    # 한국투자 고시 환율
    out['krw_total'] = f(o3.get('tot_asst_amt'))                         # 한국투자가 계산한 총자산(원) — 한국투자 앱에 보이는 값
    out['krw_cash'] = f(o3.get('tot_dncl_amt'))                          # 예수금 합(원)
    try:
        p = k.psamount_raw()
        out['usd_orderable'] = f(p.get('ovrs_ord_psbl_amt'))             # 지금 주문에 쓸 수 있는 달러(수수료 몫을 뺀 값)
        out['usd_orderable_raw'] = f(p.get('ord_psbl_frcr_amt'))
    except KISError:
        pass
    hold = k.balance()
    out['holdings'] = [dict(symbol=h['symbol'], qty=h['qty'], avg=h['avg'], price=h['price']) for h in hold]
    out['usd_stock'] = round(sum(h['qty'] * (h['price'] or h['avg']) for h in hold), 2)
    try:
        oo = k.open_orders()
        out['open_orders'] = [dict(symbol=o['symbol'], side=o['side'], qty=o['qty_left'], price=o['price']) for o in oo]
    except KISError:
        out['open_orders'] = None
    return out


def realized(k, start, end):
    """한국투자가 계산한 기간 손익(해외주식 기간손익 조회) — 매도 건별 실현손익과 제비용. 조회만."""
    rows = []; tot = {}; fk = nk = ''; cont = ''
    for _ in range(30):
        j, cont_h = k._req('GET', '/uapi/overseas-stock/v1/trading/inquire-period-profit', 'TTTS3039R',
                           {'CANO': k.cano, 'ACNT_PRDT_CD': k.prod, 'OVRS_EXCG_CD': '', 'NATN_CD': '', 'CRCY_CD': 'USD', 'PDNO': '',
                            'INQR_STRT_DT': start, 'INQR_END_DT': end, 'WCRC_FRCR_DVSN_CD': '01', 'CTX_AREA_FK200': fk, 'CTX_AREA_NK200': nk}, cont)
        for o in j.get('output1') or []:
            f = lambda key: float(o.get(key) or 0)
            rows.append(dict(sell_date=_d(o.get('trad_day')), symbol=o.get('ovrs_pdno', ''), qty=int(f('slcl_qty')), buy_avg=f('pchs_avg_pric'), buy_amt=f('frcr_pchs_amt1'),
                             sell_avg=f('avg_sll_unpr'), sell_amt=f('frcr_sll_amt_smtl1'), cost=f('stck_sll_tlex'), pnl=f('ovrs_rlzt_pfls_amt'), ret_pct=f('pftrt')))
        o2 = j.get('output2') or {}
        if isinstance(o2, list):
            o2 = o2[0] if o2 else {}
        if o2:
            tot = {kk: o2.get(kk) for kk in ('stck_sll_amt_smtl', 'stck_buy_amt_smtl', 'smtl_fee1', 'excc_dfrm_amt', 'ovrs_rlzt_pfls_tot_amt', 'tot_pftrt')}
        if cont_h not in ('F', 'M'):
            break
        fk, nk, cont = j.get('ctx_area_fk200', ''), j.get('ctx_area_nk200', ''), 'N'
    df = pd.DataFrame(rows, columns=['sell_date', 'symbol', 'qty', 'buy_avg', 'buy_amt', 'sell_avg', 'sell_amt', 'cost', 'pnl', 'ret_pct'])
    return df.sort_values(['sell_date', 'symbol']).reset_index(drop=True), tot


BUY_FEE = 0.0025       # 한국투자 미국 주식 온라인 매수 수수료 0.25%. 계좌 현금 변화와 체결 내역을 맞춰 보면 1센트 안에서 맞는다(2026-12-18~12-23: 37.77 대 37.76)
NY = None


def _ny():
    global NY
    if NY is None:
        from zoneinfo import ZoneInfo
        NY = ZoneInfo('America/New_York')
    return NY


def et_of(kr_date, kr_time):
    """한국 주문 시각 → 뉴욕 시각"""
    try:
        return datetime.strptime(f'{kr_date} {kr_time}', '%Y-%m-%d %H:%M:%S').replace(tzinfo=KST).astimezone(_ny())
    except ValueError:
        return None


def sell_kind(et, ord_px, price, avg, media=''):
    """매도 한 건이 '어떤 주문'이었는지 — 주문 시각·주문가·주문 경로(한국투자 원본)로만 판단한다.
    주문 경로가 OpenAPI 가 아님(모바일 등) = 봇이 아니라 사람이 앱에서 직접 낸 주문
    장전(04:00~09:30)·한국 낮 주간거래(20:00~04:00)·장후(16:00~20:00)에 낸 주문 = 본장 밖 지정가(+15%, 예전 +20%)
    본장: 주문가 0 = 종가에 파는 주문(만기) · 주문가가 +5% 목표와 같음 = 익절
          주문가가 목표와 다르지만 산 값 이상 = 장 시작가가 이미 목표 위라 현재가 근처에 판 것
            (지금 규칙은 목표가 아래로는 안 내지만, 2026-11 초에는 '현재가 −1%'라 목표보다 조금 낮을 수 있었다 — 11-03 XTND 로그로 확인)
          주문가가 산 값보다 낮음 = 바로 파는 주문 → 15:40 이후면 만기, 그 전이면 손절"""
    if et is None or not avg:
        return ''
    if media and media != 'OpenAPI':
        return '직접 매도(앱)'
    hm = et.hour * 60 + et.minute
    tgt = int(avg * 1.05 * 100 + 1e-6) / 100 if avg >= 1 else int(avg * 1.05 * 10000 + 1e-6) / 10000
    pct = round((ord_px / avg - 1) * 100) if ord_px else 0
    if 240 <= hm < 570:
        return f'장전 +{pct}%'
    if hm >= 1200 or hm < 240:
        return f'주간거래 +{pct}%'
    if hm >= 960:
        return f'장후 +{pct}%'
    if not ord_px:
        return '만기(종가)'
    if abs(ord_px - tgt) <= 1e-9:
        return '익절 +5%'
    if ord_px >= avg - 1e-9:
        return '익절(시작가)'
    return '만기' if hm >= 15 * 60 + 40 else '손절'


def trade_facts(df, rz):
    """기록의 각 거래에 실제 체결(시각·주문가)을 붙이고, 손익을 '판 돈 − 산 돈 − 수수료'로 나눠 적는다.
    체결을 거래별로 나누는 방법은 기록을 만들 때와 같은 것(bot._match_lots)을 그대로 쓴다."""
    import bot
    d = bot.live_load()
    fl = [dict(date=r.ord_date.replace('-', ''), symbol=r.symbol, side=r.side, qty=int(r.qty), price=float(r.price), ord_px=float(r.ord_px),
               kr_date=r.kr_date, kr_time=r.kr_time, media=r.media if isinstance(r.media, str) else '') for r in df.itertuples()]
    lots = bot._match_lots(d, fl)
    rz = rz.copy() if rz is not None else pd.DataFrame(columns=['sell_date', 'symbol', 'qty', 'buy_avg', 'cost'])
    rz['left'] = rz['qty'].astype(float) if len(rz) else []
    out = {}
    for i, r in d.iterrows():
        if r['status'] == 'unfilled':
            continue
        buys, sells = lots.get(i, ([], []))
        if not buys:
            continue
        bq = sum(f['qty'] for f in buys); bamt = sum(f['qty'] * f['price'] for f in buys); avg = bamt / bq
        rec = dict(order_date=r['order_date'], symbol=r['symbol'], qty=bq, buy_px=round(avg, 4), buy_amt=round(bamt, 4), buy_fee=round(bamt * BUY_FEE, 4), buy=[], sell=[])
        for f in buys:
            et = et_of(f['kr_date'], f['kr_time'])
            rec['buy'].append(dict(kr=f"{f['kr_date']} {f['kr_time'][:5]}", et=et.strftime('%Y-%m-%d %H:%M') if et else '', qty=f['qty'], px=f['price'], cap=f['ord_px'], media=f['media']))
        samt = 0.0; cost = 0.0; sq = 0
        for f in sells:
            et = et_of(f['kr_date'], f['kr_time'])
            rec['sell'].append(dict(kr=f"{f['kr_date']} {f['kr_time'][:5]}", et=et.strftime('%Y-%m-%d %H:%M') if et else '', qty=f['qty'], px=f['price'], ord_px=f['ord_px'],
                                    kind=sell_kind(et, f['ord_px'], f['price'], avg, f['media']), media=f['media']))
            samt += f['qty'] * f['price']; sq += f['qty']
            # 한국투자가 계산한 매도 제비용: 같은 종목·같은 매도일·같은 매수 평균가의 행에서 수량만큼 가져온다
            sd = f"{f['date'][:4]}-{f['date'][4:6]}-{f['date'][6:]}"; need = f['qty']
            for j in rz.index[(rz['symbol'] == r['symbol']) & (rz['sell_date'] == sd) & ((rz['buy_avg'] - avg).abs() < 0.00051) & (rz['left'] > 0)]:
                take = min(need, rz.at[j, 'left'])
                cost += float(rz.at[j, 'cost']) * take / float(rz.at[j, 'qty']); rz.at[j, 'left'] -= take; need -= take
                if need <= 0:
                    break
            if need > 0:
                rec['cost_missing'] = True
        # 금액은 센트 아래 4자리까지 둔다(거래마다 센트로 반올림하면 합이 한국투자 합계와 1~2센트 어긋난다 — 65건 합 45.01 vs 45.03)
        rec.update(sold=sq, sell_amt=round(samt, 4), sell_cost=round(cost, 4))
        if sq >= bq:
            rec.update(closed=True, gross=round(samt - bamt, 4), net=round(samt - bamt - cost - bamt * BUY_FEE, 4), ret_pct=round((samt / bamt - 1) * 100, 2),
                       net_pct=round((samt - bamt - cost - bamt * BUY_FEE) / bamt * 100, 2), kind=max(rec['sell'], key=lambda x: x['qty'])['kind'])
        else:
            rec.update(closed=False)
        out[f"{r['order_date']}|{r['symbol']}"] = rec
    return out


def true_cash(bal):
    """지금 실제 현금(달러)과 그 근거. 달러 예수금(frcr_dncl_amt_2)은 결제(T+1) 전의 매수·매도가 반영되지 않는다 —
    산 날에는 이미 쓴 돈이 예수금에 그대로 남아 현금과 주식이 이중으로 잡힌다(2026-12-31 HOST: 예수금 268.27 + 주식 266.40 = 534.67 로 잘못 표시됐다).
    한국투자가 계산한 총자산(원) ÷ 고시 환율 − 주식 평가액 과 견주어, 어긋나면(결제 전 거래가 있음) 그 값을 현금으로 쓴다.
    그날 실제 값: 357,207원 ÷ 1,334.8 − 266.40 = 1.21 = 주문가능 외화금액(1.21) = 268.27 − 266.40 − 매수 수수료 0.67."""
    dncl = bal.get('usd_cash') or 0.0; stock = bal.get('usd_stock') or 0.0
    kt, fx = bal.get('krw_total'), bal.get('usdkrw')
    if kt and fx:
        implied = kt / fx - stock
        if abs(implied - dncl) > max(0.5, 0.002 * kt / fx):
            return max(round(implied, 2), 0.0), '총자산 기준(결제 전 거래 있음)'
    return dncl, '예수금'


def summary(bal, df, rz, tot, facts):
    """계좌 요약 — 전부 한국투자 원본에서: 지금 잔고, 판 돈 − 산 돈, 수수료, 번 돈, 넣은 돈(= 지금 잔고 − 번 돈)."""
    buys = float(df.loc[df['side'] == 'buy', 'amount'].sum()); sells = float(df.loc[df['side'] == 'sell', 'amount'].sum())
    closed = [v for v in facts.values() if v.get('closed')]
    open_ = [v for v in facts.values() if not v.get('closed')]
    gross = sum(v['gross'] for v in closed)
    sell_cost = float(rz['cost'].sum()) if rz is not None and len(rz) else 0.0
    buy_fee = buys * BUY_FEE
    open_cost = sum(h['qty'] * h['avg'] for h in bal.get('holdings', []))
    (cash, cash_basis), stock = true_cash(bal), bal.get('usd_stock') or 0.0
    unreal = stock - open_cost
    net = (sells - buys + open_cost) - sell_cost - buy_fee + unreal          # 끝난 거래의 (판 돈 − 산 돈) − 수수료 + 들고 있는 것의 평가손익
    return dict(usd_total=round(cash + stock, 2), usd_cash=round(cash, 2), usd_stock=round(stock, 2), krw_total=bal.get('krw_total'), usdkrw=bal.get('usdkrw'),
                usd_orderable=bal.get('usd_orderable'), n_closed=len(closed), n_open=len(open_), buy_sum=round(buys, 2), sell_sum=round(sells, 2),
                gross_closed=round(gross, 2), kis_gross=float(tot.get('excc_dfrm_amt') or 0) if tot else None, sell_cost=round(sell_cost, 2), buy_fee=round(buy_fee, 2),
                unrealized=round(unreal, 2), net_pnl=round(net, 2), principal=round(cash + stock - net, 2),
                net_pct=round(net / (cash + stock - net) * 100, 2) if cash + stock - net > 0 else None, checked_kst=bal.get('checked_kst'),
                usd_deposit=bal.get('usd_cash'), cash_basis=cash_basis)


def equity_log(bal, sm):
    """날짜별 실제 잔고(한국투자 원본). 이 파일이 생기기 전 날짜는 봇이 적어 둔 '주문가능 금액' 기록에 실제 예수금 비율을 곱해 채운다
    (주문가능 = 예수금 ÷ 1.0055 — 2026-12-30 실제 값 268.27 ÷ 266.80, 과거 구간도 체결 내역과 0.3달러 안에서 맞음)."""
    cols = ['date', 'usd_total', 'usd_cash', 'usd_stock', 'krw_total', 'usdkrw', 'src']
    E = pd.read_csv(EQUITY, dtype=str, keep_default_na=False) if os.path.exists(EQUITY) else pd.DataFrame(columns=cols)
    if E.empty and os.path.exists('data/live_account.csv'):
        A = pd.read_csv('data/live_account.csv', dtype=str, keep_default_na=False)
        H = (bal['usd_cash'] / bal['usd_orderable']) if bal.get('usd_cash') and bal.get('usd_orderable') else 1.0055
        rows = []
        for r in A.itertuples():
            c = float(r.cash_usd) * H; s_ = float(r.stock_usd)
            rows.append(dict(date=r.date, usd_total=f'{c + s_:.2f}', usd_cash=f'{c:.2f}', usd_stock=f'{s_:.2f}', krw_total=getattr(r, 'krw_total', ''), usdkrw=r.usdkrw, src='봇 기록×예수금 비율'))
        E = pd.DataFrame(rows, columns=cols)
    us_today = datetime.now(_ny()).strftime('%Y-%m-%d')
    row = dict(date=us_today, usd_total=f"{sm['usd_total']:.2f}", usd_cash=f"{sm['usd_cash']:.2f}", usd_stock=f"{sm['usd_stock']:.2f}",
               krw_total=f"{bal.get('krw_total') or ''}", usdkrw=f"{bal.get('usdkrw') or ''}", src='한국투자')
    E = E[E['date'] != us_today]
    E = pd.concat([E, pd.DataFrame([row])], ignore_index=True).sort_values('date')
    E.to_csv(EQUITY, index=False)
    return E


def audit(df):
    """data/live_trades.csv 를 체결 내역으로 처음부터 다시 나눠 보고(지금의 나누는 방법 그대로), 저장된 값과 다른 행을 출력한다."""
    import bot
    d = bot.live_load()
    if d.empty:
        print('실매매 기록 없음'); return
    fills = [dict(date=r.ord_date.replace('-', ''), symbol=r.symbol, side=r.side, qty=int(r.qty), price=float(r.price)) for r in df.itertuples()]
    lots = bot._match_lots(d, fills)
    used = 0; bad = []
    for i, r in d.iterrows():
        if r['status'] == 'unfilled':
            continue
        buys, sells = lots.get(i, ([], []))
        used += len(buys) + len(sells)
        if not buys:
            bad.append(f"{r['order_date']} {r['symbol']}: 기록은 {r['status']} 인데 매수 체결이 없음"); continue
        bq = sum(f['qty'] for f in buys); bpx = sum(f['qty'] * f['price'] for f in buys) / bq
        sq = sum(f['qty'] for f in sells); spx = sum(f['qty'] * f['price'] for f in sells) / sq if sq else None
        want = dict(qty=bq, buy_px=round(bpx, 4), sell_px=round(spx, 4) if (spx and sq >= bq) else None,
                    sell_date=max(f['date'] for f in sells) if sq >= bq else None)
        got = dict(qty=int(float(r['qty'])) if r['qty'] else None, buy_px=round(float(r['buy_px']), 4) if r['buy_px'] else None,
                   sell_px=round(float(r['sell_px']), 4) if r['sell_px'] else None, sell_date=r['sell_date'].replace('-', '') or None)
        diff = {k: (got[k], want[k]) for k in want if got[k] != want[k] and not (isinstance(want[k], float) and got[k] is not None and abs(got[k] - want[k]) < 0.00011)}
        if r['status'] == 'closed' and r['sell_usd'] and sq >= bq and abs(float(r['sell_usd']) - sq * spx) > 0.011:
            diff['sell_usd'] = (float(r['sell_usd']), round(sq * spx, 2))
        if r['status'] == 'closed' and r['pnl_usd'] and sq >= bq and abs(float(r['pnl_usd']) - (sq * spx - bq * bpx)) > 0.011:
            diff['pnl_usd'] = (float(r['pnl_usd']), round(sq * spx - bq * bpx, 2))
        if diff:
            bad.append(f"{r['order_date']} {r['symbol']}: " + ' · '.join(f'{k} 기록 {a} → 체결 내역 {b}' for k, (a, b) in diff.items()))
    tb = sum(f['qty'] * f['price'] for f in fills if f['side'] == 'buy'); tsell = sum(f['qty'] * f['price'] for f in fills if f['side'] == 'sell')
    print(f'[대조] 기록 {len(d)}행 · 체결 {len(fills)}건(매수 {sum(f["side"] == "buy" for f in fills)} · 매도 {sum(f["side"] == "sell" for f in fills)}) · 매수 합 ${tb:,.2f} · 매도 합 ${tsell:,.2f}')
    syms = set(d['symbol'])
    other = sorted({f['symbol'] for f in fills} - syms)
    if other:
        print(f'[대조] 기록에 없는 종목의 체결: {other}')
    for ln in bad:
        print('[다름] ' + ln)
    print(f'::notice title=audit::기록 {len(d)}행 · 체결 {len(fills)}건 · 다른 행 {len(bad)}개')
    return bad


def main():
    k = KIS()
    if not k.ready():
        raise SystemExit('한국투자 키가 없음 — 건너뜀')
    old = pd.read_csv(FILLS, dtype=str, keep_default_na=False) if os.path.exists(FILLS) else pd.DataFrame(columns=COLS)
    first = '20261020'
    if os.path.exists('data/live_trades.csv'):
        lt = pd.read_csv('data/live_trades.csv', dtype=str, keep_default_na=False)
        if len(lt):
            first = min(lt['order_date']).replace('-', '')
    end = (datetime.now(KST) + timedelta(days=1)).strftime('%Y%m%d')
    raw, keys = raw_fills(k, first, end)
    df = to_rows(raw)
    if '--keys' in sys.argv:
        print('체결 내역 항목 이름:', keys)
    if len(df) < len(old) * 0.9:
        print(f'체결 내역이 전보다 크게 줄었음({len(old)} → {len(df)}) — 덮어쓰지 않음'); df = None
    else:
        os.makedirs('data', exist_ok=True)
        df.to_csv(FILLS, index=False)
        print(f'체결 내역 {len(df)}건 저장 ({df["ord_date"].min() if len(df) else "-"} ~ {df["ord_date"].max() if len(df) else "-"})')
    bal = None
    try:
        bal = balance(k)
        json.dump(bal, open(BAL, 'w'), ensure_ascii=False, indent=1)
        print(f"잔고: 예수금 ${bal.get('usd_cash')} · 주문가능 ${bal.get('usd_orderable')} · 주식 ${bal.get('usd_stock')} · 총자산 {bal.get('krw_total')}원 · 환율 {bal.get('usdkrw')} · 보유 {len(bal['holdings'])}종목 · 미체결 {len(bal['open_orders'] or [])}건")
    except KISError as e:
        print('잔고 조회 실패:', str(e)[:80])
    rz = None; tot = {}
    try:                                                     # 한국투자가 계산한 실현손익(매도 제비용 포함)
        rz, tot = realized(k, first, end)
        if len(rz):
            rz.to_csv(REALIZED, index=False)
            json.dump(dict(tot, rows=len(rz), sum_pnl=round(float(rz['pnl'].sum()), 2), sum_cost=round(float(rz['cost'].sum()), 2),
                           sum_buy=round(float(rz['buy_amt'].sum()), 2), sum_sell=round(float(rz['sell_amt'].sum()), 2),
                           checked_kst=datetime.now(KST).strftime('%Y-%m-%d %H:%M')), open(REALIZED_TOT, 'w'), ensure_ascii=False, indent=1)
            print(f"기간 손익(한국투자 계산) {len(rz)}건 · 실현손익 합 ${rz['pnl'].sum():,.2f} · 제비용 합 ${rz['cost'].sum():,.2f}")
    except Exception as e:
        print('기간 손익 조회 실패:', type(e).__name__, str(e)[:120])
    if df is not None and bal is not None and rz is not None and len(rz):
        try:
            facts = trade_facts(df, rz)
            json.dump(facts, open(FACTS, 'w'), ensure_ascii=False, indent=0)
            sm = summary(bal, df, rz, tot, facts)
            json.dump(sm, open(SUMMARY, 'w'), ensure_ascii=False, indent=1)
            E = equity_log(bal, sm)
            miss = [k_ for k_, v in facts.items() if v.get('cost_missing')]
            print(f"거래별 사실 {len(facts)}건 · 판 돈−산 돈 ${sm['gross_closed']} (한국투자 {sm['kis_gross']}) · 매도 제비용 ${sm['sell_cost']} · 매수 수수료 ${sm['buy_fee']} · 번 돈 ${sm['net_pnl']} · 넣은 돈 ${sm['principal']} · 잔고 기록 {len(E)}일"
                  + (f' · 제비용을 못 붙인 거래 {miss}' if miss else ''))
            alloc = sum(v.get('sell_cost', 0) for v in facts.values())
            print(f"[대조] 거래별로 나눈 매도 제비용 합 ${alloc:.2f} = 한국투자 합 ${sm['sell_cost']:.2f} → {'일치' if abs(alloc - sm['sell_cost']) < 0.011 else '다름'}")
        except Exception as e:
            import traceback; traceback.print_exc()
            print('거래별 사실 만들기 실패:', type(e).__name__, str(e)[:120])
    if '--audit' in sys.argv and df is not None:
        audit(df)


def rebuild_offline():
    """한국투자에 묻지 않고, 이미 저장된 체결 내역·잔고·기간 손익 파일로 거래별 사실과 요약만 다시 만든다(분류 규칙을 고쳤을 때)."""
    df = pd.read_csv(FILLS, dtype=str, keep_default_na=False)
    for c in ('qty', 'price', 'ord_px', 'amount'):
        df[c] = pd.to_numeric(df[c], errors='coerce').fillna(0.0)
    rz = pd.read_csv(REALIZED)
    bal = json.load(open(BAL)); tot = json.load(open(REALIZED_TOT))
    facts = trade_facts(df, rz)
    json.dump(facts, open(FACTS, 'w'), ensure_ascii=False, indent=0)
    old = json.load(open(SUMMARY)) if os.path.exists(SUMMARY) else {}
    sm = summary(bal, df, rz, tot, facts)
    sm['checked_kst'] = old.get('checked_kst', sm.get('checked_kst'))      # 계좌를 본 시각은 그대로(지금 새로 본 것이 아니므로)
    json.dump(sm, open(SUMMARY, 'w'), ensure_ascii=False, indent=1)
    if '--equity' in sys.argv:                               # 오늘 날짜의 잔고 줄도 고친 요약으로 다시 적는다(요약 계산을 고쳤을 때만)
        equity_log(bal, sm)
    print(f"다시 만듦(조회 없음): 거래 {len(facts)}건 · 판 돈−산 돈 ${sm['gross_closed']} · 번 돈 ${sm['net_pnl']} · 넣은 돈 ${sm['principal']}")
    return facts, sm


if __name__ == '__main__':
    if '--offline' in sys.argv:
        rebuild_offline()
    else:
        main()
