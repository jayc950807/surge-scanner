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
KST = timezone(timedelta(hours=9))
COLS = ['ord_date', 'ord_time', 'kr_date', 'kr_time', 'symbol', 'side', 'ord_qty', 'ord_px', 'qty', 'price', 'amount', 'excg', 'market', 'kind']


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
            excg=o.get('ovrs_excg_cd', ''), market=o.get('tr_mket_name', ''), kind=(o.get('rvse_cncl_dvsn_name') or '').strip()))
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
    try:
        b = balance(k)
        json.dump(b, open(BAL, 'w'), ensure_ascii=False, indent=1)
        print(f"잔고: 예수금 ${b.get('usd_cash')} · 주문가능 ${b.get('usd_orderable')} · 주식 ${b.get('usd_stock')} · 총자산 {b.get('krw_total')}원 · 환율 {b.get('usdkrw')} · 보유 {len(b['holdings'])}종목 · 미체결 {len(b['open_orders'] or [])}건")
    except KISError as e:
        print('잔고 조회 실패:', str(e)[:80])
    try:                                                     # 한국투자가 계산한 실현손익(수수료 포함) — 있으면 저장
        rz, tot = realized(k, first, end)
        if len(rz):
            rz.to_csv(REALIZED, index=False)
            json.dump(dict(tot, rows=len(rz), sum_pnl=round(float(rz['pnl'].sum()), 2), sum_cost=round(float(rz['cost'].sum()), 2),
                           sum_buy=round(float(rz['buy_amt'].sum()), 2), sum_sell=round(float(rz['sell_amt'].sum()), 2),
                           checked_kst=datetime.now(KST).strftime('%Y-%m-%d %H:%M')), open(REALIZED_TOT, 'w'), ensure_ascii=False, indent=1)
            print(f"기간 손익(한국투자 계산) {len(rz)}건 · 실현손익 합 ${rz['pnl'].sum():,.2f} · 제비용 합 ${rz['cost'].sum():,.2f} · 매수 ${rz['buy_amt'].sum():,.2f} · 매도 ${rz['sell_amt'].sum():,.2f} · 합계 행 {tot}")
        else:
            print('기간 손익: 받은 행 없음', tot)
    except Exception as e:
        print('기간 손익 조회 실패:', type(e).__name__, str(e)[:120])
    if '--audit' in sys.argv and df is not None:
        audit(df)


if __name__ == '__main__':
    main()
