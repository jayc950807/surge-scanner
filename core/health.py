#!/usr/bin/env python3
"""봇 작업이 제대로 돌았는지와 '왜 안 샀는지'를 GitHub 작업 기록·로그에서 읽어 앱 파일로 저장한다. 읽기만 한다(주문·계좌와 무관).

  data/health.json     최근 며칠의 봇 작업 실패 목록 + 작업별 마지막 성공 시각
  data/live_skips.csv  마감 전 신호가 있었는데 주문하지 않은 종목과 이유 — 봇이 그때 로그에 찍은 문장 그대로

실행(GitHub Actions 안): python core/health.py            최근 5일
       과거 채우기:      python core/health.py --dir <로그 폴더>   (미리 받아 둔 로그 텍스트로)"""
import os, re, sys, json, glob
from datetime import datetime, timedelta, timezone
import pandas as pd

KST = timezone(timedelta(hours=9))
HEALTH = 'data/health.json'
SKIPS = 'data/live_skips.csv'
REPO = os.environ.get('GITHUB_REPOSITORY', 'jayc950807/surge-scanner')
API = 'https://api.github.com'
# 앱에 보여 줄 작업들(파일 이름 → 쉬운 이름)
WATCH = {'preclose_scan.yml': '마감 전 신호 확인·매수', 'bot_monitor.yml': '본장 감시(익절·손절·만기)', 'bot_ext.yml': '본장 밖 +15% 주문',
         'scan.yml': '마감 뒤 정리', 'scheduler.yml': '시간 맞춰 깨우기'}
BAD = {'failure', 'startup_failure', 'timed_out'}
SKIP_COLS = ['date', 'ticker', 'reason', 'raw']

# 봇 로그 문장 → 쉬운 말. ticker '*' = 그날 전체에 해당
PAT = [(re.compile(r'^(\S+) 이미 보유 → 건너뜀'), '이미 들고 있어서'),
       (re.compile(r'^(\S+) 가격 없음 → 건너뜀'), '가격을 못 받아서'),
       (re.compile(r'^자리 없음 → (\S+) 건너뜀'), '보유 종목 수가 꽉 차서(최대 10종목)'),
       (re.compile(r'^(\S+) 나눈 금액으로 1주도 못 삼 → 건너뜀'), '종목 수로 나눈 돈으로 1주도 살 수 없어서'),
       (re.compile(r'^(\S+) 살 돈 부족 → 건너뜀'), '살 돈이 모자라서')]
DAY = [(re.compile(r'새 매수 중지'), '그때 있던 자동 멈춤 규칙(실전 성적이 나쁘면 새 매수 중지) 때문에 — 2026-11-16 에 없앤 규칙'),
       (re.compile(r'장이 이미 닫혀 있음'), '조기 마감일이라 주문하지 않음'),
       (re.compile(r'미국 휴장일'), '미국 휴장일'),
       (re.compile(r'KISError|요청 실패'), '한국투자 응답이 없어 매수 단계가 중간에 멈춤'),
       (re.compile(r'손실 한도|MAX_DD|낙폭'), '손실 한도 규칙 때문에')]


def parse_preclose_log(text):
    """마감 전 작업 로그에서 봇의 매수 단계 부분을 읽는다. → (미국 날짜, [(종목, 이유, 원문)], 주문 접수된 종목들) 또는 (None, [], [])"""
    lines = [re.sub(r'^\d{4}-\d\d-\d\dT[\d:.]+Z\s?', '', l).rstrip() for l in text.split('\n')]
    try:
        i = next(k for k, l in enumerate(lines) if '봇 preclose' in l and 'ET ' in l)
    except StopIteration:
        return None, [], []
    m = re.search(r'ET (\d{4}-\d\d-\d\d)', lines[i])
    day = m.group(1) if m else None
    rows = []; ordered = []
    for l in lines[i + 1:i + 80]:
        s = l.strip()
        if s.startswith('##[group]') or s.startswith('##[endgroup]'):
            break
        m2 = re.search(r'✓ 신호 종가 매수: (\S+) 매수', s)
        if m2:
            ordered.append(m2.group(1)); continue
        for rx, why in PAT:
            m3 = rx.search(s)
            if m3:
                rows.append((m3.group(1), why, s)); break
        else:
            for rx, why in DAY:
                if rx.search(s):
                    rows.append(('*', why, s[:160])); break
    return day, rows, ordered


KIS_PATH = [('inquire-balance', '잔고 조회'), ('inquire-present-balance', '잔고 조회'), ('inquire-ccnl', '체결 내역 조회'), ('inquire-nccs', '미체결 주문 조회'),
            ('inquire-psamount', '살 수 있는 금액 조회'), ('order-rvsecncl', '주문 취소'), ('daytime-order', '주간거래 주문'), ('order', '주문'), ('tokenP', '접속 토큰 받기'),
            ('quotations', '시세 조회')]


def cause_of(text):
    """실패한 작업의 로그에서 원인 한 줄을 쉬운 말로. 못 찾으면 ''. (계좌번호·키는 로그에 원래 안 찍힌다)"""
    lines = [re.sub(r'^\d{4}-\d\d-\d\dT[\d:.]+Z\s?', '', l).rstrip() for l in text.split('\n')]
    for l in reversed(lines):
        m = re.search(r'KISError: (\S+) 요청 실패\((\w+)', l)
        if m:
            what = next((kr for key, kr in KIS_PATH if key in m.group(1)), '조회')
            why = '응답이 없었어요(연결 시간 초과)' if 'Timeout' in m.group(2) else ('접속이 끊겼어요' if 'Connection' in m.group(2) else f'요청이 실패했어요({m.group(2)})')
            return f'한국투자 {what} {why}'
        m = re.search(r'KISError: (.{0,80})', l)
        if m:
            return '한국투자 요청 실패: ' + re.sub(r'\d{6,}', '…', m.group(1))
    for l in reversed(lines):
        m = re.search(r'^(\w+(?:Error|Exception)): (.{0,80})', l.strip())
        if m:
            return f'{m.group(1)}: ' + re.sub(r'\d{6,}', '…', m.group(2))
    return ''


def merge_skips(new_rows):
    old = pd.read_csv(SKIPS, dtype=str, keep_default_na=False) if os.path.exists(SKIPS) else pd.DataFrame(columns=SKIP_COLS)
    df = pd.concat([old, pd.DataFrame(new_rows, columns=SKIP_COLS)], ignore_index=True)
    df = df.drop_duplicates(['date', 'ticker', 'reason'], keep='last').sort_values(['date', 'ticker']).reset_index(drop=True)
    os.makedirs('data', exist_ok=True)
    df.to_csv(SKIPS, index=False)
    return df


def from_dir(path):
    """미리 받아 둔 로그 텍스트(*.log)에서 '왜 안 샀나'를 채운다."""
    rows = []; days = set()
    for f in sorted(glob.glob(os.path.join(path, '*.log'))):
        day, rs, _ = parse_preclose_log(open(f, encoding='utf-8', errors='replace').read())
        if not day:
            continue
        days.add(day)
        rows += [(day, tk, why, raw) for tk, why, raw in rs]
    df = merge_skips(rows)
    print(f'로그 {len(days)}일치에서 이유 {len(rows)}줄 → {SKIPS} {len(df)}행')


# ─── GitHub (Actions 안에서, 읽기 권한 토큰) ─────────────────────────────────
def gh(path, raw=False):
    import requests
    tok = os.environ.get('GITHUB_TOKEN') or os.environ.get('GH_TOKEN') or ''
    h = {'Accept': 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28'}
    if tok:
        h['Authorization'] = f'Bearer {tok}'
    r = requests.get(f'{API}/repos/{REPO}{path}', headers=h, timeout=30)
    r.raise_for_status()
    return r.content.decode('utf-8', errors='replace') if raw else r.json()      # 로그는 UTF-8(한글) — r.text 는 글자가 깨진다


def recent_runs(wf, days):
    since = (datetime.now(timezone.utc) - timedelta(days=days)).strftime('%Y-%m-%dT%H:%M:%SZ')
    j = gh(f'/actions/workflows/{wf}/runs?per_page=100&created=%3E{since}')
    return j.get('workflow_runs', [])


def kst(iso):
    return datetime.strptime(iso, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc).astimezone(KST)


def build_health(days=4):
    """최근 며칠 봇 작업 중 실패한 것. 같은 작업이 30분 안에 다시 성공했으면 recovered=True, 그 뒤 언제든 다시 성공했으면 later_ok=True, cause=로그에서 읽은 원인"""
    problems = []; last_ok = {}
    for wf, name in WATCH.items():
        try:
            runs = recent_runs(wf, days)
        except Exception as e:
            print(f'  {wf} 작업 기록 조회 실패: {type(e).__name__}'); continue
        oks = sorted(kst(r['created_at']) for r in runs if r.get('conclusion') == 'success')
        if oks:
            last_ok[wf] = oks[-1].strftime('%Y-%m-%d %H:%M')
        for r in runs:
            if r.get('conclusion') in BAD:
                t = kst(r['created_at'])
                rec = any(0 <= (o - t).total_seconds() <= 1800 for o in oks)
                cause = ''
                try:                                           # 실패한 작업의 로그에서 원인 한 줄
                    for jb in gh(f"/actions/runs/{r['id']}/jobs").get('jobs', []):
                        if jb.get('conclusion') in BAD:
                            cause = cause_of(gh(f"/actions/jobs/{jb['id']}/logs", raw=True)); break
                except Exception:
                    pass
                problems.append(dict(workflow=wf, name=name, when_kst=t.strftime('%Y-%m-%d %H:%M'), conclusion=r['conclusion'], recovered=rec,
                                     later_ok=any(o > t for o in oks), cause=cause, url=r.get('html_url', ''), step=''))
    # 작업은 '성공'으로 끝났지만 봇의 매수 단계가 중간에 죽은 경우(로그로만 알 수 있음) — 마감 전 작업만 확인
    skips = []
    try:
        for r in recent_runs('preclose_scan.yml', days):
            if r.get('event') != 'workflow_dispatch' or r.get('status') != 'completed':
                continue
            for jb in gh(f"/actions/runs/{r['id']}/jobs").get('jobs', []):
                try:
                    text = gh(f"/actions/jobs/{jb['id']}/logs", raw=True)
                except Exception:
                    continue
                day, rows, _ = parse_preclose_log(text)
                if not day:
                    continue
                skips += [(day, tk, why, raw) for tk, why, raw in rows]
                if any('한국투자 응답이 없어' in why for _, why, _ in rows) and r.get('conclusion') == 'success':
                    problems.append(dict(workflow='preclose_scan.yml', name=WATCH['preclose_scan.yml'], when_kst=kst(r['created_at']).strftime('%Y-%m-%d %H:%M'),
                                         conclusion='매수 단계가 중간에 멈춤(한국투자 응답 없음)', recovered=False, url=r.get('html_url', ''), step='bot preclose'))
    except Exception as e:
        print(f'  마감 전 로그 읽기 실패: {type(e).__name__} {str(e)[:80]}')
    if skips:
        merge_skips(skips)
    problems.sort(key=lambda x: x['when_kst'], reverse=True)
    out = dict(checked_kst=datetime.now(KST).strftime('%Y-%m-%d %H:%M'), days=days, problems=problems, last_ok=last_ok, names=WATCH)
    os.makedirs('data', exist_ok=True)
    json.dump(out, open(HEALTH, 'w'), ensure_ascii=False, indent=1)
    print(f"작업 상태: 최근 {days}일 실패 {len(problems)}건(다시 성공 {sum(p['recovered'] for p in problems)}건) · 이유 {len(skips)}줄")
    return out


if __name__ == '__main__':
    if '--dir' in sys.argv:
        from_dir(sys.argv[sys.argv.index('--dir') + 1])
    else:
        d = 4
        if '--days' in sys.argv:
            d = int(sys.argv[sys.argv.index('--days') + 1])
        build_health(d)
