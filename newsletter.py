"""EHS Incident Briefing Agent

산업안전보건관리자·EHS 실무자에게 최근 7일간의 국내 산업재해 소식을
수집 → 선별 → 요약 → 검수 → Discord 발행하는 LangGraph 워크플로.

실행:
    python newsletter.py                    # .env의 DRY_RUN 값을 따름 (기본 1 = 보내지 않음)
    python newsletter.py --send             # Discord로 실제 발행
    python newsletter.py --inject-error once     # 첫 요약에 오류를 넣어 검수·재작성 확인
    python newsletter.py --inject-error always   # 재작성본에도 오류를 넣어 제외 처리 확인
"""
import argparse
import difflib
import html
import json
import operator
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, TypedDict

import feedparser
import requests
from dotenv import load_dotenv
from langgraph.graph import END, START, StateGraph
from openai import OpenAI
from pydantic import BaseModel, Field

BASE = Path(__file__).resolve().parent
load_dotenv(BASE / ".env")
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

KST = timezone(timedelta(hours=9))
UA = {"User-Agent": "Mozilla/5.0 (ehs-incident-newsletter; course project)"}
MODEL = os.environ.get("OPENAI_MODEL", "gpt-4.1-mini")

WINDOW_DAYS = 7        # 최근 며칠 안에 게시된 자료를 모을지
MIN_GIVEN = 80         # RSS 요약이 이보다 짧으면 근거 부족으로 제외
MIN_SCORE = 60         # 적격 기준 총점
MAX_PICK, MIN_PICK = 5, 3
MAX_PER_SOURCE = 3     # 한 소스가 브리핑을 독점하지 않도록
MAX_REWRITE = 1        # 검수 실패 시 재작성 횟수

KOSHA_DEATH_URL = "https://apis.data.go.kr/B552468/news_api02/getNews_api02"
KOSHA_CASE_URL = "https://apis.data.go.kr/B552468/disaster_api02/getdisaster_api02"
KOSHA_DEATH_PAGE = ("https://portal.kosha.or.kr/business-apply-search/etc-biz/acc-invest-act/cont2"
                    "?bbsId=B2025021314108&pstNo={}")
KOSHA_CASE_PAGE = "https://www.data.go.kr/data/15121001/openapi.do"
RSS_SOURCES = [
    ("한국안전신문", "https://www.119news.net/rss/allArticle.xml"),
    ("안전저널", "https://www.anjunj.com/rss/allArticle.xml"),
]

_client = None


def llm():
    global _client
    if _client is None:
        _client = OpenAI()
    return _client


def mask(text):
    """로그·에러 메시지에서 비밀값을 지운다."""
    text = str(text)
    for k in ("DATA_GO_KR_API_KEY", "OPENAI_API_KEY", "DISCORD_WEBHOOK_URL"):
        v = os.environ.get(k)
        if v:
            text = text.replace(v, f"<{k}>")
            text = text.replace(requests.utils.quote(v, safe=""), f"<{k}>")
    return re.sub(r"serviceKey=[^&\s]+", "serviceKey=<hidden>", text)


def say(line):
    print(line, flush=True)
    return line


def html_to_text(s):
    s = re.sub(r"(?i)<br\s*/?>|</p>", "\n", s or "")
    s = html.unescape(re.sub(r"<[^>]+>", "", s)).replace("\xa0", " ")
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in s.splitlines()]
    return "\n".join(ln for ln in lines if ln)


def parse_stamp(code):
    """arno/boardno 앞 14자리(YYYYMMDDHHMMSS)는 등록 시각이다."""
    try:
        return datetime.strptime(code[:14], "%Y%m%d%H%M%S").replace(tzinfo=KST)
    except (ValueError, TypeError):
        return None


def find_incident_date(text, posted):
    """본문에서 사고 발생일을 찾는다. 없거나 달력에 없는 날짜면 None (게시일과 구분)."""
    def valid(y, mo, d):
        try:
            return date(int(y), int(mo), int(d)).isoformat()
        except ValueError:                                      # 예: 2026. 13. 45.
            return None

    m = re.search(r"(20\d\d)\s*\.\s*(\d{1,2})\s*\.\s*(\d{1,2})\s*\.", text)
    if m:
        return valid(*m.groups())
    m = re.search(r"\[(\d{1,2})/(\d{1,2})\s*,", text)          # 사고사망 제목 "[12/16, 지역]"
    if m and posted:
        return valid(posted.year, *m.groups())
    return None


# ───────────────────────────── ① 수집 ─────────────────────────────

def kosha_get(url, call_id, rows):
    params = {"serviceKey": os.environ["DATA_GO_KR_API_KEY"], "pageNo": 1,
              "numOfRows": rows, "callApiId": call_id}
    r = requests.get(url, params=params, timeout=30)
    r.raise_for_status()
    data = r.json()
    if data.get("header", {}).get("resultCode") != "00":
        raise RuntimeError(f"API 오류 {data.get('header')}")
    items = data["body"]["items"]["item"]
    return items if isinstance(items, list) else [items]


def fetch_kosha_deaths():
    out = []
    for it in kosha_get(KOSHA_DEATH_URL, "1040", 50):
        posted = parse_stamp(it.get("arno"))
        text = html_to_text(it.get("contents"))
        title = (it.get("keyword") or "").strip()
        out.append({"source": "안전보건공단 사고사망 속보", "kind": "공식(API)",
                    "title": title, "url": KOSHA_DEATH_PAGE.format(it.get("arno")),
                    "posted": posted, "incident_date": find_incident_date(text, posted)
                    or find_incident_date(title, posted),
                    "industry": None, "given": f"{title}\n{text}"})
    return out


def fetch_kosha_cases():
    out = []
    for it in kosha_get(KOSHA_CASE_URL, "1060", 30):
        posted = parse_stamp(it.get("boardno"))
        text = html_to_text(it.get("contents"))
        out.append({"source": "안전보건공단 국내재해사례", "kind": "공식(API)",
                    "title": (it.get("keyword") or "").strip(), "url": KOSHA_CASE_PAGE,
                    "posted": posted, "incident_date": find_incident_date(text, posted),
                    "industry": it.get("business"), "given": text})
    return out


def rss_fetcher(name, url):
    def fetch():
        r = requests.get(url, headers=UA, timeout=30)
        r.raise_for_status()
        out = []
        for e in feedparser.parse(r.content).entries:
            t = e.get("published_parsed")
            # 두 매체 모두 시간대 없이 한국 시간을 적는다
            posted = datetime(*t[:6], tzinfo=KST) if t else None
            out.append({"source": name, "kind": "언론(RSS)", "title": e.title.strip(),
                        "url": e.link, "posted": posted, "incident_date": None,
                        "industry": None, "given": html_to_text(e.get("summary", ""))})
        return out
    return fetch


SOURCES = [("안전보건공단 사고사망 속보", fetch_kosha_deaths),
           *[(n, rss_fetcher(n, u)) for n, u in RSS_SOURCES],
           ("안전보건공단 국내재해사례", fetch_kosha_cases)]


def norm_title(t):
    return re.sub(r"[\W_]+", "", re.sub(r"\[[^\]]*\]", "", t)).lower()


def collect(s):
    since = datetime.now(KST) - timedelta(days=s["days"])
    stats, items, log = [], [], [say(f"① 수집  기준: {since:%Y-%m-%d %H:%M} 이후 게시")]
    for name, fetch in SOURCES:
        try:
            raw = fetch()
            recent = [x for x in raw if x["posted"] and x["posted"] >= since]
            usable = [x for x in recent if len(x["given"]) >= MIN_GIVEN]
            stats.append({"source": name, "ok": True, "fetched": len(raw),
                          "in_window": len(recent), "usable": len(usable),
                          "dropped_short_summary": [x["title"] for x in recent if x not in usable]})
            items += usable
            log.append(say(f"   ✔ {name}: 받음 {len(raw)} · 최근 {s['days']}일 {len(recent)} · 사용 {len(usable)}"))
        except Exception as e:                      # 한 소스가 실패해도 계속 진행
            stats.append({"source": name, "ok": False, "error": mask(e)})
            log.append(say(f"   ✘ {name}: 실패 · {mask(e)[:150]}"))

    # 중복 제거 1단계(코드): 같은 URL, 거의 같은 제목
    seen_url, kept, dups = set(), [], []
    for x in sorted(items, key=lambda x: x["posted"], reverse=True):
        nt = norm_title(x["title"])
        same = next((k for k in kept if difflib.SequenceMatcher(None, nt, norm_title(k["title"])).ratio() > 0.85), None)
        if (x["url"] in seen_url and x["url"] != KOSHA_CASE_PAGE) or same:
            dups.append({"title": x["title"], "source": x["source"],
                         "duplicate_of": same["title"] if same else "같은 URL"})
            continue
        seen_url.add(x["url"])
        kept.append(x)
    for i, x in enumerate(kept):
        x["id"] = i
    ok_sources = sum(st["ok"] for st in stats)
    log.append(say(f"   수집 성공 소스 {ok_sources}/{len(stats)} · 후보 {len(kept)}건 (중복 {len(dups)}건 제거)"))
    return {"collected": kept, "sources": stats,
            "dedup": dups, "log": log}


# ───────────────────────────── ② 선별 ─────────────────────────────

CRITERIA = """독자: 국내 제조·건설·물류·서비스 사업장의 산업안전보건관리자와 EHS 실무자.
독자는 이 브리핑을 보고 자기 사업장의 위험성평가, 안전점검, 안전보건교육(TBM 포함)에 쓸 사례를 고른다.

점수 기준 (정수로 매길 것)
- relevance (0~30): 산업안전보건 관련성. 사업장에서 일하던 근로자에게 일어난 재해(추락, 끼임, 맞음, 깔림, 붕괴,
  화재, 폭발, 감전, 질식, 화학물질 누출 등)나 그 사고에 대한 당국의 직접 조치면 높게.
  일반 교통사고·범죄·가정 화재·자연재해 일반 보도, 단순 행사·홍보·인사·캠페인·정책 홍보는 낮게(0~10).
- severity (0~25): 재해의 중대성과 잠재적 위험. 사망·다수 부상·대형 화재·폭발·누출이면 높게.
- applicability (0~25): 다른 사업장에서 같은 작업·설비·공정 위험을 점검하는 데 쓸 수 있는가.
  작업 내용과 사고 형태가 구체적일수록 높게.
- reliability (0~15): 근거 자료가 언제, 어디서, 무슨 작업 중, 어떤 사고였는지를 구체적으로 담고 있는가.
- is_incident: 실제로 발생한 산업재해(또는 그 사고에 대한 직접 후속 조치) 소식이면 true, 아니면 false."""


class Score(BaseModel):
    relevance: int = Field(ge=0, le=30)
    severity: int = Field(ge=0, le=25)
    applicability: int = Field(ge=0, le=25)
    reliability: int = Field(ge=0, le=15)
    is_incident: bool
    accident_type: str = Field(description="재해 유형 한 단어(예: 추락, 끼임, 맞음, 깔림, 화재, 폭발, 해당 없음)")
    event_place: str = Field(description="사고가 난 시·군·구 이름 하나(예: 안산시, 평택시). 알 수 없으면 빈 문자열")
    event_date: str = Field(description="자료에 사고일이 명시돼 있으면 MM-DD(예: '15일'이고 게시월이 12월이면 12-15). 없으면 빈 문자열")
    reason: str = Field(description="점수를 준 이유 한 문장")


def freshness(posted):
    """최신성(0~5)은 코드로 계산한다."""
    age = (datetime.now(KST) - posted).total_seconds() / 86400
    return 5 if age <= 1 else 4 if age <= 3 else 3 if age <= 5 else 2 if age <= 7 else 0


def score_one(x):
    sc = llm().chat.completions.parse(
        model=MODEL, temperature=0,
        messages=[{"role": "system", "content": CRITERIA + "\n\n아래 자료 한 건만 보고 점수를 매기세요."},
                  {"role": "user", "content": f"[출처] {x['source']}\n[게시일] {x['posted']:%Y-%m-%d}\n"
                                              f"[제목] {x['title']}\n[내용]\n{x['given'][:1500]}"}],
        response_format=Score).choices[0].message.parsed
    total = sc.relevance + sc.severity + sc.applicability + sc.reliability + freshness(x["posted"])
    return {**sc.model_dump(), "freshness": freshness(x["posted"]), "total": total}


def place_key(p):
    """'경기 안산시 성림유화 사업장' → '안산시'. 광역시·특별시는 건너뛰고 첫 시·군·구를 쓴다."""
    for tok in re.findall(r"[가-힣]{1,6}(?:시|군|구)(?![가-힣])", p or ""):
        if not tok.endswith(("특별시", "광역시", "특별자치시")):
            return tok
    return ""


def date_key(d):
    m = re.fullmatch(r"\s*(?:20\d\d-)?(\d{1,2})-(\d{1,2})\s*", d or "")
    return f"{int(m.group(1)):02d}-{int(m.group(2)):02d}" if m else ""


def same_event(a, b):
    """같은 사고인지 코드로 판단: 사고 장소(시·군·구)가 같고, 사고일이 같거나(둘 다 있을 때) 재해 유형이 같다."""
    pa, pb = place_key(a.get("event_place")), place_key(b.get("event_place"))
    if not pa or pa != pb:
        return False
    da, db = date_key(a.get("event_date")), date_key(b.get("event_date"))
    if da and db:
        return da == db
    return a.get("accident_type") == b.get("accident_type")


def select(s):
    items = s["collected"]
    if not items:
        return {"picked": [], "scored": [], "log": [say("② 선별  후보 0건")]}
    with ThreadPoolExecutor(6) as ex:
        results = list(ex.map(lambda x: _safe(score_one, x), items))
    scored = []
    for x, sc in zip(items, results):
        rec = {"id": x["id"], "source": x["source"], "title": x["title"], "url": x["url"],
               "posted": x["posted"].strftime("%Y-%m-%d %H:%M")}
        if isinstance(sc, Exception):
            rec.update(total=0, status="탈락", why_out=f"채점 오류: {mask(sc)[:100]}")
        else:
            rec.update(sc)
            if not sc["is_incident"]:
                rec.update(status="탈락", why_out="실제 산업재해 소식이 아님")
            elif sc["total"] < MIN_SCORE:
                rec.update(status="탈락", why_out=f"총점 {sc['total']} < 기준 {MIN_SCORE}")
            else:
                rec.update(status="적격")
        scored.append(rec)

    eligible = sorted([r for r in scored if r["status"] == "적격"], key=lambda r: -r["total"])
    by_id = {x["id"]: x for x in items}

    # 중복 제거 2단계: 다른 매체가 같은 사고를 보도한 경우 점수가 높은 한 건만 남긴다
    # 공식 자료(API)와 점수가 같으면 공식 자료를 우선한다
    eligible.sort(key=lambda r: (-r["total"], "API" not in by_id[r["id"]]["kind"]))
    leaders = []
    for r in eligible:
        lead = next((l for l in leaders if same_event(l, r)), None)
        if lead:
            r.update(status="탈락", why_out=f"같은 사고 중복 ({r['event_place']} {r['event_date']}, 대표: {lead['title'][:30]})")
        else:
            leaders.append(r)

    picked, per_source = [], {}
    for r in sorted([r for r in scored if r["status"] == "적격"], key=lambda r: -r["total"]):
        if len(picked) >= MAX_PICK:
            r.update(status="탈락", why_out=f"적격이나 순위 밖 (상위 {MAX_PICK}건 초과)")
        elif per_source.get(r["source"], 0) >= MAX_PER_SOURCE:
            r.update(status="탈락", why_out=f"적격이나 같은 소스 {MAX_PER_SOURCE}건 초과")
        else:
            r["status"] = "선정"
            per_source[r["source"]] = per_source.get(r["source"], 0) + 1
            picked.append({**by_id[r["id"]], "score": r["total"], "accident_type": r["accident_type"]})

    log = [say(f"② 선별  후보 {len(items)} → 적격 {len(eligible)} → 선정 {len(picked)}건 (기준 총점 {MIN_SCORE}점)")]
    for r in sorted(scored, key=lambda r: -r.get("total", 0)):
        mark = "★" if r["status"] == "선정" else " "
        log.append(say(f"   {mark} {r.get('total', 0):>3}점 [{r['source']}] {r['title'][:45]}"
                       + ("" if r["status"] == "선정" else f"  ← {r['why_out']}")))
    if len(picked) < MIN_PICK:
        log.append(say(f"   ⚠ 적격 자료가 {len(picked)}건뿐이라 {MIN_PICK}건을 채우지 않음 (무관한 기사를 억지로 넣지 않음)"))
    return {"picked": picked, "scored": scored, "log": log}


def _safe(fn, *a):
    try:
        return fn(*a)
    except Exception as e:
        return e


# ───────────────────────────── ③ 요약 ─────────────────────────────

class Draft(BaseModel):
    headline: str = Field(description="30자 내외 한국어 제목. 근거 자료의 사실만")
    accident_type: str = Field(description="재해 유형(예: 추락, 끼임, 맞음, 화재, 폭발)")
    industry: str = Field(description="업종 또는 현장 종류. 근거에 없으면 '확인 불가'")
    incident_date: str = Field(description="사고 발생일을 근거에 적힌 그대로(예: 2026-12-16, 12월 16일, 15일). "
                                           "'전날'처럼 상대 표현만 있으면 계산하지 말고 '확인 불가'")
    overview: str = Field(description="사고 개요 2~3문장. ~습니다체. 근거 자료에 있는 사실만")
    cause: str = Field(description="근거 자료에 원인이 명시된 경우만 그 내용. 아니면 정확히 '확인되지 않음(조사 중)'")
    insight: str = Field(description="안전보건관리자를 위한 실무 시사점 1~2문장. 위험성평가·안전점검·안전보건교육 관점의 일반적 권고")
    evidence_quotes: list[str] = Field(description="개요를 뒷받침하는 근거 자료 속 문장을 글자 그대로 1~3개 복사")


WRITER = """당신은 산업안전보건관리자를 위한 산업재해 브리핑 작성자입니다. [근거 자료]만 읽고 작성하세요.
규칙
- 근거 자료에 없는 숫자, 날짜, 지명, 회사명, 피해 규모를 쓰지 마세요. 날짜를 계산하거나 추정하지 마세요.
- 사고 원인은 근거 자료에 원인으로 명시된 경우에만 쓰고, 아니면 '확인되지 않음(조사 중)'으로 쓰세요.
  사고가 일어난 경위(예: '떨어짐', '맞음')는 개요에 쓰되 원인으로 단정하지 마세요.
- 법령 위반 여부, 책임 소재를 추측하지 마세요. '대형', '참사', '충격' 같은 과장 표현을 쓰지 마세요.
- insight는 이 사고에 대한 새로운 사실을 주장하지 말고, 비슷한 작업을 하는 사업장이 위험성평가·점검·교육에서
  확인해 볼 점을 일반적 권고로 쓰세요. insight에는 숫자를 쓰지 마세요.
- 기사 문장을 길게 그대로 옮기지 말고 새 문장으로 요약하세요(evidence_quotes만 원문 그대로)."""


def draft(item, feedback=None):
    user = (f"[출처] {item['source']}\n[게시일] {item['posted']:%Y-%m-%d}\n[제목] {item['title']}\n"
            f"[근거 자료]\n{item['given']}")
    if feedback:
        user += "\n\n[이전 요약의 검수 지적 사항 — 반드시 고쳐서 다시 쓰세요]\n- " + "\n- ".join(feedback)
    d = llm().chat.completions.parse(
        model=MODEL, temperature=0,
        messages=[{"role": "system", "content": WRITER}, {"role": "user", "content": user}],
        response_format=Draft).choices[0].message.parsed
    return d.model_dump()


def summarize(s):
    out, log = [], [say(f"③ 요약  {len(s['picked'])}건")]
    for it in s["picked"]:
        try:
            d = draft(it)
        except Exception as e:
            log.append(say(f"   ✘ 요약 실패, 제외: {it['title'][:40]} · {mask(e)[:100]}"))
            continue
        out.append({"item": it, "draft": d, "attempt": 0})
        log.append(say(f"   ✔ {d['headline']}"))

    # 테스트용: 일부러 틀린 정보를 넣어 검수가 잡아내는지 확인한다
    if s.get("inject") and out:
        out[0]["draft"] = inject_error(out[0]["draft"])
        out[0]["injected"] = True
        log.append(say(f"   🧪 오류 주입({s['inject']}): '{out[0]['draft']['headline']}'에 틀린 사망자 수·날짜·원인을 넣음"))
    return {"drafted": out, "log": log}


def inject_error(d):
    d = dict(d)
    d["overview"] = d["overview"] + " 이 사고로 근로자 7명이 숨지고 12명이 다쳤습니다."
    d["incident_date"] = "2026-11-03"
    d["cause"] = "안전난간 미설치와 관리감독자의 안전교육 미실시로 인한 사고입니다."
    return d


# ───────────────────────────── ④ 검수 ─────────────────────────────

FACT_FIELDS = ("headline", "accident_type", "industry", "incident_date", "overview", "cause", "insight")
NOT_FOUND = ("확인 불가", "확인되지 않음(조사 중)")


def nums(text):
    return {str(float(n)).rstrip("0").rstrip(".") for n in re.findall(r"\d+(?:\.\d+)?", text.replace(",", ""))}


def squash(t):
    """공백·문장부호·따옴표 차이는 무시하고 글자만 비교한다."""
    return re.sub(r"[\W_]+", "", t)


def code_check(item, d):
    """코드로 확인할 수 있는 것: 출처·URL, 숫자·날짜, 근거 문장 인용."""
    problems = []
    if not item.get("source") or not str(item.get("url", "")).startswith("http"):
        problems.append("출처 또는 원문 URL이 없음")
    allowed = nums(item["given"] + " " + item["title"]) | nums(item["posted"].strftime("%Y %m %d"))
    for f in FACT_FIELDS:
        bad = nums(d[f]) - allowed
        if bad:
            problems.append(f"[{f}] 근거 자료에 없는 숫자 {sorted(bad)}")
    if item.get("incident_date") and d["incident_date"] not in NOT_FOUND:
        y, m, dd = item["incident_date"].split("-")
        if not ({str(int(m)), str(int(dd))} <= nums(d["incident_date"])):
            problems.append(f"[incident_date] 근거의 사고일 {item['incident_date']}와 다름: {d['incident_date']}")
    given = squash(item["given"])
    quotes = [q for q in d.get("evidence_quotes", []) if q.strip()]
    if not quotes:
        problems.append("근거 문장(evidence_quotes)이 없음")
    for q in quotes:
        if squash(q) not in given:
            problems.append(f"근거 문장이 근거 자료에 그대로 없음: '{q[:40]}'")
    return problems


class Verdict(BaseModel):
    facts_consistent: bool = Field(description="제목·유형·업종·개요가 근거 자료와 일치")
    numbers_dates_correct: bool = Field(description="날짜·인원·수치가 근거 자료와 일치")
    no_unsupported_cause: bool = Field(description="근거에 없는 사고 원인·법령 위반·책임을 주장하지 않음")
    no_exaggeration: bool = Field(description="과장이나 잘못된 해석이 없음")
    insight_separated: bool = Field(description="insight가 새 사실을 주장하지 않고 일반적 실무 권고에 머묾")
    problems: list[str] = Field(description="실패한 항목의 구체적 문제만. 문제 없는 항목은 쓰지 말 것. 없으면 빈 목록")


CHECKER = """당신은 산업재해 브리핑 검수자입니다. [요약]을 [근거 자료]와 대조해 다섯 항목을 판정하세요.
- 근거 자료에 없는 사실(인원, 날짜, 장소, 회사, 원인, 법령 위반, 책임)을 새로 주장하면 실패입니다.
- cause가 '확인되지 않음(조사 중)'이면 원인 항목은 통과입니다. 근거에 원인이 명시되지 않았는데 원인을 단정하면 실패입니다.
- 사고 경위를 자연스럽게 바꿔 쓰거나 줄인 것은 문제가 아닙니다.
- 근거에 있는 정보를 '확인 불가'로 비워 둔 것은 틀린 정보가 아니므로 실패가 아닙니다. 틀리거나 없는 정보를 쓴 것만 실패입니다.

- insight는 일반적 안전관리 권고라면 통과입니다. 이 사고에 대한 새로운 사실을 주장하면 실패입니다."""


def llm_check(item, d):
    body = "\n".join(f"[{f}] {d[f]}" for f in FACT_FIELDS)
    v = llm().chat.completions.parse(
        model=MODEL, temperature=0,
        messages=[{"role": "system", "content": CHECKER},
                  {"role": "user", "content": f"[근거 자료]\n{item['title']}\n{item['given']}\n\n[요약]\n{body}"}],
        response_format=Verdict).choices[0].message.parsed
    flags = [k for k in ("facts_consistent", "numbers_dates_correct", "no_unsupported_cause",
                         "no_exaggeration", "insight_separated") if not getattr(v, k)]
    return flags, v.problems


def audit(item, d):
    code_p = code_check(item, d)
    flags, llm_p = llm_check(item, d)
    problems = code_p + [f"(LLM) {p}" for p in llm_p] + ([f"(LLM 실패 항목) {', '.join(flags)}"] if flags and not llm_p else [])
    return {"passed": not code_p and not flags, "code_problems": code_p,
            "llm_failed_checks": flags, "llm_problems": llm_p}, problems


def verify(s):
    kept, records, log = [], [], [say(f"④ 검수  {len(s['drafted'])}건")]
    for entry in s["drafted"]:
        item, d = entry["item"], entry["draft"]
        rec = {"title": item["title"], "source": item["source"], "url": item["url"],
               "injected_error": entry.get("injected", False), "attempts": []}
        try:
            result, problems = audit(item, d)
            rec["attempts"].append({"attempt": 0, "draft": d, **result})
            tries = 0
            while not result["passed"] and tries < MAX_REWRITE:
                tries += 1
                log.append(say(f"   ✘ 불합격 → 재작성 {tries}회: {d['headline']}"))
                for p in problems[:6]:
                    log.append(say(f"       - {p[:110]}"))
                d = draft(item, feedback=problems)
                if entry.get("injected") and s.get("inject") == "always":
                    d = inject_error(d)
                    log.append(say("   🧪 오류 주입(always): 재작성본에도 틀린 정보를 넣음"))
                result, problems = audit(item, d)
                rec["attempts"].append({"attempt": tries, "draft": d, **result})
        except Exception as e:
            rec.update(final="제외", reason=f"검수 오류: {mask(e)[:150]}")
            records.append(rec)
            log.append(say(f"   ✘ 검수 오류로 제외: {item['title'][:40]}"))
            continue
        rewritten = len(rec["attempts"]) > 1
        if result["passed"]:
            kept.append({"item": item, "draft": d})
            rec.update(final="통과", rewritten=rewritten)
            log.append(say(f"   ✔ 통과{' (재작성 후)' if rewritten else ''}: {d['headline']}"))
        else:
            rec.update(final="제외", rewritten=rewritten, reason=problems)
            log.append(say(f"   ✘ 재작성 후에도 불합격 → 이 기사만 제외: {d['headline']}"))
            for p in problems[:6]:
                log.append(say(f"       - {p[:110]}"))
        records.append(rec)
    log.append(say(f"   검수 결과 {len(s['drafted'])} → 통과 {len(kept)}건"))
    return {"verified": kept, "audit": records, "log": log}


# ───────────────────────────── ⑤ 발행 ─────────────────────────────

EMBED_MAX, TOTAL_MAX, DESC_MAX = 10, 5800, 4096


def build_embeds(day, arts):
    head = {"title": f"[EHS Incident Briefing] {day}",
            "description": (f"최근 {WINDOW_DAYS}일 국내 산업재해 소식 {len(arts)}건\n"
                            "📌 확인된 사실: 공단 공식 자료·언론 RSS 요약 근거\n"
                            "💡 실무 시사점: AI가 생성한 일반적 참고사항 (법적 판단 아님)"),
            "color": 0xE67E22}
    embeds = [head]
    for i, a in enumerate(arts, 1):
        it, d = a["item"], a["draft"]
        desc = (f"**재해 유형** {d['accident_type']} · **업종** {d['industry']}\n"
                f"**사고 발생일** {d['incident_date']} · **게시일** {it['posted']:%Y-%m-%d}\n\n"
                f"📌 **사고 개요 (확인된 사실)**\n{d['overview']}\n"
                f"**원인:** {d['cause']}\n\n"
                f"💡 **실무 시사점 (AI 생성 인사이트)**\n{d['insight']}")
        embeds.append({"title": f"{i}. {d['headline']}"[:256], "url": it["url"],
                       "description": desc[:DESC_MAX], "color": 0xC0392B,
                       "footer": {"text": f"출처: {it['source']} · {it['kind']}"}})
    return embeds


def size(e):
    return len(e["title"]) + len(e["description"]) + len(e.get("footer", {}).get("text", ""))


def split_messages(embeds):
    """Discord 한도(메시지당 embed 10개, 6000자)를 넘지 않게 여러 메시지로 나눈다."""
    msgs, cur = [], []
    for e in embeds:
        if cur and (len(cur) >= EMBED_MAX or sum(map(size, cur)) + size(e) > TOTAL_MAX):
            msgs.append(cur)
            cur = []
        cur.append(e)
    return msgs + ([cur] if cur else [])


def publish(s):
    day = datetime.now(KST).strftime("%Y-%m-%d")
    arts = s["verified"]
    if not arts:
        reason = "검수를 통과한 기사가 없어 발행하지 않음 (정상 무발행)"
        return {"published": {"sent": False, "reason": reason}, "log": [say(f"⑤ 발행  {reason}")]}
    msgs = split_messages(build_embeds(day, arts))
    webhook = os.environ.get("DISCORD_WEBHOOK_URL", "")
    if s["dry_run"] or not webhook:
        preview = BASE / "logs" / f"preview_{datetime.now(KST):%Y%m%d_%H%M%S}.json"
        preview.write_text(json.dumps(msgs, ensure_ascii=False, indent=2), encoding="utf-8")
        why = "DRY_RUN" if s["dry_run"] else "웹훅 주소 없음"
        return {"published": {"sent": False, "reason": why, "messages": len(msgs)},
                "log": [say(f"⑤ 발행  {why} · 메시지 {len(msgs)}개 미리보기 저장: logs/{preview.name}")]}
    results, log = [], [say(f"⑤ 발행  Discord 메시지 {len(msgs)}개 전송")]
    for i, embeds in enumerate(msgs, 1):
        try:
            r = requests.post(webhook, params={"wait": "true"},
                              json={"username": "EHS Incident Briefing", "embeds": embeds}, timeout=30)
            results.append({"message": i, "status": r.status_code, "ok": r.ok,
                            "error": None if r.ok else mask(r.text[:200])})
            log.append(say(f"   {'✔' if r.ok else '✘'} 메시지 {i}: HTTP {r.status_code}"))
        except Exception as e:
            results.append({"message": i, "ok": False, "error": mask(e)})
            log.append(say(f"   ✘ 메시지 {i}: {mask(e)[:120]}"))
        time.sleep(1)
    return {"published": {"sent": all(r["ok"] for r in results), "articles": len(arts), "requests": results},
            "log": log}


# ───────────────────────────── 그래프 ─────────────────────────────

class State(TypedDict, total=False):
    days: int
    dry_run: bool
    inject: str
    sources: list
    dedup: list
    collected: list
    scored: list
    picked: list
    drafted: list
    verified: list
    audit: list
    published: dict
    log: Annotated[list, operator.add]


def build():
    g = StateGraph(State)
    for name, fn in [("collect", collect), ("select", select), ("summarize", summarize),
                     ("verify", verify), ("publish", publish)]:
        g.add_node(name, fn)
    g.add_edge(START, "collect")
    g.add_edge("collect", "select")
    g.add_edge("select", "summarize")
    g.add_edge("summarize", "verify")
    g.add_edge("verify", "publish")
    g.add_edge("publish", END)
    return g.compile()


def jsonable(o):
    if isinstance(o, datetime):
        return o.strftime("%Y-%m-%d %H:%M")
    raise TypeError(type(o))


def main():
    ap = argparse.ArgumentParser(description="EHS Incident Briefing Agent")
    ap.add_argument("--send", action="store_true", help="Discord로 실제 발행 (DRY_RUN 무시)")
    ap.add_argument("--dry-run", action="store_true", help="보내지 않고 미리보기만 저장")
    ap.add_argument("--days", type=int, default=WINDOW_DAYS)
    ap.add_argument("--inject-error", choices=["once", "always"], help="검수 테스트용 오류 주입")
    a = ap.parse_args()
    dry = a.dry_run or (not a.send and os.environ.get("DRY_RUN", "1") != "0")

    missing = [k for k in ("DATA_GO_KR_API_KEY", "OPENAI_API_KEY") if not os.environ.get(k)]
    if missing:
        sys.exit(f".env에 {', '.join(missing)} 값을 넣어 주세요.")

    started = datetime.now(KST)
    say(f"=== [EHS Incident Briefing] {started:%Y-%m-%d} 실행 · 모델 {MODEL} · {'DRY-RUN' if dry else '실제 발행'} ===")
    final = build().invoke({"days": a.days, "dry_run": dry, "inject": a.inject_error or "", "log": []})

    record = {
        "run_at": started.strftime("%Y-%m-%d %H:%M:%S"), "model": MODEL, "dry_run": dry,
        "inject_error": a.inject_error, "window_days": a.days,
        "sources": final.get("sources"), "dedup_removed": final.get("dedup"),
        "selection": sorted(final.get("scored", []), key=lambda r: -r.get("total", 0)),
        "audit": final.get("audit"), "published": final.get("published"), "log": final.get("log"),
    }
    (BASE / "logs").mkdir(exist_ok=True)
    tag = f"_inject-{a.inject_error}" if a.inject_error else ""
    path = BASE / "logs" / f"run_{started:%Y%m%d_%H%M%S}{tag}.json"
    path.write_text(mask(json.dumps(record, ensure_ascii=False, indent=2, default=jsonable)), encoding="utf-8")
    say(f"=== 실행 기록 저장: logs/{path.name} ===")


if __name__ == "__main__":
    main()
