# EHS Incident Briefing Agent

산업안전보건관리자·EHS 실무자에게 최근 7일간의 국내 산업재해 소식을
**수집 → 선별 → 요약 → 검수 → Discord 발행**까지 자동으로 처리하는 LangGraph 뉴스레터 에이전트입니다.
설계 이유와 실행 기록은 [REPORT.md](REPORT.md)에 있습니다.

## 설치

```bash
python -m venv .venv
.venv\Scripts\activate        # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # Windows: copy .env.example .env
```

`.env`에 다음 값을 넣습니다. `.env`는 `.gitignore`에 들어 있어 커밋되지 않습니다.

| 변수 | 설명 |
| --- | --- |
| `DATA_GO_KR_API_KEY` | 공공데이터포털 인증키(Decoding). 「사고사망 게시판」「국내재해사례 게시판」 활용신청 필요 |
| `OPENAI_API_KEY` | OpenAI API 키 |
| `OPENAI_MODEL` | 기본 `gpt-4.1-mini` |
| `DISCORD_WEBHOOK_URL` | 발행할 Discord 채널의 웹훅 주소 |
| `DRY_RUN` | `1`이면 보내지 않고 `logs/preview_*.json`에 미리보기만 저장 |

## 실행

```bash
python newsletter.py                       # .env의 DRY_RUN을 따름
python newsletter.py --send                # Discord로 실제 발행
python newsletter.py --dry-run             # 보내지 않고 미리보기만
python newsletter.py --days 14             # 수집 기간 변경 (기본 7일)
python newsletter.py --dry-run --inject-error once     # 첫 요약에 틀린 정보 주입 → 검수·재작성 확인
python newsletter.py --dry-run --inject-error always   # 재작성본에도 주입 → 해당 기사만 제외 확인
```

실행할 때마다 `logs/run_YYYYMMDD_HHMMSS.json`에 소스별 수집 결과, 전체 후보의 점수와 탈락 이유,
검수 시도별 결과, 발행 HTTP 결과가 저장됩니다. 로그를 저장하기 전에 인증키와 웹훅 주소를 가립니다.

## 파일

```
ehs-incident-newsletter/
├── newsletter.py      # 전체 워크플로 (수집·선별·요약·검수·발행)
├── requirements.txt
├── REPORT.md          # 과제 보고서
├── .env.example       # 환경변수 예시 (값 없음)
├── logs/              # 실행 기록 (logs/dev는 개발 중 실행 기록)
└── screenshots/       # Discord 발행 화면
```
