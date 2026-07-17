# YouTube 자막 자동 수집 & 노션 저장 파이프라인 — 설계 문서

> 2026-02-16 | 브레인스토밍 결과

---

## 결정 사항 요약

| 항목 | 결정 |
|------|------|
| 코드 배치 | `~/.youtube-pipeline/` (설정+코드+DB 모두) |
| 아키텍처 | 모놀리식 스크립트 + db_helper.py 공통 모듈 |
| Bot 실행 | launchd 데몬 (상시 실행, 자동 재시작) |
| Processor 실행 | launchd 30분 주기 (슬립 해제 시 밀린 작업 실행) |
| Notion 저장 | Claude CLI에 완전 위임 (프로젝트 인스트럭션 기반) |
| 디스코드 알림 | MVP에 포함 (URL 감지 리액션 + 처리 완료 알림) |

---

## 1. 파일 구조

```
~/.youtube-pipeline/
├── config.yaml              # 설정 (토큰, 채널ID, DB경로 등)
├── queue.db                 # SQLite 큐 DB
├── db_helper.py             # DB 접근 공통 모듈
├── discord_bot.py           # Discord Bot (launchd 데몬)
├── process_queue.py         # Queue Processor (launchd 30분 주기)
├── process_queue.sh         # Processor 실행 래퍼 셸 스크립트
├── extract_transcript.py    # 자막 추출 모듈
├── setup.sh                 # 초기 설치 & launchd 등록
├── temp/                    # 임시 자막 파일 + 알림 결과 파일
└── logs/
    ├── discord_bot.log
    └── processor.log
```

요구사항 대비 변경: `db_helper.py` 추가 (DB 접근 중복 제거)

---

## 2. 데이터 흐름

```
Discord 메시지 → discord_bot.py → db_helper.py → queue.db
                                                      ↓
launchd 30분 주기 → process_queue.sh → process_queue.py
                                            ↓
                                    db_helper.py (pending 조회)
                                            ↓
                                    extract_transcript.py (자막 추출)
                                            ↓
                                    claude CLI --print (정제 + Notion 저장)
                                            ↓
                                    db_helper.py (상태 업데이트)
                                            ↓
                                    temp/notify_{video_id}.json (결과 파일)
                                            ↓
                                    discord_bot.py (폴링 → 디스코드 알림)
```

---

## 3. SQLite Queue DB

```sql
CREATE TABLE queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    youtube_url TEXT NOT NULL,
    video_id TEXT NOT NULL,
    video_title TEXT,
    status TEXT DEFAULT 'pending',   -- pending | processing | completed | failed
    error_message TEXT,
    discord_message_id TEXT,
    discord_user TEXT,
    retry_count INTEGER DEFAULT 0,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    processed_at DATETIME,
    UNIQUE(video_id)
);

CREATE INDEX idx_queue_status ON queue(status);
CREATE INDEX idx_queue_created ON queue(created_at);
```

요구사항 대비 변경: `retry_count` 컬럼 추가 (최대 3회 재시도 추적)

### db_helper.py 함수

| 함수 | 용도 | 사용처 |
|------|------|--------|
| `init_db()` | 테이블/인덱스 생성 | setup.sh, 각 스크립트 시작 시 |
| `enqueue(url, video_id, message_id, user)` | 큐 적재 (중복 시 skip) | discord_bot.py |
| `is_duplicate(video_id)` | 중복 체크 | discord_bot.py |
| `get_pending(limit)` | pending 항목 조회 | process_queue.py |
| `set_processing(id)` | 상태 → processing | process_queue.py |
| `set_completed(id)` | 상태 → completed + processed_at | process_queue.py |
| `set_failed(id, error, max_retries)` | retry_count 증가, 3회 시 failed 고정 | process_queue.py |

### 재시도 로직

- `set_failed()` 호출 시 `retry_count += 1`
- `retry_count < 3`: `status='pending'`으로 복귀 → 다음 주기에 재처리
- `retry_count >= 3`: `status='failed'` 고정 → 수동 확인 필요

---

## 4. Discord Bot (discord_bot.py)

**실행:** launchd 데몬 (RunAtLoad, KeepAlive)

### URL 감지 로직

```
on_message 이벤트
  ├── 채널 ID 필터 (config.yaml의 channel_ids)
  ├── YouTube URL 정규식 매칭
  │     youtube.com/watch?v=
  │     youtu.be/
  │     youtube.com/shorts/
  │     youtube.com/live/
  ├── video_id 추출
  ├── 메시지 내 복수 URL → 각각 처리
  ├── 중복 체크 (db_helper.is_duplicate)
  ├── 큐 적재 (db_helper.enqueue)
  ├── ✅ 리액션 추가
  └── 에러 시 ❌ 리액션 + 로그
```

### 완료 알림 (폴링 방식)

- 60초 주기로 `temp/notify_*.json` 파일 확인
- 파일 존재 시 notification_channel_id로 알림 전송
- 전송 후 파일 삭제

### 로깅

- `RotatingFileHandler`: 5MB x 3 백업

---

## 5. Queue Processor (process_queue.py)

**실행:** launchd 30분 주기, `process_queue.sh` 래퍼 경유

### 처리 흐름

```
시작
  ├── config.yaml 로드
  ├── db_helper.get_pending(limit=5)
  ├── 항목 없으면 즉시 종료
  └── 항목별 순차 처리:
        ├── db_helper.set_processing(id)
        ├── extract_transcript.extract(video_id, languages)
        │     → temp/{video_id}.txt
        ├── 자막 추출 실패 → set_failed() → 다음 항목
        ├── subprocess: claude --project "share contents" --print ...
        ├── 성공 → set_completed() + notify 파일 생성
        ├── 실패 → set_failed(max_retries=3)
        └── temp/{video_id}.txt 삭제
종료
```

### Claude CLI 호출

```bash
claude --project "share contents" --print \
  "다음 YouTube 영상 자막을 정리해서 노션에 저장해줘.
   영상 제목: {video_title}
   영상 URL: {youtube_url}

   [자막 텍스트]
   {transcript_text}"
```

Notion 저장 포맷은 Claude 프로젝트 인스트럭션에 위임.

### 결과 파일

처리 완료 시 `temp/notify_{video_id}.json` 생성:
```json
{"video_id": "xxx", "title": "...", "url": "...", "status": "completed"}
```

---

## 6. launchd 설정

### Discord Bot — `com.youtube-pipeline.discord-bot.plist`

```
위치: ~/Library/LaunchAgents/
RunAtLoad: true
KeepAlive: true
로그: ~/.youtube-pipeline/logs/discord_bot.log
```

### Queue Processor — `com.youtube-pipeline.processor.plist`

```
위치: ~/Library/LaunchAgents/
StartInterval: 1800 (30분)
슬립 해제 시 밀린 작업 자동 실행 (launchd 기본 동작)
로그: ~/.youtube-pipeline/logs/processor.log
```

---

## 7. setup.sh

실행 순서:
1. 디렉토리 생성: `~/.youtube-pipeline/{temp, logs}`
2. Python 패키지 확인: `discord.py`, `youtube-transcript-api`, `pyyaml`
3. SQLite DB 초기화: `init_db()`
4. `config.yaml` 템플릿 생성 (플레이스홀더)
5. 스크립트 실행 권한 설정
6. launchd plist 생성 → `~/Library/LaunchAgents/`
7. launchd 서비스 로드
8. 설정 안내 출력

---

## 8. 설치된 패키지 (확인 완료)

- Python 3.9.6
- discord.py 2.6.4
- youtube-transcript-api 1.2.4
- PyYAML 6.0.3
- Claude CLI 2.1.31





