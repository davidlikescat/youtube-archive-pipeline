# YouTube 자막 자동 수집 & 노션 저장 파이프라인 — 구현 계획

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 디스코드 채널에 YouTube URL을 올리면 자동으로 자막을 추출하고, Claude CLI로 정제한 뒤 노션에 저장하는 로컬 자동화 파이프라인 구축

**Architecture:** 모놀리식 스크립트 구조. Discord Bot(상시 데몬)이 URL을 감지해 SQLite 큐에 적재하고, Queue Processor(30분 주기 launchd)가 자막 추출 → Claude CLI 정제 → Notion 저장을 수행. db_helper.py로 DB 접근 코드를 공유.

**Tech Stack:** Python 3.9+, discord.py, youtube-transcript-api, PyYAML, SQLite, Claude CLI, launchd

**Design Doc:** `docs/plans/2026-02-16-youtube-pipeline-design.md`

---

## Task 1: 디렉토리 구조 & config.yaml 템플릿

**Files:**
- Create: `~/.youtube-pipeline/config.yaml`

**Step 1: 디렉토리 생성**

```bash
mkdir -p ~/.youtube-pipeline/{temp,logs}
```

**Step 2: config.yaml 작성**

```yaml
discord:
  bot_token: "YOUR_BOT_TOKEN"
  channel_ids:
    - "YOUR_CHANNEL_ID"
  notification_channel_id: "YOUR_NOTIFICATION_CHANNEL_ID"

queue:
  db_path: "~/.youtube-pipeline/queue.db"
  max_batch_size: 5
  max_retries: 3

transcript:
  languages: ["ko", "en"]
  include_timestamps: false

claude:
  project_name: "share contents"

logging:
  log_dir: "~/.youtube-pipeline/logs"
  log_level: "INFO"
```

**Step 3: 확인**

```bash
ls -la ~/.youtube-pipeline/
cat ~/.youtube-pipeline/config.yaml
```
Expected: 디렉토리 구조와 config.yaml 확인

**Step 4: Commit**

이 프로젝트는 git repo가 아니므로, 각 task 완료 시 파일 존재/동작 확인으로 대체.

---

## Task 2: db_helper.py — DB 접근 공통 모듈

**Files:**
- Create: `~/.youtube-pipeline/db_helper.py`
- Create: `~/.youtube-pipeline/test_db_helper.py`

**Step 1: 테스트 작성**

```python
# test_db_helper.py
import os
import sqlite3
import tempfile
import unittest

# 테스트용 DB 경로를 임시 디렉토리에 설정
TEST_DB = os.path.join(tempfile.gettempdir(), "test_queue.db")


class TestDbHelper(unittest.TestCase):
    def setUp(self):
        """각 테스트 전에 깨끗한 DB 생성"""
        if os.path.exists(TEST_DB):
            os.remove(TEST_DB)
        import db_helper
        db_helper.DB_PATH = TEST_DB
        db_helper.init_db()

    def tearDown(self):
        if os.path.exists(TEST_DB):
            os.remove(TEST_DB)

    def test_init_db_creates_table(self):
        conn = sqlite3.connect(TEST_DB)
        cursor = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='queue'"
        )
        self.assertIsNotNone(cursor.fetchone())
        conn.close()

    def test_enqueue_inserts_record(self):
        import db_helper
        result = db_helper.enqueue(
            url="https://youtube.com/watch?v=abc123",
            video_id="abc123",
            message_id="msg001",
            user="testuser"
        )
        self.assertTrue(result)
        pending = db_helper.get_pending(limit=5)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["video_id"], "abc123")

    def test_is_duplicate_returns_true_for_existing(self):
        import db_helper
        db_helper.enqueue("https://youtube.com/watch?v=abc123", "abc123", "msg001", "user1")
        self.assertTrue(db_helper.is_duplicate("abc123"))
        self.assertFalse(db_helper.is_duplicate("xyz999"))

    def test_enqueue_skips_duplicate(self):
        import db_helper
        result1 = db_helper.enqueue("https://youtube.com/watch?v=abc123", "abc123", "msg001", "user1")
        result2 = db_helper.enqueue("https://youtube.com/watch?v=abc123", "abc123", "msg002", "user2")
        self.assertTrue(result1)
        self.assertFalse(result2)
        pending = db_helper.get_pending(limit=5)
        self.assertEqual(len(pending), 1)

    def test_set_processing_updates_status(self):
        import db_helper
        db_helper.enqueue("https://youtube.com/watch?v=abc123", "abc123", "msg001", "user1")
        pending = db_helper.get_pending(limit=5)
        db_helper.set_processing(pending[0]["id"])
        # pending으로 다시 조회하면 비어야 함
        self.assertEqual(len(db_helper.get_pending(limit=5)), 0)

    def test_set_completed_updates_status_and_timestamp(self):
        import db_helper
        db_helper.enqueue("https://youtube.com/watch?v=abc123", "abc123", "msg001", "user1")
        pending = db_helper.get_pending(limit=5)
        item_id = pending[0]["id"]
        db_helper.set_processing(item_id)
        db_helper.set_completed(item_id)
        # DB에서 직접 확인
        conn = sqlite3.connect(TEST_DB)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM queue WHERE id=?", (item_id,)).fetchone()
        self.assertEqual(row["status"], "completed")
        self.assertIsNotNone(row["processed_at"])
        conn.close()

    def test_set_failed_increments_retry_and_requeues(self):
        import db_helper
        db_helper.enqueue("https://youtube.com/watch?v=abc123", "abc123", "msg001", "user1")
        pending = db_helper.get_pending(limit=5)
        item_id = pending[0]["id"]
        db_helper.set_processing(item_id)
        db_helper.set_failed(item_id, "some error", max_retries=3)
        # retry_count=1, status='pending'으로 복귀
        conn = sqlite3.connect(TEST_DB)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM queue WHERE id=?", (item_id,)).fetchone()
        self.assertEqual(row["retry_count"], 1)
        self.assertEqual(row["status"], "pending")
        conn.close()

    def test_set_failed_stays_failed_after_max_retries(self):
        import db_helper
        db_helper.enqueue("https://youtube.com/watch?v=abc123", "abc123", "msg001", "user1")
        pending = db_helper.get_pending(limit=5)
        item_id = pending[0]["id"]
        # 3번 실패
        for i in range(3):
            db_helper.set_processing(item_id)
            db_helper.set_failed(item_id, f"error {i+1}", max_retries=3)
        conn = sqlite3.connect(TEST_DB)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM queue WHERE id=?", (item_id,)).fetchone()
        self.assertEqual(row["retry_count"], 3)
        self.assertEqual(row["status"], "failed")
        conn.close()

    def test_get_pending_respects_limit_and_order(self):
        import db_helper
        for i in range(10):
            db_helper.enqueue(f"https://youtube.com/watch?v=vid{i}", f"vid{i}", f"msg{i}", "user")
        pending = db_helper.get_pending(limit=5)
        self.assertEqual(len(pending), 5)
        # created_at 오름차순 확인 (먼저 넣은 것이 먼저)
        self.assertEqual(pending[0]["video_id"], "vid0")
        self.assertEqual(pending[4]["video_id"], "vid4")


if __name__ == "__main__":
    unittest.main()
```

**Step 2: 테스트 실행 — 실패 확인**

```bash
cd ~/.youtube-pipeline && python3 test_db_helper.py
```
Expected: `ModuleNotFoundError: No module named 'db_helper'`

**Step 3: db_helper.py 구현**

```python
# db_helper.py
import os
import sqlite3
from datetime import datetime

DB_PATH = os.path.expanduser("~/.youtube-pipeline/queue.db")


def _get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    conn = _get_conn()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            youtube_url TEXT NOT NULL,
            video_id TEXT NOT NULL,
            video_title TEXT,
            status TEXT DEFAULT 'pending',
            error_message TEXT,
            discord_message_id TEXT,
            discord_user TEXT,
            retry_count INTEGER DEFAULT 0,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            processed_at DATETIME,
            UNIQUE(video_id)
        );
        CREATE INDEX IF NOT EXISTS idx_queue_status ON queue(status);
        CREATE INDEX IF NOT EXISTS idx_queue_created ON queue(created_at);
    """)
    conn.commit()
    conn.close()


def enqueue(url, video_id, message_id, user):
    conn = _get_conn()
    try:
        conn.execute(
            "INSERT INTO queue (youtube_url, video_id, discord_message_id, discord_user) VALUES (?, ?, ?, ?)",
            (url, video_id, message_id, user),
        )
        conn.commit()
        return True
    except sqlite3.IntegrityError:
        return False
    finally:
        conn.close()


def is_duplicate(video_id):
    conn = _get_conn()
    row = conn.execute("SELECT 1 FROM queue WHERE video_id = ?", (video_id,)).fetchone()
    conn.close()
    return row is not None


def get_pending(limit=5):
    conn = _get_conn()
    rows = conn.execute(
        "SELECT * FROM queue WHERE status = 'pending' ORDER BY created_at ASC LIMIT ?",
        (limit,),
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def set_processing(item_id):
    conn = _get_conn()
    conn.execute("UPDATE queue SET status = 'processing' WHERE id = ?", (item_id,))
    conn.commit()
    conn.close()


def set_completed(item_id):
    conn = _get_conn()
    conn.execute(
        "UPDATE queue SET status = 'completed', processed_at = ? WHERE id = ?",
        (datetime.now().isoformat(), item_id),
    )
    conn.commit()
    conn.close()


def set_failed(item_id, error, max_retries=3):
    conn = _get_conn()
    conn.execute(
        "UPDATE queue SET retry_count = retry_count + 1, error_message = ? WHERE id = ?",
        (error, item_id),
    )
    conn.commit()
    row = conn.execute("SELECT retry_count FROM queue WHERE id = ?", (item_id,)).fetchone()
    if row and row["retry_count"] >= max_retries:
        conn.execute("UPDATE queue SET status = 'failed' WHERE id = ?", (item_id,))
    else:
        conn.execute("UPDATE queue SET status = 'pending' WHERE id = ?", (item_id,))
    conn.commit()
    conn.close()
```

**Step 4: 테스트 실행 — 통과 확인**

```bash
cd ~/.youtube-pipeline && python3 test_db_helper.py -v
```
Expected: 모든 테스트 PASS

---

## Task 3: extract_transcript.py — 자막 추출 모듈

**Files:**
- Create: `~/.youtube-pipeline/extract_transcript.py`
- Create: `~/.youtube-pipeline/test_extract_transcript.py`

**Step 1: 테스트 작성**

```python
# test_extract_transcript.py
import os
import tempfile
import unittest
from unittest.mock import patch, MagicMock

TEMP_DIR = os.path.join(tempfile.gettempdir(), "yt_test_temp")


class TestExtractTranscript(unittest.TestCase):
    def setUp(self):
        os.makedirs(TEMP_DIR, exist_ok=True)

    def tearDown(self):
        import shutil
        if os.path.exists(TEMP_DIR):
            shutil.rmtree(TEMP_DIR)

    @patch("extract_transcript.YouTubeTranscriptApi")
    def test_extract_korean_transcript(self, mock_api):
        mock_api.get_transcript.return_value = [
            {"text": "안녕하세요", "start": 0.0, "duration": 2.0},
            {"text": "오늘 주제는", "start": 2.0, "duration": 1.5},
        ]
        import extract_transcript
        result = extract_transcript.extract(
            video_id="test123",
            languages=["ko", "en"],
            temp_dir=TEMP_DIR,
        )
        self.assertTrue(result["success"])
        self.assertIn("안녕하세요", result["text"])
        self.assertIn("오늘 주제는", result["text"])
        self.assertTrue(os.path.exists(result["file_path"]))

    @patch("extract_transcript.YouTubeTranscriptApi")
    def test_extract_falls_back_to_english(self, mock_api):
        mock_api.get_transcript.side_effect = [Exception("No ko"), None]
        mock_api.get_transcript.side_effect = None
        # ko 실패 → en 성공 시뮬레이션
        call_count = 0
        def side_effect(video_id, languages=None):
            nonlocal call_count
            call_count += 1
            if call_count == 1:  # ko 시도
                raise Exception("No transcript in ko")
            return [{"text": "Hello", "start": 0.0, "duration": 1.0}]
        mock_api.get_transcript.side_effect = side_effect

        import extract_transcript
        result = extract_transcript.extract(
            video_id="test456",
            languages=["ko", "en"],
            temp_dir=TEMP_DIR,
        )
        self.assertTrue(result["success"])
        self.assertIn("Hello", result["text"])

    @patch("extract_transcript.YouTubeTranscriptApi")
    def test_extract_failure_returns_error(self, mock_api):
        mock_api.get_transcript.side_effect = Exception("No transcript available")
        mock_api.list_transcripts.side_effect = Exception("No transcripts")

        import extract_transcript
        result = extract_transcript.extract(
            video_id="no_subs",
            languages=["ko", "en"],
            temp_dir=TEMP_DIR,
        )
        self.assertFalse(result["success"])
        self.assertIn("error", result)


if __name__ == "__main__":
    unittest.main()
```

**Step 2: 테스트 실행 — 실패 확인**

```bash
cd ~/.youtube-pipeline && python3 test_extract_transcript.py
```
Expected: `ModuleNotFoundError: No module named 'extract_transcript'`

**Step 3: extract_transcript.py 구현**

```python
# extract_transcript.py
import os
from youtube_transcript_api import YouTubeTranscriptApi


def extract(video_id, languages=None, temp_dir=None):
    if languages is None:
        languages = ["ko", "en"]
    if temp_dir is None:
        temp_dir = os.path.expanduser("~/.youtube-pipeline/temp")

    os.makedirs(temp_dir, exist_ok=True)

    transcript = None

    # 언어별 순차 시도
    for lang in languages:
        try:
            transcript = YouTubeTranscriptApi.get_transcript(video_id, languages=[lang])
            break
        except Exception:
            continue

    # 모든 지정 언어 실패 시 → 사용 가능한 첫 번째 자막
    if transcript is None:
        try:
            transcript_list = YouTubeTranscriptApi.list_transcripts(video_id)
            first = next(iter(transcript_list))
            transcript = first.fetch()
        except Exception as e:
            return {"success": False, "error": str(e)}

    # 텍스트 조합 (타임스탬프 없이)
    text = "\n".join(entry["text"] for entry in transcript)

    # 파일 저장
    file_path = os.path.join(temp_dir, f"{video_id}.txt")
    with open(file_path, "w", encoding="utf-8") as f:
        f.write(text)

    return {"success": True, "text": text, "file_path": file_path}
```

**Step 4: 테스트 실행 — 통과 확인**

```bash
cd ~/.youtube-pipeline && python3 test_extract_transcript.py -v
```
Expected: 모든 테스트 PASS

---

## Task 4: discord_bot.py — Discord Bot

**Files:**
- Create: `~/.youtube-pipeline/discord_bot.py`

**Step 1: discord_bot.py 구현**

```python
# discord_bot.py
import asyncio
import glob
import json
import logging
import os
import re
import sys

import discord
import yaml

import db_helper

# 설정 로드
CONFIG_PATH = os.path.expanduser("~/.youtube-pipeline/config.yaml")

with open(CONFIG_PATH, "r") as f:
    config = yaml.safe_load(f)

# 로깅 설정
log_dir = os.path.expanduser(config["logging"]["log_dir"])
os.makedirs(log_dir, exist_ok=True)

logging.basicConfig(
    level=getattr(logging, config["logging"]["log_level"]),
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.handlers.RotatingFileHandler(
            os.path.join(log_dir, "discord_bot.log"),
            maxBytes=5 * 1024 * 1024,
            backupCount=3,
        ),
        logging.StreamHandler(),
    ],
)
# handlers import 필요
import logging.handlers
# 로깅 재설정 (handlers import 후)
logger = logging.getLogger("discord_bot")
logger.setLevel(getattr(logging, config["logging"]["log_level"]))
file_handler = logging.handlers.RotatingFileHandler(
    os.path.join(log_dir, "discord_bot.log"),
    maxBytes=5 * 1024 * 1024,
    backupCount=3,
)
file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logger.addHandler(file_handler)

# YouTube URL 정규식
YOUTUBE_PATTERN = re.compile(
    r'(?:https?://)?(?:www\.)?(?:'
    r'youtube\.com/watch\?[^\s]*v=([a-zA-Z0-9_-]{11})'
    r'|youtu\.be/([a-zA-Z0-9_-]{11})'
    r'|youtube\.com/shorts/([a-zA-Z0-9_-]{11})'
    r'|youtube\.com/live/([a-zA-Z0-9_-]{11})'
    r')'
)

CHANNEL_IDS = [int(cid) for cid in config["discord"]["channel_ids"]]
NOTIFICATION_CHANNEL_ID = int(config["discord"].get("notification_channel_id", 0))
TEMP_DIR = os.path.expanduser("~/.youtube-pipeline/temp")

# DB 초기화
db_helper.init_db()

# Discord Client
intents = discord.Intents.default()
intents.message_content = True
client = discord.Client(intents=intents)


def extract_video_ids(text):
    """텍스트에서 YouTube video_id들을 추출"""
    matches = YOUTUBE_PATTERN.findall(text)
    video_ids = []
    for match in matches:
        # 정규식 그룹 중 비어있지 않은 것이 video_id
        vid = next((g for g in match if g), None)
        if vid:
            video_ids.append(vid)
    return video_ids


def reconstruct_url(video_id):
    return f"https://www.youtube.com/watch?v={video_id}"


@client.event
async def on_ready():
    logger.info(f"Bot logged in as {client.user}")


@client.event
async def on_message(message):
    # 봇 자신의 메시지 무시
    if message.author == client.user:
        return
    # 지정 채널만
    if message.channel.id not in CHANNEL_IDS:
        return

    video_ids = extract_video_ids(message.content)
    if not video_ids:
        return

    enqueued = 0
    skipped = 0

    for vid in video_ids:
        if db_helper.is_duplicate(vid):
            skipped += 1
            continue

        url = reconstruct_url(vid)
        success = db_helper.enqueue(
            url=url,
            video_id=vid,
            message_id=str(message.id),
            user=str(message.author),
        )
        if success:
            enqueued += 1
            logger.info(f"Enqueued: {vid} from {message.author}")
        else:
            skipped += 1

    try:
        if enqueued > 0:
            await message.add_reaction("✅")
        elif skipped > 0:
            await message.add_reaction("⏭️")  # 이미 처리됨 표시
    except Exception as e:
        logger.error(f"Failed to add reaction: {e}")


async def check_notifications():
    """60초마다 완료 알림 파일 확인 → 디스코드 알림 전송"""
    await client.wait_until_ready()

    if not NOTIFICATION_CHANNEL_ID:
        return

    channel = client.get_channel(NOTIFICATION_CHANNEL_ID)
    if not channel:
        logger.warning(f"Notification channel {NOTIFICATION_CHANNEL_ID} not found")
        return

    while not client.is_closed():
        try:
            pattern = os.path.join(TEMP_DIR, "notify_*.json")
            for filepath in glob.glob(pattern):
                with open(filepath, "r") as f:
                    data = json.load(f)
                status = data.get("status", "unknown")
                title = data.get("title", "Unknown")
                url = data.get("url", "")

                if status == "completed":
                    msg = f"✅ **처리 완료:** [{title}]({url})\n노션에 저장되었습니다."
                else:
                    msg = f"❌ **처리 실패:** [{title}]({url})"

                await channel.send(msg)
                os.remove(filepath)
                logger.info(f"Notification sent for {data.get('video_id')}")
        except Exception as e:
            logger.error(f"Notification check error: {e}")

        await asyncio.sleep(60)


@client.event
async def on_ready():
    logger.info(f"Bot logged in as {client.user}")
    client.loop.create_task(check_notifications())


if __name__ == "__main__":
    token = config["discord"]["bot_token"]
    if token == "YOUR_BOT_TOKEN":
        print("ERROR: config.yaml에서 bot_token을 설정하세요.")
        sys.exit(1)
    client.run(token)
```

**Step 2: 수동 테스트 (config.yaml 설정 후)**

```bash
cd ~/.youtube-pipeline && python3 discord_bot.py
```
Expected: `Bot logged in as <봇이름>` 로그 출력

**Step 3: 디스코드에 YouTube URL 전송 테스트**

디스코드 채널에 `https://www.youtube.com/watch?v=dQw4w9WgXcQ` 전송
Expected: ✅ 리액션 + `queue.db`에 pending 항목 확인

```bash
sqlite3 ~/.youtube-pipeline/queue.db "SELECT * FROM queue;"
```

---

## Task 5: process_queue.py — Queue Processor

**Files:**
- Create: `~/.youtube-pipeline/process_queue.py`

**Step 1: process_queue.py 구현**

```python
# process_queue.py
import json
import logging
import logging.handlers
import os
import subprocess
import sys

import yaml

import db_helper
import extract_transcript

# 설정 로드
CONFIG_PATH = os.path.expanduser("~/.youtube-pipeline/config.yaml")

with open(CONFIG_PATH, "r") as f:
    config = yaml.safe_load(f)

# 로깅 설정
log_dir = os.path.expanduser(config["logging"]["log_dir"])
os.makedirs(log_dir, exist_ok=True)

logger = logging.getLogger("processor")
logger.setLevel(getattr(logging, config["logging"]["log_level"]))
file_handler = logging.handlers.RotatingFileHandler(
    os.path.join(log_dir, "processor.log"),
    maxBytes=5 * 1024 * 1024,
    backupCount=3,
)
file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logger.addHandler(file_handler)
logger.addHandler(logging.StreamHandler())

# DB 초기화
db_helper.init_db()

TEMP_DIR = os.path.expanduser("~/.youtube-pipeline/temp")
MAX_BATCH = config["queue"]["max_batch_size"]
MAX_RETRIES = config["queue"]["max_retries"]
LANGUAGES = config["transcript"]["languages"]
CLAUDE_PROJECT = config["claude"]["project_name"]


def process_item(item):
    """단일 큐 항목 처리: 자막 추출 → Claude CLI → 결과 저장"""
    item_id = item["id"]
    video_id = item["video_id"]
    url = item["youtube_url"]

    logger.info(f"Processing: {video_id} ({url})")

    # Step 1: 자막 추출
    result = extract_transcript.extract(
        video_id=video_id,
        languages=LANGUAGES,
        temp_dir=TEMP_DIR,
    )

    if not result["success"]:
        logger.error(f"Transcript extraction failed for {video_id}: {result['error']}")
        db_helper.set_failed(item_id, result["error"], max_retries=MAX_RETRIES)
        return False

    transcript_text = result["text"]
    file_path = result["file_path"]

    # Step 2: Claude CLI 호출
    prompt = (
        f"다음 YouTube 영상 자막을 정리해서 노션에 저장해줘.\n"
        f"영상 제목: {video_id}\n"
        f"영상 URL: {url}\n\n"
        f"[자막 텍스트]\n{transcript_text}"
    )

    try:
        proc = subprocess.run(
            ["claude", "--project", CLAUDE_PROJECT, "--print", prompt],
            capture_output=True,
            text=True,
            timeout=300,  # 5분 타임아웃
        )

        if proc.returncode != 0:
            error_msg = proc.stderr or f"Claude CLI exit code: {proc.returncode}"
            logger.error(f"Claude CLI failed for {video_id}: {error_msg}")
            db_helper.set_failed(item_id, error_msg, max_retries=MAX_RETRIES)
            return False

        logger.info(f"Claude CLI success for {video_id}")

    except subprocess.TimeoutExpired:
        logger.error(f"Claude CLI timeout for {video_id}")
        db_helper.set_failed(item_id, "Claude CLI timeout (300s)", max_retries=MAX_RETRIES)
        return False
    except Exception as e:
        logger.error(f"Claude CLI error for {video_id}: {e}")
        db_helper.set_failed(item_id, str(e), max_retries=MAX_RETRIES)
        return False

    # Step 3: 완료 처리
    db_helper.set_completed(item_id)

    # 알림 파일 생성
    notify_path = os.path.join(TEMP_DIR, f"notify_{video_id}.json")
    with open(notify_path, "w") as f:
        json.dump({
            "video_id": video_id,
            "title": item.get("video_title", video_id),
            "url": url,
            "status": "completed",
        }, f)

    # temp 자막 파일 삭제
    if os.path.exists(file_path):
        os.remove(file_path)

    logger.info(f"Completed: {video_id}")
    return True


def main():
    pending = db_helper.get_pending(limit=MAX_BATCH)

    if not pending:
        logger.info("No pending items. Exiting.")
        return

    logger.info(f"Processing {len(pending)} items")

    completed = 0
    failed = 0

    for item in pending:
        db_helper.set_processing(item["id"])
        if process_item(item):
            completed += 1
        else:
            failed += 1

    logger.info(f"Done. Completed: {completed}, Failed: {failed}")


if __name__ == "__main__":
    main()
```

**Step 2: 수동 테스트**

큐에 테스트 항목이 있는 상태에서:
```bash
cd ~/.youtube-pipeline && python3 process_queue.py
```
Expected: 자막 추출 → Claude CLI 호출 → 노션 저장 → completed 상태

---

## Task 6: process_queue.sh — 셸 래퍼

**Files:**
- Create: `~/.youtube-pipeline/process_queue.sh`

**Step 1: 작성**

```bash
#!/bin/bash
cd ~/.youtube-pipeline || exit 1
python3 process_queue.py >> logs/processor.log 2>&1
```

**Step 2: 실행 권한**

```bash
chmod +x ~/.youtube-pipeline/process_queue.sh
```

**Step 3: 테스트**

```bash
~/.youtube-pipeline/process_queue.sh
cat ~/.youtube-pipeline/logs/processor.log
```

---

## Task 7: setup.sh — 설치 스크립트

**Files:**
- Create: `~/.youtube-pipeline/setup.sh`

**Step 1: 작성**

```bash
#!/bin/bash
set -e

PIPELINE_DIR="$HOME/.youtube-pipeline"
LAUNCH_AGENTS="$HOME/Library/LaunchAgents"

echo "=== YouTube Pipeline Setup ==="

# 1. 디렉토리 생성
echo "[1/7] Creating directories..."
mkdir -p "$PIPELINE_DIR"/{temp,logs}

# 2. Python 패키지 확인
echo "[2/7] Checking Python packages..."
python3 -c "import discord; import youtube_transcript_api; import yaml" 2>/dev/null || {
    echo "Installing required packages..."
    pip3 install discord.py youtube-transcript-api pyyaml
}
echo "  All packages OK"

# 3. config.yaml 생성 (없는 경우만)
echo "[3/7] Setting up config..."
if [ ! -f "$PIPELINE_DIR/config.yaml" ]; then
    cat > "$PIPELINE_DIR/config.yaml" << 'YAML'
discord:
  bot_token: "YOUR_BOT_TOKEN"
  channel_ids:
    - "YOUR_CHANNEL_ID"
  notification_channel_id: "YOUR_NOTIFICATION_CHANNEL_ID"

queue:
  db_path: "~/.youtube-pipeline/queue.db"
  max_batch_size: 5
  max_retries: 3

transcript:
  languages: ["ko", "en"]
  include_timestamps: false

claude:
  project_name: "share contents"

logging:
  log_dir: "~/.youtube-pipeline/logs"
  log_level: "INFO"
YAML
    echo "  config.yaml created (edit with your tokens!)"
else
    echo "  config.yaml already exists, skipping"
fi

# 4. SQLite DB 초기화
echo "[4/7] Initializing database..."
cd "$PIPELINE_DIR"
python3 -c "import db_helper; db_helper.init_db()"
echo "  queue.db initialized"

# 5. 실행 권한
echo "[5/7] Setting permissions..."
chmod +x "$PIPELINE_DIR/process_queue.sh"

# 6. launchd plist — Discord Bot
echo "[6/7] Creating launchd services..."
mkdir -p "$LAUNCH_AGENTS"

cat > "$LAUNCH_AGENTS/com.youtube-pipeline.discord-bot.plist" << PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.youtube-pipeline.discord-bot</string>
    <key>ProgramArguments</key>
    <array>
        <string>/usr/bin/python3</string>
        <string>${PIPELINE_DIR}/discord_bot.py</string>
    </array>
    <key>WorkingDirectory</key>
    <string>${PIPELINE_DIR}</string>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>${PIPELINE_DIR}/logs/discord_bot.log</string>
    <key>StandardErrorPath</key>
    <string>${PIPELINE_DIR}/logs/discord_bot.log</string>
</dict>
</plist>
PLIST

# 7. launchd plist — Queue Processor
cat > "$LAUNCH_AGENTS/com.youtube-pipeline.processor.plist" << PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.youtube-pipeline.processor</string>
    <key>ProgramArguments</key>
    <array>
        <string>${PIPELINE_DIR}/process_queue.sh</string>
    </array>
    <key>WorkingDirectory</key>
    <string>${PIPELINE_DIR}</string>
    <key>StartInterval</key>
    <integer>1800</integer>
    <key>StandardOutPath</key>
    <string>${PIPELINE_DIR}/logs/processor.log</string>
    <key>StandardErrorPath</key>
    <string>${PIPELINE_DIR}/logs/processor.log</string>
</dict>
</plist>
PLIST

echo "[7/7] Done!"
echo ""
echo "=== Next Steps ==="
echo "1. Edit config:  nano $PIPELINE_DIR/config.yaml"
echo "   - Set bot_token, channel_ids, notification_channel_id"
echo ""
echo "2. Start services:"
echo "   launchctl load $LAUNCH_AGENTS/com.youtube-pipeline.discord-bot.plist"
echo "   launchctl load $LAUNCH_AGENTS/com.youtube-pipeline.processor.plist"
echo ""
echo "3. Check logs:"
echo "   tail -f $PIPELINE_DIR/logs/discord_bot.log"
echo "   tail -f $PIPELINE_DIR/logs/processor.log"
echo ""
echo "4. Stop services:"
echo "   launchctl unload $LAUNCH_AGENTS/com.youtube-pipeline.discord-bot.plist"
echo "   launchctl unload $LAUNCH_AGENTS/com.youtube-pipeline.processor.plist"
```

**Step 2: 실행 권한 & 테스트**

```bash
chmod +x ~/.youtube-pipeline/setup.sh
~/.youtube-pipeline/setup.sh
```

---

## Task 8: 통합 테스트

**Step 1: config.yaml에 실제 토큰/채널ID 설정**

```bash
nano ~/.youtube-pipeline/config.yaml
```

**Step 2: Discord Bot 단독 실행 테스트**

```bash
cd ~/.youtube-pipeline && python3 discord_bot.py
```
- 디스코드에 YouTube URL 전송 → ✅ 리액션 확인
- `sqlite3 queue.db "SELECT * FROM queue;"` → pending 확인

**Step 3: Queue Processor 수동 실행**

```bash
cd ~/.youtube-pipeline && python3 process_queue.py
```
- 로그에서 자막 추출/Claude CLI 호출 확인
- Notion에 저장 확인
- `sqlite3 queue.db "SELECT * FROM queue;"` → completed 확인

**Step 4: 중복 URL 테스트**

- 동일 URL 재전송 → ⏭️ 리액션 (큐에 중복 적재 안됨)

**Step 5: launchd 서비스 등록 & 자동 실행 확인**

```bash
launchctl load ~/Library/LaunchAgents/com.youtube-pipeline.discord-bot.plist
launchctl load ~/Library/LaunchAgents/com.youtube-pipeline.processor.plist
```
- 30분 후 자동 처리 확인

---

## 실행 순서 요약

| Task | 파일 | 의존성 |
|------|------|--------|
| 1 | 디렉토리 + config.yaml | 없음 |
| 2 | db_helper.py + 테스트 | Task 1 |
| 3 | extract_transcript.py + 테스트 | Task 1 |
| 4 | discord_bot.py | Task 2 |
| 5 | process_queue.py | Task 2, 3 |
| 6 | process_queue.sh | Task 5 |
| 7 | setup.sh | Task 1-6 |
| 8 | 통합 테스트 | Task 1-7 |

Task 2와 3은 독립적이므로 병렬 실행 가능.
