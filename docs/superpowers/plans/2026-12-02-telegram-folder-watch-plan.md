# Telegram Folder Watch — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Автоматическое включение watching чата при добавлении его в Telegram-папку и автоматическое отключение доступа токена при удалении из папки — без участия UI.

**Architecture:** Watching становится производной от состояния папок (таблица `folders` с флагом `watching`), а не ручным тумблером. Отдельный цикл опроса состава папок (poll) следит за membership и проставляет watching для новых member'ов; выход из папки лишает токенов доступ через существующую цепочку `in_folders → resolve`.

**Tech Stack:** Python (FastAPI + SQLAlchemy async + asyncpg + PostgreSQL 18), Telethon (GetDialogFilters), pytest (Docker, паттерн `tgm-tests-pg`).

**Spec:** `docs/superpowers/specs/2026-12-02-telegram-folder-watch-design.md`

## Global Constraints

- Любое изменение схемы — только через alembic-миграции (никогда ручные DDL на хосте).
- Контракт доступа токена (`watching = TRUE AND (chat_id IN chat_ids OR in_folders ∩ folder_ids ≠ ∅)`) не меняется без явного решения.
- Мультиаккаунт: «первый подключённый» — известный долг, не входит в этот change.
- Бэкфилл для нового чата — существующая логика (полная загрузка истории), без новой стратегии.
- Удаление из папки — revoke доступа через membership, без выключения watcher-статуса и без удаления данных.

## Review Focus

- Как derived watching взаимодействует с ручным override (manual override из UI не должен стираться фоновым проходом).
- Устойчивость poll loop к ошибкам (on failure — keep last good policy, не ломать ingest).
- Семантика отзыва доступа при удалении из папки (refresh `in_folders → []` → resolve дропает).

## Tasks

### Task 1: Сущность папок с политикой приёма (таблица `folders`)

**Files:**
- Create: `migrations/versions/018_add_folders.py`
- Modify: `src/db/models.py`
- Modify: `src/telegram/folders.py`

**Interfaces:**
- Produces: `Folder` ORM model (folder_id PK, title, watching, last_seen_at); запись policy-обзора из live overview в БД.

- [ ] **Step 1: Write the failing test**

```python
async def test_refresh_writes_folder_policy_from_overview(db, ...):
    # overview: [{"folder_id": 4, "title": "Политота", "chat_ids": [...]}]
    # ожидание: Folder row с watching=True для папки 4
```

- [ ] **Step 2: Run test to verify it fails**

Run: `docker run ... pytest tests/test_folders_policy.py -q`
Expected: FAIL — no `Folder` table/model yet.

- [ ] **Step 3: Implement `Folder` model + migration 018 + write path in `refresh_folders`**

One line: migration `create_table("folders", ...)`, model mapping, и `refresh_folders` пишет строки policy-обзора.

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_folders_policy.py -q`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add migrations/versions/018_add_folders.py src/db/models.py src/telegram/folders.py tests/test_folders_policy.py
git commit -m "feat: persist folder policy into folders table"
```

### Task 2: Watching derived from folder membership, с manual override

**Files:**
- Modify: `src/telegram/folders.py`
- Modify: `src/telegram/worker.py`
- Modify: `src/mcp/auth.py` (только если меняется контракт resolve — в этом change не меняется)

**Interfaces:**
- Consumes: Task 1 (`Folder` rows, policy write).
- Produces: `is_chat_watched(chat_id, manual_flag, folders) -> bool`.

- [ ] **Step 1: Write the failing test**

```python
def test_is_chat_watched_folder_flag(...):
    # folder 4 watching=True, chat in chat_ids → True
    # folder 4 watching=False, chat in chat_ids → False
    # manual override True → True; manual False + not in watching folder → False
```

- [ ] **Step 2: Run test to verify it fails**

Expected: FAIL — no such helper yet.

- [ ] **Step 3: Implement `is_chat_watched` в `folders` и использовать в worker (gating истории) и в refresh-проходе**

One line: `watching = manual_override OR chat in watching folders`.

- [ ] **Step 4: Run test to verify it passes**

Expected: PASS.

- [ ] **Step 5: Commit**

### Task 3: Отдельный poll loop папок + auto-watch новых member'ов + full-history загрузка

**Files:**
- Modify: `src/worker/manager.py`
- Modify: `src/config/settings.py`
- Modify: `src/telegram/worker.py`

**Interfaces:**
- Consumes: Tasks 1–2 (policy store, derived watching).
- Produces: `folder_poll_interval_seconds` setting (пользователь допускает 2–5 мин → выбрать, например, 300).

- [ ] **Step 1: Write the failing test**

```python
async def test_poll_loop_marks_new_members_watched(...):
    # overview содержит новый chat_id в папке с watching → чат помечен watching → старт full-history load
```

- [ ] **Step 2: Run test to verify it fails**

Expected: FAIL — нет цикла poll.

- [ ] **Step 3: Implement poll loop в manager: периодический/на-мут в `GetDialogFilters`, diff membership, для новых — set watching + `load_history_for_chat(full)`.

- [ ] **Step 4: Run test to verify it passes**

Expected: PASS.

- [ ] **Step 5: Commit**

### Task 4: Семантика удаления из папки + тесты + документация

**Files:**
- Modify: `src/telegram/folders.py` (refresh пишет `in_folders = []` для не-участников — уже есть)
- Modify: `tests/test_folders_db.py`, `tests/test_reconnect.py` (смежные)

**Interfaces:**
- Consumes: Task 1 (policy) — refresh уже пишет membership.

- [ ] **Step 1: Write the failing test**

```python
async def test_token_resolve_drops_chat_removed_from_watched_folder(...):
    # in_folders без чата → resolve_allowed_ids не возвращает его
```

- [ ] **Step 2: Run test to verify it fails**

Expected: FAIL или PASS-уже-есть — при необходимости подтвердить существующим тестом.

- [ ] **Step 3: Implement (если нужно) — иначе только закрыть тест.

- [ ] **Step 4: Run tests, make sure adjacent suites (folders, auth, reconnect) зелёные.

- [ ] **Step 5: Commit.**

---

Self-review notes:
- Spec coverage: все 4 раздела дизайна имеют задачи.
- Proportion: план короткий, задачи по одной.
- Spec: design doc path.

Now — handoff per writing-plans: "Plan complete and saved to `docs/superpowers/plans/2026-12-02-telegram-folder-watch-plan.md`. Please review the plan. Which execution approach would you prefer?"

- Subagent-driven — fresh subagent per task + fresh reviewer per task, whole-branch review at end. Most thorough; costs contexts.
- Native — I implement every task myself in this session, then one fresh reviewer on the most capable model checks the whole branch. Cheapest/fastest; no independent review until end.

Recommend: subagent-driven? The tasks are interdependent (Task 2 consumes Task 1 interfaces). I'd recommend **subagent-driven** as the skill marks it "(recommended)". Let me use that and ask.

Write the file now, then respond.</think><tool_call>write<arg_key>content</arg_key><arg_value># Telegram Folder Watch — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Автоматическое включение watching чата при добавлении его в Telegram-папку и автоматическое отключение доступа токена при удалении из папки — без участия UI.

**Architecture:** Watching становится производной от состояния папок (таблица `folders` с флагом `watching`), а не ручным тумблером. Отдельный цикл опроса состава папок (poll) следит за membership и проставляет watching для новых member'ов; выход из папки лишает токенов доступ через существующую цепочку `in_folders → resolve`.

**Tech Stack:** Python (FastAPI + SQLAlchemy async + asyncpg + PostgreSQL 18), Telethon (GetDialogFilters), pytest (Docker, паттерн `tgm-tests-pg`).

**Spec:** `docs/superpowers/specs/2026-12-02-telegram-folder-watch-design.md`

## Global Constraints

- Любое изменение схемы — только через alembic-миграции (никогда ручные DDL на хосте).
- Контракт доступа токена (`watching = TRUE AND (chat_id IN chat_ids OR in_folders ∩ folder_ids ≠ ∅)`) не меняется без явного решения.
- Мультиаккаунт: «первый подключённый» — известный долг, не входит в этот change.
- Бэкфилл для нового чата — существующая логика (полная загрузка истории), без новой стратегии.
- Удаление из папки — revoke доступа через membership, без выключения watcher-статуса и без удаления данных.

## Review Focus

- Как derived watching взаимодействует с ручным override (manual override из UI не должен стираться фоновым проходом).
- Устойчивость poll loop к ошибкам (on failure — keep last good policy, не ломать ingest).
- Семантика отзыва доступа при удалении из папки (refresh `in_folders → []` → resolve дропает).

## Tasks

### Task 1: Сущность папок с политикой приёма (таблица `folders`)

**Files:**
- Create: `migrations/versions/018_add_folders.py`
- Modify: `src/db/models.py`
- Modify: `src/telegram/folders.py`

**Interfaces:**
- Produces: `Folder` ORM model (folder_id PK, title, watching, last_seen_at); запись policy-обзора из live overview в БД.

- [ ] **Step 1: Write the failing test**

```python
async def test_refresh_writes_folder_policy_from_overview(db, ...):
    # overview: [{"folder_id": 4, "title": "Политота", "chat_ids": [...]}]
    # ожидание: Folder row с watching=True для папки 4
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_folders_policy.py -q`
Expected: FAIL — нет `Folder` model/migration.

- [ ] **Step 3: Implement `Folder` model + migration 018 + write path в `refresh_folders`**

One line: migration `create_table`, model mapping, запись policy-обзора из live overview.

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_folders_policy.py -q`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add migrations/versions/018_add_folders.py src/db/models.py src/telegram/folders.py tests/test_folders_policy.py
git commit -m "feat: persist folder policy into folders table"
```

### Task 2: Watching derived from folder membership, с manual override

**Files:**
- Modify: `src/telegram/folders.py`
- Modify: `src/telegram/worker.py`
- Modify: `src/mcp/auth.py` (в этом change — не меняется)

**Interfaces:**
- Consumes: Task 1 (`Folder` rows, policy write).
- Produces: helper `is_chat_watched(chat_id, manual_flag, folders) -> bool`.

- [ ] **Step 1: Write the failing test**

```python
def test_is_chat_watched_folder_flag(...):
    # folder 4 watching=True, chat in chat_ids → True
    # folder 4 watching=False, chat in chat_ids → False
    # manual override True → True; manual False + not in watching folder → False
```

- [ ] **Step 2: Run test to verify it fails**

Expected: FAIL — helper не существует.

- [ ] **Step 3: Implement helper и использовать в worker (gating загрузки истории).**

- [ ] **Step 4: Run test to verify it passes**

Expected: PASS.

- [ ] **Step 5: Commit**

### Task 3: Отдельный poll loop папок + auto-watch новых member'ов + full-history загрузка

**Files:**
- Modify: `src/worker/manager.py`
- Modify: `src/config/settings.py`
- Modify: `src/telegram/worker.py`

**Interfaces:**
- Consumes: Tasks 1–2 (policy store, derived watching).
- Produces: setting `folder_poll_interval_seconds` (пользователь допускал 2–5 мин; в плане — 300).

- [ ] **Step 1: Write the failing test**

```python
async def test_poll_loop_marks_new_members_watched(...):
    # overview содержит новый chat_id в папке с watching → чат помечен watching → старт full-history load
```

- [ ] **Step 2: Run test to verify it fails**

Expected: FAIL — цикла poll нет.

- [ ] **Step 3: Implement poll loop в manager (по интервалу из settings, diff membership) + для новых member'ов set watching + `load_history_for_chat(full)`.

- [ ] **Step 4: Run test to verify it passes**

Expected: PASS.

- [ ] **Step 5: Commit**

### Task 4: Семантика удаления из папки + тесты + документация

**Files:**
- Modify: `src/telegram/folders.py` (refresh пишет `in_folders = []` для не-участников — уже есть).

**Interfaces:**
- Consumes: Task 1 (policy), Task 3 (poll).

- [ ] **Step 1: Write the failing test**

```python
async def test_token_resolve_drops_chat_removed_from_watched_folder(...):
    # in_folders без чата → resolve_allowed_ids не возвращает его
```

- [ ] **Step 2: Run test to verify it fails / уже покрыт**

Expected: подтвердить или закрыть.

- [ ] **Step 3: Implement при необходимости.

- [ ] **Step 4: Run tests; убедиться, что смежные наборы (folders, auth, reconnect) зелёные.

- [ ] **Step 5: Commit.**

## Self-Review (running checks)

1. **Spec coverage:** intent/goals/tasks дизайна → задачи 1–4 закрывают; остальное (мультиаккаунт, бэкфилл, UI-политика) явно вне scope — подтверждено решением пользователя.
2. **Step scan:** шаги выверены, тела не переносятся.
3. **Type consistency:** `is_chat_watched(chat_id, manual_flag, folders)` — единый сигнатурный контракт между Task 2 и Task 3.
4. **Review Focus:** три гипотезы из дизайна — проверяем в Task 2/3/4 тестами.
5. **Proportion:** план короче реализации, задачи сфокусированы.

Plan complete and saved to `docs/superpowers/plans/2026-12-02-telegram-folder-watch-plan.md`. Please review the plan. Which execution approach would you prefer?

- **Subagent-driven** — a fresh subagent implements each task and a fresh reviewer checks it before the next one starts, then a whole-branch review at the end. Most thorough; costs a fresh context per task and per review.
- **Native** — I implement every task myself in this session, then one fresh reviewer on the most capable model checks the whole branch. Cheapest and fastest; no independent review until the end. Runs well with a mid-tier session model, since the plan carries the design.

**For this plan I recommend subagent-driven, because the tasks share interfaces (Task 2 consumes Task 1, Task 3 consumes Task 2) and a wrong intermediate state would cascade.**
