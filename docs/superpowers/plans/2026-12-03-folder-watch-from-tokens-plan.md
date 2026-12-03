# Folder Watching From Tokens — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Папка считается watching ⇔ существует ≥1 токен с ней в `folder_ids`; watching пересчитывается на каждом poll-проходе, дефолт для новых папок — мутная.

**Architecture:** Reconcile-UPDATE в poll-проходе приводит `folders.watching` к набору папок из `auth_tokens.folder_ids`; потребители (материализация, slice, discovery) не меняются — они уже читают `Folder.watching`.

**Tech Stack:** Python (FastAPI + SQLAlchemy async + asyncpg + PostgreSQL 18), pytest (docker `tgm-tests-pg`).

**Spec:** `docs/superpowers/specs/2026-12-03-folder-watch-from-tokens-design.md`

## Global Constraints

- `src/mcp/auth.py` — НЕ менять (контракт resolve заморожен).
- Разwatchивание существующих чатов НЕ делаем (пользователь решит сам).
- `persist_folder_policy` по-прежнему не пишет `watching` при upsert строк.
- Любое изменение схемы — только alembic-миграция (019, цепляется за 018).

### Task 1: Reconcile folders.watching по токенам + миграция 019

**Files:**
- Create: `migrations/versions/019_folder_watching_default_false.py`
- Modify: `src/db/models.py` (`Folder.watching` default False + server_default false)
- Modify: `src/telegram/folders.py` (reconcile-функция; вызов в poll-проходе рядом с `persist_folder_policy`)
- Modify: `src/worker/manager.py` (вызов reconcile в `_poll_folders_once`, до построения slice)
- Test: `tests/test_folders_policy.py` (+ случаи)

**Interfaces:**
- Produces: `reconcile_folder_watching()` в `src/telegram/folders.py` — один UPDATE:
  `folders.watching = EXISTS (SELECT 1 FROM auth_tokens WHERE folder_ids @> folder_id)` (jsonb-содержание), выполняется ДО построения slice и материализации в том же проходе.
- Behavior: новый проход: токен есть → папка watching → чаты материализуются (уже реализовано); токен удалён → папка мутная, чаты остаются watching (не разгружаются); папка без токена никогда не становится watching.

- [ ] **Step 1: Write the failing tests**
  - новая папка без токенов → после reconcile `watching is False`;
  - папка с токеном (`folder_ids=[4]`) → `watching is True`;
  - токен удалили → следующая reconcile делает папку мутной, `chats.watching` членов не меняется;
  - `server_default` в миграции 019 = false (проверка SQL-ом на `information_schema` или поведение fresh-insert).
- [ ] **Step 2: Run focused tests — expect FAIL**
- [ ] **Step 3: Implement migration 019 + reconcile + wiring**
- [ ] **Step 4: Full suite green (222 currently)**
- [ ] **Step 5: Commit** `feat: folder watching derives from auth tokens`

### Task 2: README/config docs

**Files:** `README.md`, `config.yml.example`

- [ ] Replace folder-watching wording: «папка watching ⇔ на неё есть токен; мьют не разгружает чаты».
- [ ] Commit `docs: folder watching is derived from tokens`
