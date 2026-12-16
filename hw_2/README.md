# ДЗ2. Airflow-пайплайн: слои STG/ODS/DDS, инкрементальная загрузка и SCD2

> **Домашнее задание №2** по курсу «Введение в Data Engineering»
>
> Магистратура «Искусственный интеллект»
>
> Выполнил: **студент 2-го курса, Козин Максим Сергеевич**
>
> **Репозиторий:** [github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW](https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW)
>
> **ИИ-ассистент:** задание выполнялось с консультациями DeepSeek — ассистент помогал с кодом, отладкой, проверками и оформлением README.
>
> **ДЗ1:** [../hw_1/README.md](../hw_1/README.md) · [../hw_1/notebooks/etl.ipynb](../hw_1/notebooks/etl.ipynb)

Продолжение ДЗ1: тот же предмет — цитохромы P450 человека (UniProtKB). В ДЗ1 данные забирались
из живого REST API EBI Proteins; в ДЗ2 для воспроизводимой демонстрации инкремента и повтора
используются три **фиксированных полных снимка** той же предметной области.

---

## 1. Задача и связь с ДЗ1

| | ДЗ1 | ДЗ2 |
|---|---|---|
| Источник | REST API EBI Proteins (UniProtKB) | Три фиксированных полных снимка `sample_data/batch_001..003` |
| Запуск | Jupyter Notebook вручную | Apache Airflow DAG `proteins_p450_etl` |
| Целевая таблица | `stg.proteins` | `stg` → `ods` → `dds` (SCD2) |
| Загрузка | Полная, один раз | Инкрементальная: INSERT/UPDATE/DELETE по `accession` и `row_hash` |
| Проверки | `try/except`, логирование | dbt-тесты + задача `quality_checks`, ошибка валит задачу |

Замена живого API на фиксированные снимки обоснована требованием ДЗ2: повторный запуск нужно
показывать на **одном и том же входе**, а меняющийся API не даёт гарантировать одинаковые данные.
Снимки подготовлены из реальных записей P450 человека, которые использовались в ДЗ1; изменения
атрибутов, удаления и появление записей — контролируемый учебный сценарий. Все детали сценария
лежат в [`sample_data/scenario.json`](sample_data/scenario.json), воспроизводимый генератор —
[`sample_data/generate_snapshots.py`](sample_data/generate_snapshots.py).

---

## 2. Источник и пакеты данных

Каждый пакет — папка `sample_data/<batch_id>/` с двумя файлами:

- `manifest.json` — `batch_id`, `as_of`, `mode=full`, `complete=true`, число записей, SHA-256;
- `proteins.json` — массив записей P450 с полями: `accession`, `entry_name`, `protein_name`,
  `gene_names`, `organism`, `taxon_id`, `sequence_length`, `mass`, `sequence`, `reviewed`,
  `is_isoform`, `ec_numbers`, `keywords`, `source_updated_at`.

| Пакет | `as_of` | Записей | Что меняется |
|---|---|---:|---|
| `batch_001` | 2026-12-01 | 90 | Стартовый срез: 90 реальных записей P450 |
| `batch_002` | 2026-12-08 | 97 | +8 новых записей, 3 обновления `keywords`, 1 удаление (`P04798`) |
| `batch_003` | 2026-12-15 | 102 | +6 новых записей, 2 обновления, 2 удаления (`P11509`, `P24557-2`), возврат `P04798` |

Особенности сценария:

- **Новые записи** — реальные записи P450, которые в ДЗ1 входили в общий набор 104, но в ДЗ2
  появляются в источнике позже (первые 8 в `batch_002`, остальные 6 в `batch_003`).
- **Обновления** — контролируемое добавление биологически осмысленного ключевого слова:
  `Drug metabolism`, `Steroid metabolism`, `Aldosterone biosynthesis`, `Vitamin D metabolism`.
  Меняется `keywords` и `source_updated_at`, поэтому меняется `row_hash`.
- **Удаление и возврат** — `P04798` исчезает в `batch_002` и возвращается в `batch_003`;
  в SCD2 это закрытие версии и создание новой.
- **Опоздавшая запись** — новые записи `batch_003` имеют реальную, более старую дату изменения
  источника, но появляются только в третьем пакете; пайплайн принимает их по `as_of` пакета,
  а не по внутренней дате записи.

`extract_to_stg` проверяет `batch_id`, `mode=full`, `complete=true`, количество записей,
SHA-256 файла и отсутствие дублей `accession` внутри пакета. Битые/неполные пакеты до STG не доходят.

---

## 3. Архитектура и слои

```mermaid
flowchart LR
    A["sample_data/batch_00X<br/>manifest + proteins.json"] -->|extract_to_stg| B["STG<br/>stg.snapshots<br/>stg.proteins_raw"]
    B -->|refresh_ods: diff по accession и row_hash| C["ODS<br/>ods.proteins (текущее)<br/>ods.change_log<br/>ods.etl_state"]
    C -->|dbt_build| D["DDS<br/>dds.protein_history (SCD2)<br/>модели dbt"]
    D -->|quality_checks| E["Проверки качества<br/>PASS / FAIL"]
```

### STG — сырой слой

| Объект | Назначение | Ключ и гранулярность | Обновление |
|---|---|---|---|
| `stg.snapshots` | Метаданные принятого пакета: `batch_id`, `as_of`, `mode`, `complete`, `records_count`, `sha256`, `loaded_at` | `batch_id`; одна строка = пакет | Append-only; повтор того же пакета с тем же SHA — no-op, с другим — ошибка |
| `stg.proteins_raw` | Сырые записи как пришли: `batch_id`, `accession`, `payload` JSONB, `loaded_at` | (`batch_id`, `accession`); одна строка = запись в пакете | Append-only; исходные данные сохраняются |

Поля и типы STG:

| Объект | Поле | Тип | Ограничение |
|---|---|---|---|
| `stg.snapshots` | `batch_id` | `text` | PK |
| | `as_of` | `timestamptz` | NOT NULL, UNIQUE |
| | `mode` | `text` | CHECK `mode = 'full'` |
| | `complete` | `boolean` | CHECK `complete` |
| | `records_count` | `integer` | CHECK `> 0` |
| | `sha256` | `char(64)` | NOT NULL |
| | `loaded_at` | `timestamptz` | DEFAULT `clock_timestamp()` |
| `stg.proteins_raw` | `batch_id` | `text` | PK (часть), FK → `stg.snapshots` |
| | `accession` | `varchar(20)` | PK (часть) |
| | `payload` | `jsonb` | NOT NULL |
| | `loaded_at` | `timestamptz` | DEFAULT `clock_timestamp()` |

### ODS — очищенный и типизированный слой

| Объект | Назначение | Ключ и гранулярность | Обновление |
|---|---|---|---|
| `ods.proteins` | Текущее состояние активных белков: `accession` (PK), `entry_name`, `protein_name`, `gene_names`, `organism`, `taxon_id`, `sequence_length`, `mass`, `sequence`, `reviewed`, `is_isoform`, `ec_numbers`, `keywords`, `source_updated_at`, `row_hash`, `source_batch_id`, `first_seen_at`, `updated_at` | `accession`; одна строка = активный белок | INSERT новых, UPDATE изменившихся по `row_hash`, DELETE исчезнувших из полного снимка |
| `ods.change_log` | Журнал изменений: `change_id`, `batch_id`, `accession`, `operation` (INSERT/UPDATE/DELETE), `old_row_hash`, `new_row_hash`, `changed_at` | `change_id`; уникальность (`batch_id`, `accession`) | Append-only; доказательство инкремента |
| `ods.etl_state` | Прогресс: `pipeline_name`, `last_batch_id`, `last_as_of`, `last_run_id`, `updated_at` | `pipeline_name` | Обновляется в одной транзакции с изменениями ODS |

Поля и типы ODS:

| Объект | Поле | Тип | Ограничение |
|---|---|---|---|
| `ods.proteins` | `accession` | `varchar(20)` | PK |
| | `entry_name` | `varchar(20)` | NOT NULL |
| | `protein_name` | `text` | NOT NULL |
| | `gene_names` | `text` | — |
| | `organism` | `text` | NOT NULL |
| | `taxon_id` | `integer` | NOT NULL |
| | `sequence_length` | `integer` | NOT NULL, CHECK `> 0` |
| | `mass` | `integer` | CHECK `> 0` |
| | `sequence` | `text` | NOT NULL |
| | `reviewed` | `boolean` | NOT NULL |
| | `is_isoform` | `boolean` | NOT NULL |
| | `ec_numbers` | `text` | — |
| | `keywords` | `text` | — |
| | `source_updated_at` | `timestamptz` | — |
| | `row_hash` | `char(64)` | NOT NULL |
| | `source_batch_id` | `text` | NOT NULL, FK → `stg.snapshots` |
| | `first_seen_at` | `timestamptz` | DEFAULT `clock_timestamp()` |
| | `updated_at` | `timestamptz` | DEFAULT `clock_timestamp()` |
| `ods.change_log` | `change_id` | `bigserial` | PK |
| | `batch_id` | `text` | NOT NULL, FK → `stg.snapshots` |
| | `accession` | `varchar(20)` | NOT NULL, UNIQUE с `batch_id` |
| | `operation` | `varchar(10)` | CHECK `INSERT/UPDATE/DELETE` |
| | `old_row_hash`, `new_row_hash` | `char(64)` | — |
| | `changed_at` | `timestamptz` | DEFAULT `clock_timestamp()` |
| `ods.etl_state` | `pipeline_name` | `text` | PK |
| | `last_batch_id` | `text` | FK → `stg.snapshots` |
| | `last_as_of` | `timestamptz` | — |
| | `last_run_id` | `text` | — |
| | `updated_at` | `timestamptz` | DEFAULT `clock_timestamp()` |

### DDS — история SCD2 и модели dbt

| Объект | Тип | Назначение |
|---|---|---|
| `dds.protein_history` | dbt snapshot (table) | SCD2 по `accession`: бизнес-атрибуты, `row_hash`, `dbt_scd_id`, `dbt_valid_from/to` |
| `dds.protein_versions` | dbt model (view) | Все версии с именами `version_key`, `valid_from`, `valid_to`, `is_current` |
| `dds.current_protein_versions` | dbt model (view) | Только актуальные версии (`is_current = true`) |
| `dds.current_proteins` | dbt model (view) | Текущее состояние из `source('ods','proteins')` |
| `dds.ec_protein_counts` | dbt model (table) | Агрегат по EC-номерам: число белков, средняя/мин/макс длина |

Поля и типы DDS:

| Объект | Поле | Тип |
|---|---|---|
| `dds.protein_history` | бизнес-поля | те же типы, что в `ods.proteins` (см. выше) |
| | `dbt_scd_id` | `text` — технический ключ версии |
| | `dbt_updated_at` | `timestamptz` |
| | `dbt_valid_from`, `dbt_valid_to` | `timestamptz` (`valid_to IS NULL` = актуальная версия) |
| `dds.protein_versions` | `version_key` | `text` (= `dbt_scd_id`) |
| | `valid_from`, `valid_to` | `timestamptz` |
| | `is_current` | `boolean` |
| `dds.ec_protein_counts` | `ec_numbers` | `text` (NULL заменён на `'(без EC)'`) |
| | `proteins` | `bigint` |
| | `avg_length`, `min_length`, `max_length` | `numeric` / `integer` |

Слой витрин/DM по условию ДЗ2 не создаётся.

---

## 4. DAG и запуск

DAG `proteins_p450_etl` ([`dags/proteins_p450_etl.py`](dags/proteins_p450_etl.py)):

```text
extract_to_stg → refresh_ods → dbt_build → quality_checks
```

- `extract_to_stg` — проверка manifest/SHA-256 и запись сырого пакета в STG.
- `refresh_ods` — инкрементальный diff и журнал изменений в одной транзакции.
- `dbt_build` — `dbt snapshot` (SCD2), модели DDS и dbt-тесты; ненулевой код dbt валит задачу.
- `quality_checks` — дополнительные SQL/Python-проверки; при нарушении задача падает.

Параметры: `schedule=None`, `catchup=False`, `max_active_runs=1`, `retries=0`,
`execution_timeout=10 минут`, параметр `batch_id` — одно из `batch_001`, `batch_002`, `batch_003`.

### Запуск

```bash
cd hw_2
cp .env.example .env          # Windows: Copy-Item .env.example .env
docker compose up --build -d  # образ собирается сервисом airflow-init
docker compose ps             # postgres, airflow-db, webserver, scheduler — healthy
```

Airflow UI: `http://localhost:28080`, `admin` / `admin_local_only` (значения из `.env`).
Снимите DAG с паузы и запустите **Trigger DAG** с нужным `batch_id`.

CLI-вариант (вспомогательный скрипт сам формирует conf):

```bash
docker compose exec airflow-scheduler airflow dags unpause proteins_p450_etl
docker compose exec airflow-scheduler python /app/scripts/trigger_dag.py batch_001 run_001
docker compose exec airflow-db psql -U airflow -d airflow \
  -c "select run_id, state from dag_run where dag_id='proteins_p450_etl' order by start_date;"
```

Последовательность для полного сценария: `batch_001` → `batch_002` → `batch_003`.
Повтор любого пакета безопасен: `batch_id` уже применён — ODS не меняется, SCD2 не создаёт версий.

---

## 5. Инкрементальная загрузка

Инкремент реализован на переходе **STG → ODS** в задаче `refresh_ods`.

| Понятие | Реализация |
|---|---|
| Ключ | `accession` (бизнес-ключ белка) |
| Сравнение изменений | `row_hash` — SHA-256 по бизнес-полям (`accession`, `entry_name`, `protein_name`, `gene_names`, `organism`, `taxon_id`, `sequence_length`, `mass`, `sequence`, `reviewed`, `is_isoform`, `ec_numbers`, `keywords`); технические поля не участвуют |
| Граница отбора | `as_of` пакета; обрабатываются только пакеты с `as_of` больше последнего применённого |
| Хранение прогресса | `ods.etl_state.last_batch_id`, `last_as_of`, `last_run_id` |
| INSERT | `accession` есть во входящем снимке, но отсутствует в ODS |
| UPDATE | `accession` есть, `row_hash` отличается; обновляются бизнес-поля, `source_batch_id`, `updated_at`; `first_seen_at` сохраняется |
| DELETE | `accession` есть в ODS, но отсутствует в новом полном снимке |
| Без изменений | `row_hash` совпадает — строка не трогается и в `change_log` не попадает |
| Опоздавшие записи | запись, впервые появившаяся в более новом пакете, добавляется независимо от её внутренней даты; пакет с устаревшим `as_of` отклоняется |
| Удаления | полный снимок считается авторитетным для фиксированной предметной области; исчезновение = DELETE в ODS и закрытие версии в SCD2 |
| Повтор | если `last_batch_id` равен текущему `batch_id`, задача сообщает «уже применён» и ничего не меняет |

Фактические результаты (см. [`evidence/03_incremental_counts.txt`](evidence/03_incremental_counts.txt)):

| Пакет | STG сырых строк | ODS после | INSERT | UPDATE | DELETE |
|---|---:|---:|---:|---:|---:|
| `batch_001` | 90 | 90 | 90 | 0 | 0 |
| `batch_002` | 97 | 97 | 8 | 3 | 1 |
| `batch_003` | 102 | 102 | 7 | 2 | 2 |

Итог: ODS = 102 строки, история SCD2 = 110 версий, из них 102 актуальные,
21 группа в агрегате `dds.ec_protein_counts`.

**Опоздавшая запись — конкретный пример.** `Q9Y6A2` (Cholesterol 24-hydroxylase) впервые
появляется только в `batch_003` (`as_of` 2026-12-15), но её `source_updated_at` = 2026-11-04,
то есть раньше `as_of` пакета `batch_002` (2026-12-08). Пайплайн принимает её как INSERT:
граница отбора — `as_of` пакета, а не внутренняя дата записи. Проверка:

```sql
select accession, source_batch_id, source_updated_at
from ods.proteins
where accession = 'Q9Y6A2';
```

---

## 6. Повторный запуск

Повтор `batch_003` запускался дважды (`replay_003_repeat`, `helper_repeat`) на том же входе.

| Показатель | До повтора | После повтора |
|---|---:|---:|
| Строк в `ods.proteins` | 102 | 102 |
| Изменений в `ods.change_log` для `batch_003` | 11 | 11 |
| Версий в `dds.protein_history` | 110 | 110 |
| Актуальных версий | 102 | 102 |

Оба повторных DagRun завершились `success`, лишних строк и версий не появилось.
Evidence: [`evidence/01_dag_runs.txt`](evidence/01_dag_runs.txt),
[`evidence/02_task_states.txt`](evidence/02_task_states.txt).

Устаревший пакет: запуск `batch_001` после `batch_003` завершился `failed` на задаче
`refresh_ods` с сообщением об устаревшем `as_of` (evidence:
[`evidence/07_log_stale_batch.txt`](evidence/07_log_stale_batch.txt)).

---

## 7. SCD2 (дополнительная часть)

SCD2 реализован через **dbt snapshot** [`dbt/snapshots/protein_history.sql`](dbt/snapshots/protein_history.sql):

- `unique_key = 'accession'` — бизнес-ключ;
- `strategy = 'check'`, `check_cols = ['row_hash']` — новая версия только при изменении содержимого;
- `invalidate_hard_deletes = true` — исчезновение записи из ODS закрывает актуальную версию;
- `target_schema = 'dds'`.

| Свойство | Как реализовано |
|---|---|
| Исторические версии | строки snapshot с `dbt_scd_id` → `version_key` |
| Интервалы действия | `dbt_valid_from`/`dbt_valid_to` → `valid_from`/`valid_to` |
| Актуальная версия | `dbt_valid_to IS NULL` → `is_current = true` |
| Время границ истории | время наблюдения изменений в пайплайне (момент запуска snapshot); порядок версий совпадает с порядком `as_of` пакетов, потому что пакеты применяются строго по возрастанию |
| Удаление | закрытие текущей версии; при возврате записи создаётся новая версия |
| Повтор | `row_hash` не изменился → новой версии нет |

Примеры (полные выводы — [`evidence/04_scd2_examples.txt`](evidence/04_scd2_examples.txt)):

| `accession` | Версий | Актуальных | Что показывает |
|---|---:|---:|---|
| `A0A087X1C5` | 2 | 1 | Обновление `keywords` в `batch_002`: старая версия закрыта, новая актуальна |
| `P04798` | 2 | 1 | Удаление в `batch_002` и возврат в `batch_003`: версия закрыта, затем создана новая |
| `P11509` | 1 | 0 | Удаление в `batch_003`: актуальной версии нет, история сохранена |
| `P24557-2` | 1 | 0 | То же для второй удалённой записи |

Проверки SCD2: не более одной актуальной версии на `accession`, интервалы не пересекаются,
текущие версии совпадают с `ods.proteins` (dbt-тесты и `quality_checks`).

---

## 8. dbt (дополнительная часть)

- **source:** `ods.proteins` в [`dbt/models/sources.yml`](dbt/models/sources.yml).
- **Модели:**
  - `dds.current_proteins` (view) — текущее состояние из source;
  - `dds.ec_protein_counts` (table) — агрегат по EC через `ref('current_proteins')`;
  - `dds.protein_versions` (view) — все версии SCD2 через `ref('protein_history')`;
  - `dds.current_protein_versions` (view) — только актуальные версии.
- **Материализации:** view для текущего среза и представлений истории, table для готового агрегата.
- **dbt-тесты:** `unique`/`not_null` по ключам, а также singular-тесты
  `current_matches_ods`, `history_single_current`, `history_no_overlap`, `history_intervals_valid`,
  `sequence_consistency` (всего 21 тест).
- **Запуск из DAG:** задача `dbt_build` выполняет `dbt build` в контейнере Airflow;
  лог успешного прогона — [`evidence/05_log_replay_003_dbt.txt`](evidence/05_log_replay_003_dbt.txt).

---

## 9. Проверки качества

Проверки выполняются при каждом запуске пайплайна: dbt-тесты внутри `dbt_build`
и отдельная задача `quality_checks` ([`scripts/quality_checks.py`](scripts/quality_checks.py)).

| Проверка | Что контролирует |
|---|---|
| `ods_accession_unique_not_null` | ключ ODS уникален и не пуст |
| `ods_required_fields_not_empty` | обязательные поля заполнены |
| `ods_sequence_length_and_alphabet` | длина совпадает с последовательностью, алфавит допустим |
| `ods_taxon_is_human` | `taxon_id = 9606` для выбранной предметной области |
| `ods_row_hash_matches` | `row_hash` пересчитывается и совпадает |
| `stg_raw_count_matches_manifests` | число сырых строк совпадает с манифестами |
| `ods_state_points_to_current_batch` | прогресс указывает на текущий пакет |
| `dds_current_version_unique` | не более одной актуальной версии на `accession` |
| `dds_history_intervals_valid` | интервалы версий корректны |
| `dds_history_no_overlap` | интервалы не пересекаются |
| `dds_current_versions_match_ods` | актуальные версии совпадают с ODS |

### Демонстрация нарушения

[`scripts/qa_demo.py`](scripts/qa_demo.py) вносит контролируемое нарушение — дубль актуальной
версии в snapshot — и затем удаляет его:

```bash
docker compose exec airflow-scheduler /opt/dbt-venv/bin/python /app/scripts/qa_demo.py inject
docker compose exec airflow-scheduler /opt/dbt-venv/bin/dbt test --no-use-colors --project-dir /app/dbt --profiles-dir /app/dbt
docker compose exec airflow-scheduler /opt/dbt-venv/bin/python /app/scripts/quality_checks.py batch_003
docker compose exec airflow-scheduler /opt/dbt-venv/bin/python /app/scripts/qa_demo.py cleanup
```

Фактический результат (evidence: [`evidence/09_quality_checks.txt`](evidence/09_quality_checks.txt)):

- с нарушением: `dbt test` — `PASS=17 ERROR=4` (тесты `current_matches_ods`,
  `history_no_overlap`, `history_single_current`, `unique_current_protein_versions_accession`);
  `quality_checks` — `FAIL` по трём SCD2-правилам и ненулевой код выхода;
- после cleanup: `dbt test` — `PASS=21 ERROR=0`; `quality_checks` — `PASSED`.

В полном DAG такое нарушение приводит к `failed` задачи `dbt_build` (лог:
[`evidence/06_log_qa_fail_dbt.txt`](evidence/06_log_qa_fail_dbt.txt)).

> ⚠️ `qa_demo.py inject` временно нарушает инвариант SCD2. Не запускайте полный DAG между
> `inject` и `cleanup`: `dbt snapshot` в таком состоянии может создать лишние версии.
> Демонстрация выполняется только через `dbt test` и `quality_checks.py`, после чего
> обязателен `cleanup`.

`evidence/06` — лог контролируемого демонстрационного запуска `run_qa_fail` до финального
replay. После демонстрации слои были сброшены и три пакета прогнаны заново; итоговые счётчики
в `evidence/03` относятся к чистому состоянию.

---

## 10. Воспроизводимость

**Требуется:** Docker Desktop (Linux containers, 4+ ГБ памяти), Git, свободное место под образ
Airflow (~1 ГБ).

```bash
git clone https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW.git
cd HSE_AI_Introduction_to_Data_Engineering_HW/hw_2

cp .env.example .env            # Windows: Copy-Item .env.example .env
docker compose up --build -d
docker compose ps               # ожидаем healthy у postgres, airflow-db, webserver, scheduler

# запуск сценария
docker compose exec airflow-scheduler airflow dags unpause proteins_p450_etl
docker compose exec airflow-scheduler python /app/scripts/trigger_dag.py batch_001 run_001
# дождаться success, затем batch_002 и batch_003
```

Подключения и секреты:

- параметры PostgreSQL данных и метаданных Airflow задаются в `.env` (см. [`.env.example`](.env.example));
- `.env` исключён из Git, реальных секретов в репозитории нет;
- внутри контейнеров используются переменные окружения `POSTGRES_*`; dbt берёт подключение из
  [`dbt/profiles.yml`](dbt/profiles.yml) через `env_var`;
- порты опубликованы только на `127.0.0.1`: данные — `25432`, метаданные Airflow — `25433`,
  UI — `28080` (не конфликтуют с ДЗ1 на `15432`).

Чтение результата по слоям (см. [`sql/read_layers.sql`](sql/read_layers.sql)):

```bash
docker compose exec postgres psql -U de_user -d hw2_data \
  -c "select count(*) from ods.proteins;" \
  -c "select batch_id, operation, count(*) from ods.change_log group by 1,2 order by 1,2;" \
  -c "select count(*) filter (where dbt_valid_to is null) from dds.protein_history;"
```

Остановка: `docker compose stop`. Полный сброс стенда: `docker compose down -v`
(удалит данные и метаданные Airflow этого проекта).

---

## 11. Evidence

| Файл | Что подтверждает |
|---|---|
| [`evidence/01_dag_runs.txt`](evidence/01_dag_runs.txt) | DagRun-ы и их состояния |
| [`evidence/02_task_states.txt`](evidence/02_task_states.txt) | Состояния задач по запускам, включая failed-кейсы |
| [`evidence/03_incremental_counts.txt`](evidence/03_incremental_counts.txt) | Счётчики STG/ODS/change_log/истории по пакетам |
| [`evidence/04_scd2_examples.txt`](evidence/04_scd2_examples.txt) | Версии, интервалы, актуальность, удаление и возврат |
| [`evidence/05_log_replay_003_dbt.txt`](evidence/05_log_replay_003_dbt.txt) | Успешный `dbt build` (snapshot + модели + тесты) |
| [`evidence/06_log_qa_fail_dbt.txt`](evidence/06_log_qa_fail_dbt.txt) | Падение dbt-тестов при контролируемом нарушении |
| [`evidence/07_log_stale_batch.txt`](evidence/07_log_stale_batch.txt) | Отклонение устаревшего пакета |
| [`evidence/08_log_replay_003_etl.txt`](evidence/08_log_replay_003_etl.txt) | Логи STG/ODS для пакета `batch_003` |
| [`evidence/09_quality_checks.txt`](evidence/09_quality_checks.txt) | Проверки: успех → нарушение → cleanup → успех |
| [`evidence/10_late_arriving.txt`](evidence/10_late_arriving.txt) | Опоздавшая запись: появление в `batch_003` при старой `source_updated_at` |

---

## 12. Ограничения и что можно улучшить

- Источник — фиксированные полные снимки: инкремент считается сравнением ключей и `row_hash`.
  Для настоящего дельта-источника можно перейти на `updated_at`/водяной знак.
- Удаления определяются отсутствием записи в полном снимке; для источников без полного среза
  нужен отдельный механизм (tombstones или soft delete).
- SCD2-интервалы отражают время наблюдения в пайплайне, а не бизнес-время источника
  (`as_of` пакета хранится в STG/ODS и задаёт порядок обработки).
- Плохие записи не отправляются в карантин: критическая валидация откатывает транзакцию и валит задачу.
- Нет MinIO/S3: сырые JSON-пакеты хранятся в `stg.proteins_raw`; при больших объёмах уместен
  landing-слой в объектном хранилище.
- Дальше: dbt-модели витрин, Airflow-расписание, алерты, мониторинг, тесты CI.

---

## 13. Сдача

- Публичный репозиторий: [github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW](https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW)
- Точка входа ДЗ2: папка `hw_2/` (этот README и `docker-compose.yml`).
- ДЗ1 находится в папке [`hw_1/`](../hw_1/README.md), ДЗ2 — в папке `hw_2/` (этот README).
- Сдача фиксируется тегом `hw2` на коммите с этой версией.
