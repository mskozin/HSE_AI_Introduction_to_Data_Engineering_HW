# ДЗ3. Аналитическая витрина P450 и дашборд

> **Домашнее задание №3** по курсу «Введение в Data Engineering»
>
> Магистратура «Искусственный интеллект»
>
> Выполнил: **студент 2-го курса, Козин Максим Сергеевич**
>
> **Репозиторий:** [github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW](https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW)
>
> **ИИ-ассистент:** задание выполнялось с консультациями DeepSeek — ассистент помогал с кодом, отладкой, проверками и оформлением README.
>
> **ДЗ1:** [../hw_1/README.md](../hw_1/README.md) · **ДЗ2:** [../hw_2/README.md](../hw_2/README.md)

Продолжение ДЗ2: ODS/DDS с цитохромами P450 человека доведены до аналитической витрины
и дашборда. Extract/Load ДЗ2 повторно не разрабатывается — используется сохранённая
воспроизводимая выборка ODS/DDS, как разрешено условием ДЗ3.

---

## 1. Источник и связь с ДЗ2

| | ДЗ2 | ДЗ3 |
|---|---|---|
| Данные | Airflow + dbt, слои STG/ODS/DDS | сохранённая выборка тех же ODS/DDS |
| Преобразования | STG → ODS → DDS (SCD2) | DDS/ODS → `dm` (витрины) |
| Инструмент преобразований | dbt + Airflow | dbt |
| BI | нет | Apache Superset 6.0.0 |
| Выход | витрина истории | витрина + дашборд + проверки |

Что лежит в сохранённой выборке (`init/002_hw2_schema.sql`, `init/003_seed.sql`):

- `stg.snapshots` — 3 пакета-снимка: `batch_001` (90), `batch_002` (97), `batch_003` (102);
- `ods.proteins` — 102 активных белка P450 (текущее состояние ДЗ2);
- `ods.change_log` — журнал INSERT/UPDATE/DELETE по пакетам;
- `dds.protein_history` — 110 SCD2-версий белков.

Выборка снята из финального состояния ДЗ2 и закоммичена в `init/`; при первом запуске
нового тома PostgreSQL разворачивает её автоматически. ETL ДЗ2 не запускается.

---

## 2. Потребитель и вопросы

**Потребитель:** аналитик-биоинформатик (или преподаватель курса), которому нужно быстро
понять состав каталога цитохромов P450 и его изменения между снимками источника.

**Вопросы, на которые отвечает результат:**

1. Сколько белков и изоформ P450 входит в каждый EC-класс в актуальном срезе и каковы их средние длина и масса?
2. Какие биологические процессы (`keywords`) представлены сильнее всего и какова в них доля изоформ?
3. Как менялся состав каталога по снимкам `as_of`: сколько записей добавлено, обновлено и удалено?

---

## 3. Проектирование витрины

### Гранулярность, ключи, измерения и показатели

| Витрина | Тип | Гранулярность и ключ | Измерения | Показатели | Обновление |
|---|---|---|---|---|---|
| `dm.ec_snapshot_stats` | incremental table | 1 строка = `as_of_date × ec_class`, ключ (`as_of_date`, `ec_class`) | `as_of_date`, `ec_class` | `proteins`, `isoforms`, `share_isoforms`, `total_sequence_length`, `avg_sequence_length`, `proteins_with_mass`, `total_mass`, `avg_mass` | delete+insert по ключу; пересчитываются последний и новые срезы |
| `dm.process_snapshot_stats` | table | 1 строка = `as_of_date × keyword` | `as_of_date`, `keyword` | `proteins`, `isoforms`, `total_sequence_length`, `avg_sequence_length` | полный пересчёт |
| `dm.snapshot_summary` | view | 1 строка = `as_of_date` | `as_of_date`, `batch_id` | `proteins`, `isoforms`, `inserts`, `updates`, `deletes` | вычисляется при чтении |
| `dm.protein_current` | view | 1 строка = активный белок, ключ `accession` | `accession`, `ec_class`, `is_isoform`, `keywords` | `sequence_length`, `mass` | вычисляется при чтении |
| `dm.ec_latest_stats` | view | актуальный срез `dm.ec_snapshot_stats` | `ec_class` | те же показатели | вычисляется при чтении |
| `dm.as_of_proteins` | view | 1 строка = белок, активный в срезе | `as_of_date`, `accession`, `ec_class` | — | вычисляется при чтении |

### Правила расчёта и фильтры

- Включаются только записи `taxon_id = 9606` и `reviewed = true` (это уже гарантировано выборкой ДЗ2).
- `ec_class` — первый сегмент EC-номера (`1.14.14.1` → `1`); записи без EC попадают в `'(без EC)'`.
- `proteins` — `count(distinct accession)` в группе, поэтому сумма по EC-классам равна числу активных белков в срезе.
- `isoforms` — `count(distinct accession) filter (where is_isoform)`.
- `share_isoforms` — `isoforms / proteins` в группе; в BI агрегируется как `SUM(isoforms) / SUM(proteins)`, а не среднее долей.
- `avg_sequence_length` и `avg_mass` — взвешенные средние: `SUM(total_sequence_length) / SUM(proteins)` и `SUM(total_mass) / SUM(proteins_with_mass)`.
- `dm.process_snapshot_stats` разворачивает `keywords` и считает distinct-белки на процесс; один белок может попасть в несколько процессов, поэтому суммы по процессам не сравниваются с числом белков.
- Как определяется срез: версия SCD2 активна в `as_of`, если её `source_batch_id` не позже этого среза, а следующая версия или удаление — позже (`dm.as_of_versions`). Время `dbt_valid_from` в ДЗ2 хранится без часового пояса, поэтому сопоставление сделано по пакетам, а не по времени.

### Логическая модель и физическое представление

- Логическая модель — «широкая» агрегатная витрина по срезам для динамики и EC-разрезов
  плюс детальные view для проверок и BI-таблиц.
- `dm.ec_snapshot_stats` — **таблица**: дашборд многократно читает одни и те же агрегаты,
  а инкрементальный `delete+insert` по ключу делает повтор безопасным.
- `dm.process_snapshot_stats` — **таблица**: агрегат по процессам пересчитывается целиком,
  объём небольшой.
- `dm.protein_current`, `dm.snapshot_summary`, `dm.ec_latest_stats`, `dm.as_of_proteins` — **view**:
  всегда читаются с фильтром, хранить их отдельно не нужно.
- Индекс `ix_dm_ec_snapshot_stats_as_of_ec (as_of_date, ec_class)` создаётся post-hook модели
  и ускоряет выборку среза (см. пункт 8).

---

## 4. Схема пути данных

```mermaid
flowchart LR
    A["ДЗ2: stg.snapshots<br/>ods.proteins + change_log<br/>dds.protein_history"] --> B["init/003_seed.sql<br/>сохранённая выборка"]
    B --> C["dm.as_of_versions<br/>версия ↔ срез as_of"]
    C --> D["dm.as_of_proteins<br/>белок в срезе"]
    D --> E["dm.ec_snapshot_stats<br/>as_of × EC-класс"]
    D --> F["dm.process_snapshot_stats<br/>as_of × keyword"]
    E --> G["dm.ec_latest_stats<br/>KPI актуального среза"]
    E --> H["Superset: 4 карточки<br/>+ фильтры среза и EC-класса"]
    F --> H
    I["dm.snapshot_summary<br/>изменения пакетов"] --> H
```

---

## 5. Запуск

**Требуется:** Docker Desktop (Linux containers, 4+ ГБ памяти), Git, ~2 ГБ под образ Superset.

```bash
git clone https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW.git
cd HSE_AI_Introduction_to_Data_Engineering_HW/hw_3

cp .env.example .env            # Windows: Copy-Item .env.example .env

# 1. Инфраструктура: Postgres (сохранённая выборка), dbt-инструменты, Superset
docker compose build tools superset
docker compose up -d postgres
docker compose ps               # postgres — healthy

# 2. Витрины и проверки
docker compose run --rm tools dbt build

# 3. Метаданные Superset (один раз на новый том)
docker compose run --rm superset-init
docker compose up -d superset
docker compose ps               # superset — healthy

# 4. Подключение, datasets, метрики, карточки, фильтры
docker compose exec superset python /app/pythonpath/setup_bi.py
```

- Superset: **http://localhost:38080**, `teacher` / `Course_demo_2026!`
- Дашборд: **http://localhost:38080/superset/dashboard/hw3-p450-mart/**
- PostgreSQL данных: `localhost:35432`, база `p450_dm`, `de_user` / `de_password`
- BI подключается под `bi_reader` / `bi_password` только на чтение схемы `dm`
- SQL-запросы: `docker compose run --rm tools python /app/scripts/sql.py --file /app/sql/read_mart.sql`

> Пользователь `bi_reader` / `bi_password` создаётся в `init/004_bi_user.sql`. Если меняешь
> `BI_PASSWORD` в `.env`, поменяй и пароль роли. Скрипт `check_bi.py` сам находит datasets
> по именам таблиц, поэтому привязки к их id нет.

Повторные запуски безопасны: `dbt build` идемпотентен, `setup_bi.py` повторно ничего не дублирует
(проверка по slug дашборда), `superset-init` сохраняет существующего пользователя.

Остановка: `docker compose stop`. Полный сброс стенда вместе с витринами:
`docker compose down -v` (при следующем запуске выборка развернётся заново).

---

## 6. Метрики и единицы измерения

| Метрика (Superset) | Выражение | Единицы | Смысл |
|---|---|---|---|
| `proteins` | `SUM(proteins)` | шт. | число различных белков P450 в выбранных срезах и EC-классах |
| `isoforms` | `SUM(isoforms)` | шт. | число изоформ среди них |
| `share_isoforms` | `SUM(isoforms) / NULLIF(SUM(proteins), 0)` | % | доля изоформ; агрегируется по семантике отношения |
| `avg_sequence_length` | `SUM(total_sequence_length) / NULLIF(SUM(proteins), 0)` | а.о. | средняя длина последовательности |
| `avg_mass` | `SUM(total_mass) / NULLIF(SUM(proteins_with_mass), 0)` | Да | средняя масса белка |

Фактические значения витрины (evidence: [`evidence/01_mart_queries.txt`](evidence/01_mart_queries.txt)):

| Срез | Белков | Изоформ | Доля изоформ |
|---|---:|---:|---:|
| 2026-12-01 | 90 | 35 | 38,9 % |
| 2026-12-08 | 97 | 40 | 41,2 % |
| 2026-12-15 | 102 | 42 | 41,2 % |

Распределение актуального среза по EC-классам: `1` — 84 белка / 35 изоформ,
`5` — 3 / 2, `(без EC)` — 15 / 5. Топ биопроцессов: `Reference proteome` — 60 белков,
`Heme`, `Iron`, `Membrane`, `Metal-binding`, `Oxidoreductase` — по 57.

---

## 7. Дашборд

Дашборд «P450 — витрина и динамика каталога» (`hw3-p450-mart`) содержит четыре карточки:

| Карточка | Тип | Данные | Что показывает |
|---|---|---|---|
| KPI — белков P450 в актуальном срезе, шт. | big number | `dm.ec_latest_stats` | 102 белка актуального среза; меняется при фильтре по EC-классу |
| Динамика числа белков по снимкам | line | `dm.ec_snapshot_stats` | 90 → 97 → 102 по `as_of` |
| Сравнение EC-классов, белков | bar | `dm.ec_snapshot_stats` | вклад EC-классов в выбранном срезе |
| Доля изоформ по EC-классам, % | bar | `dm.ec_snapshot_stats` | доля изоформ по EC-классам, единицы — % |

Фильтры:

- **Срез (as_of)** — `filter_select` по `as_of_date`; применяется к трём карточкам динамики
  и сравнения. KPI намеренно исключён из области действия: он всегда показывает актуальный срез.
- **EC-класс** — `filter_select` по `ec_class`; применяется ко всем четырём карточкам, включая KPI.

Скриншоты дашборда:
[`evidence/07_dashboard_all.png`](evidence/07_dashboard_all.png) — дашборд целиком,
[`evidence/08_dashboard_filter_ec1.png`](evidence/08_dashboard_filter_ec1.png) — с включённым
фильтром `EC-класс = 1` (KPI должен показать 84 белка и 35 изоформ).

Единицы измерения указаны в названиях карточек и в разделе 6.

---

## 8. Проверки и корректность

### Автоматические проверки dbt

`dbt build` выполняет 7 моделей и 34 теста (41 шаг), в том числе:

| Проверка | Что контролирует |
|---|---|
| `not_null`, `unique` по ключам источников и витрин | структура ключей ODS/DDS/DM |
| `unique_ec_snapshot_key` | уникальность (`as_of_date`, `ec_class`) |
| `reconcile_snapshot_counts` | сумма белков по EC-классам равна `records_count` пакета (90 / 97 / 102) |
| `reconcile_ec_totals` | агрегат совпадает с детальным срезом `dm.as_of_proteins` |
| `share_isoforms_range` | доля изоформ в диапазоне 0…1 и не больше числа белков |
| `current_matches_ods` | `dm.protein_current` совпадает с `ods.proteins` по составу и `row_hash` |
| `unique_process_snapshot_key` | уникальность (`as_of_date`, `keyword`) |

### Сверка BI с SQL

Одни и те же фильтры дают одинаковые числа в Superset и в SQL
(evidence: [`evidence/02_bi_reconcile.txt`](evidence/02_bi_reconcile.txt)):

| Проверка | Superset API | SQL к витрине |
|---|---|---|
| KPI актуального среза | 102 белка / 42 изоформы | 102 / 42 |
| KPI, EC-класс 1 | 84 / 35 | 84 / 35 |
| Динамика по срезам | 90 / 97 / 102 | 90 / 97 / 102 |

Воспроизведение сверки: `docker compose exec superset python /app/course_scripts/check_bi.py`
и `docker compose run --rm tools python /app/scripts/sql.py --file /app/sql/reconcile_bi.sql`.

### Повтор обработки

Два последовательных `dbt build` на одном входе не меняют результат: по каждому срезу
3 строки и те же суммы 90 / 97 / 102 (evidence: [`evidence/03_repeat.txt`](evidence/03_repeat.txt)).

### Намеренное нарушение

Дубль строки в `dm.ec_snapshot_stats` валит проверки `unique_ec_snapshot_key`
и `reconcile_ec_totals`; после восстановления — снова успех
(evidence: [`evidence/04_quality_fail.txt`](evidence/04_quality_fail.txt)).

---

## 9. Дополнительные возможности

### 9.1. Инкрементальное обновление витрины (1 балл)

`dm.ec_snapshot_stats` собрана как incremental-модель: `unique_key=['as_of_date','ec_class']`,
`incremental_strategy='delete+insert'`. При инкрементальном запуске пересчитываются последний
существующий и новые срезы, строки заменяются по ключу.

Демонстрация (evidence: [`evidence/06_incremental.txt`](evidence/06_incremental.txt)):

1. до дельты — 3 среза: 90 / 97 / 102;
2. временная дельта `sample_data/delta_batch_004.sql` добавляет срез 2026-12-22
   (новый белок `P450DEMO1` и обновление `P08684`); это демонстрационный пакет, не часть выборки ДЗ2;
3. `dbt build --select ec_snapshot_stats` — инкрементально появляется срез 2026-12-22 со 103 белками,
   предыдущие срезы не пересчитываются;
4. повторный инкрементальный запуск не создаёт дублей;
5. проверки на инкрементальном результате проходят;
6. после удаления дельты `dbt build --full-refresh` возвращает 3 среза и 41 успешный шаг (7 моделей и 34 теста).

### 9.2. Обоснованная оптимизация (1 балл)

Что сравнивалось при одинаковом входе (evidence: [`evidence/05_optimization.txt`](evidence/05_optimization.txt)):

| Вариант | План | Время | Буферы |
|---|---|---:|---:|
| Запрос по view `dm.as_of_proteins` (расчёт окном и lateral join) | Seq Scan по `dds.protein_history` | 0,986 мс | ~304 shared hit |
| Тот же результат по таблице `dm.ec_snapshot_stats` | Seq Scan по 9 строкам витрины | 0,096 мс | ~66 shared hit |
| Бенчмарк-копия 18 000 строк **до** индекса | Seq Scan, 6 000 строк | 4,544 мс | 256 shared hit |
| Бенчмарк-копия **после** индекса `(as_of_date, ec_class)` | Bitmap Index Scan, 6 000 строк | 2,261 мс | 256 hit + 7 read |

Вывод: материализация агрегата вместо пересчёта view на каждом чтении сокращает время примерно
в 10 раз и объём чтения более чем в 4 раза; индекс на `(as_of_date, ec_class)` дополнительно
вдвое ускоряет выборку среза на увеличенном объёме. Индекс воспроизводится post-hook модели
`dm.ec_snapshot_stats`, бенчмарк-схема `bench` создаётся только на время измерения и удаляется.

---

## 10. Evidence

| Файл | Что подтверждает |
|---|---|
| [`evidence/01_mart_queries.txt`](evidence/01_mart_queries.txt) | строки, ключи и показатели витрин |
| [`evidence/02_bi_reconcile.txt`](evidence/02_bi_reconcile.txt) | сверка Superset и SQL при одинаковых фильтрах |
| [`evidence/03_repeat.txt`](evidence/03_repeat.txt) | повтор `dbt build` без изменения результата |
| [`evidence/04_quality_fail.txt`](evidence/04_quality_fail.txt) | обнаружение намеренного нарушения и восстановление |
| [`evidence/05_optimization.txt`](evidence/05_optimization.txt) | планы `EXPLAIN (ANALYZE, BUFFERS)` до/после оптимизации |
| [`evidence/06_incremental.txt`](evidence/06_incremental.txt) | инкрементальное обновление и возврат к исходному состоянию |
| [`evidence/10_dbt_build.txt`](evidence/10_dbt_build.txt) | создание объектов dbt и результаты тестов |
| [`evidence/07_dashboard_all.png`](evidence/07_dashboard_all.png) | скриншот дашборда |
| [`evidence/08_dashboard_filter_ec1.png`](evidence/08_dashboard_filter_ec1.png) | скриншот с фильтром `EC-класс = 1` |

---

## 11. Ограничения и что можно улучшить

- Использована сохранённая выборка ДЗ2, а не живой источник: это разрешено условием ДЗ3 и
  делает результат воспроизводимым без Airflow.
- Сопоставление версий со срезами опирается на пакеты (`source_batch_id`), потому что
  `dbt_valid_from` в ДЗ2 хранится без часового пояса; для живого источника стоит хранить
  бизнес-время версии явно.
- `dm.ec_snapshot_stats` при инкрементальном обновлении пересчитывает последний срез и новые;
  если понадобится исправлять произвольный старый срез, нужен отдельный механизм backfill.
- Один белок может относиться к нескольким биопроцессам, поэтому суммы по `keywords`
  намеренно не сравниваются с числом белков.
- Дальше: вынести витрину в отдельную схему стенда, добавить алерты на падение тестов,
  собирать дашборд через экспорт Superset в Git.

---

## 12. Сдача

- Публичный репозиторий: [github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW](https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW)
- Точка входа ДЗ3: папка `hw_3/` (этот README и `docker-compose.yml`).
- Сдача фиксируется тегом `hw3` на коммите с этой версией.
- ДЗ1: [`hw_1/`](../hw_1/README.md), ДЗ2: [`hw_2/`](../hw_2/README.md).
