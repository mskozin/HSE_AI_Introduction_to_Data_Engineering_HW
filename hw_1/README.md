# ДЗ-1. Первый ETL-пайплайн: цитохромы P450 человека → PostgreSQL

> **Домашнее задание №1** по курсу «Введение в Data Engineering»
>
> Магистратура «Искусственный интеллект»
>
> Выполнил: **студент 2-го курса, Козин Максим Сергеевич**
>
> **Репозиторий:** [github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW](https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW)
>
> **ДЗ2 (Airflow, слои, инкремент, SCD2):** [../hw_2/README.md](../hw_2/README.md)
>
> При выполнении использованы заготовки курса: https://github.com/boyar-vd/HSE_DE_2026/tree/main/lesson_1
>
> **ИИ-ассистент:** задание выполнялось с консультациями DeepSeek — ассистент помогал с кодом, отладкой, проверками и оформлением README.

Разовый ETL-пайплайн: REST API **EBI Proteins** (данные UniProtKB) → pandas → PostgreSQL 15 в Docker.
В результате в таблице `stg.proteins` лежат **104 записи** семейства цитохромов P450 человека,
включая 43 изоформы; повторный запуск не создаёт дублей.

**Стек:** Python 3.11, pandas, requests, psycopg2, python-dotenv, Jupyter, PostgreSQL 15, Docker Compose.

---

## 1. Источник данных

| Параметр | Значение |
|---|---|
| Тип | REST API (HTTP + JSON) |
| Название | EBI Proteins API — данные UniProtKB (Swiss-Prot) |
| Endpoint | [`https://www.ebi.ac.uk/proteins/api/proteins`](https://www.ebi.ac.uk/proteins/api/proteins) |
| Запрос | `protein=cytochrome P450`, `taxid=9606`, `reviewed=true` |
| Объём | **104 записи** (2026-12-07): 61 каноническая + 43 изоформы; 89 записей с EC-номером |
| Длина последовательностей | 102–677 а.о. (медиана 496) |
| Лицензия | UniProt — [CC BY 4.0](https://www.uniprot.org/help/license), при использовании нужна ссылка на UniProt |

**Почему выбран этот источник.** **Личные причины:** моё базовое образование за пределами
магистратуры — медицинская биохимия; цитохромы P450 — реальный объект биологических
исследований, а не учебный каталог. **Формальные причины для ДЗ:** источник даёт одновременно
и характеристики белка (название, ген, организм, EC-номер, ключевые слова), и саму
последовательность, поэтому на нём видно все стадии ETL. API отдаёт курируемые записи
Swiss-Prot, поддерживает пагинацию и не требует ключа; данные воспроизводимы по одному запросу.

**Про фильтр.** `protein=cytochrome P450` — текстовый поиск по записи (названия, в том числе
альтернативные, и гены). Поэтому в набор попадает всё семейство P450: 25 из 104 записей
в рекомендованном названии не содержат строку «P450» (например, ароматаза,
стероид-21-гидроксилаза, 25-гидроксивитамин-D-1-альфа-гидроксилаза), но все они имеют гены
семейства `CYP*` и относятся к суперсемейству P450. Изоформы (`P04798-2` и т.п.) сохранены
отдельными строками с флагом `is_isoform`.

**Пагинация.** `offset`/`size`: страница 1 — 100 записей, страница 2 — 4. Заголовок `Link`
содержит `rel="next"`; код останавливается, когда страница короче `size`.

**Пример ответа** (сокращён):

```json
{
  "accession": "A0A087X1C5",
  "id": "CP2D7_HUMAN",
  "info": {"type": "Swiss-Prot"},
  "organism": {
    "taxonomy": 9606,
    "names": [{"type": "scientific", "value": "Homo sapiens"}]
  },
  "protein": {
    "recommendedName": {
      "fullName": {"value": "Cytochrome P450 2D7"},
      "ecNumber": [{"value": "1.14.14.1"}]
    }
  },
  "gene": [{"name": {"value": "CYP2D7"}}],
  "sequence": {
    "length": 515,
    "mass": 57489,
    "sequence": "MGLEALVPLAMIVAIFLLLVDLMHRHQRWAARYPPGPLPLPGLGNLL..."
  }
}
```

### Схема источника (используемые поля)

| Поле в ответе API | Тип | Пример | Поле в таблице |
|---|---|---|---|
| `accession` | string | `A0A087X1C5` | `accession` |
| `id` | string | `CP2D7_HUMAN` | `entry_name` |
| `protein.recommendedName.fullName.value` | string | `Cytochrome P450 2D7` | `protein_name` |
| `protein.recommendedName.ecNumber[].value` | array of string | `["1.14.14.1"]` | `ec_numbers` |
| `gene[].name.value` | array of string | `["CYP2D7"]` | `gene_names` |
| `organism.taxonomy` | integer | `9606` | `taxon_id` |
| `organism.names[type=scientific].value` | string | `Homo sapiens` | `organism` |
| `info.type` | string | `Swiss-Prot` | `reviewed` (`true` для Swiss-Prot) |
| `sequence.length` | integer | `515` | `sequence_length` |
| `sequence.mass` | integer | `57489` | `mass` |
| `sequence.sequence` | string | `MGLEALVPLAMIVA...` | `sequence` |
| `keywords[].value` | array of string | `["Heme", "Iron"]` | `keywords` |

---

## 2. Целевая таблица

```sql
CREATE SCHEMA IF NOT EXISTS stg;

CREATE TABLE IF NOT EXISTS stg.proteins (
    accession       VARCHAR(20) PRIMARY KEY,
    entry_name      VARCHAR(20) NOT NULL,
    protein_name    TEXT NOT NULL,
    gene_names      TEXT,
    organism        TEXT NOT NULL,
    taxon_id        INTEGER NOT NULL,
    sequence_length INTEGER NOT NULL CHECK (sequence_length > 0),
    mass            INTEGER CHECK (mass > 0),
    sequence        TEXT NOT NULL,
    reviewed        BOOLEAN NOT NULL,
    is_isoform      BOOLEAN NOT NULL,
    ec_numbers      TEXT,
    keywords        TEXT,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

| Поле | Тип | Ограничения | Описание |
|---|---|---|---|
| `accession` | `VARCHAR(20)` | PK | UniProtKB accession; у изоформ суффикс `-N` |
| `entry_name` | `VARCHAR(20)` | NOT NULL | Уникальное имя записи (`CP1A1_HUMAN`) |
| `protein_name` | `TEXT` | NOT NULL | Рекомендованное название |
| `gene_names` | `TEXT` | — | Гены через запятую |
| `organism` | `TEXT` | NOT NULL | Научное название организма |
| `taxon_id` | `INTEGER` | NOT NULL | Таксономический ID (9606) |
| `sequence_length` | `INTEGER` | NOT NULL, `> 0` | Длина последовательности |
| `mass` | `INTEGER` | `> 0` или NULL | Молекулярная масса, Да |
| `sequence` | `TEXT` | NOT NULL | Аминокислотная последовательность |
| `reviewed` | `BOOLEAN` | NOT NULL | Swiss-Prot (курируемая запись) |
| `is_isoform` | `BOOLEAN` | NOT NULL | Признак изоформы |
| `ec_numbers` | `TEXT` | — | EC-номера через запятую |
| `keywords` | `TEXT` | — | Ключевые слова UniProt |
| `loaded_at` | `TIMESTAMPTZ` | NOT NULL, `now()` | Время последней загрузки строки |

DDL лежит в [`init/init.sql`](init/init.sql) и выполняется PostgreSQL при первом
создании базы в пустом томе.

---

## 3. Docker-инфраструктура

Один сервис — целевая БД. Источник внешний, дополнительная инфраструктура не нужна.

- Образ с фиксированной версией: `postgres:15` (не `latest`).
- `healthcheck` через `pg_isready` каждые 5 секунд, 20 попыток.
- Именованный том `pg_data` — данные переживают `docker compose down`.
- Порт опубликован только на localhost: `127.0.0.1:15432 → 5432`.
- Логин, пароль и имя базы берутся из `.env`; `.env` исключён из Git.
- `init/init.sql` монтируется в `/docker-entrypoint-initdb.d` и создаёт схему и таблицу.

Параметры из `.env`:

| Переменная | Значение | Назначение |
|---|---|---|
| `POSTGRES_HOST` | `localhost` | Хост для подключения с ноутбука |
| `POSTGRES_PORT` | `15432` | Внешний порт |
| `POSTGRES_DB` | `raw_data` | База |
| `POSTGRES_USER` | `de_user` | Пользователь |
| `POSTGRES_PASSWORD` | `de_password` | Пароль (только локально) |
| `API_BASE_URL` | `https://www.ebi.ac.uk/proteins/api/proteins` | Endpoint |
| `API_QUERY` | `cytochrome P450` | Поисковый запрос |
| `API_TAXID` | `9606` | Homo sapiens |
| `API_REVIEWED` | `true` | Только Swiss-Prot |
| `API_PAGE_SIZE` | `100` | Размер страницы |
| `API_TIMEOUT` | `30` | Таймаут запроса, с |
| `API_RETRIES` | `3` | Число попыток |
| `API_MAX_PAGES` | `20` | Защита от бесконечной пагинации |

---

## 4. Архитектура пайплайна

```mermaid
flowchart LR
    subgraph Host["Ноутбук / Python 3.11"]
        A["EBI Proteins API<br/>protein=cytochrome P450<br/>taxid=9606, reviewed=true"] -->|"requests<br/>offset / size"| B["Extract<br/>JSON-страницы"]
        B --> C["Transform<br/>flatten, валидация, dedupe"]
    end
    C -->|"execute_values<br/>ON CONFLICT (accession) DO UPDATE"| D[("PostgreSQL 15<br/>stg.proteins")]
    D --> E["Verify<br/>count(*), выборка, статистика"]
```

Текстовая версия: **REST API → (pandas: Extract → Transform) → `stg.proteins` в PostgreSQL →
проверка SQL-запросами**.

### Структура репозитория

Эта папка (`hw_1/`) — домашнее задание №1. В корне репозитория лежит README-оглавление,
а ДЗ2 находится в соседней папке `hw_2/`.

```text
hw_1/
├── README.md
├── .gitignore
├── .env.example
├── docker-compose.yml
├── init/
│   └── init.sql
├── notebooks/
│   └── etl.ipynb
├── docs/
│   └── result.png
└── requirements.txt
```

---

## 5. Как запустить

**Нужно:** Docker Desktop с Linux containers, Python 3.10+ (проверено на 3.11), Git
и доступ в интернет — данные забираются из API.

```bash
# 1. Клонировать репозиторий и перейти в папку ДЗ1
git clone https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW.git
cd HSE_AI_Introduction_to_Data_Engineering_HW/hw_1

# 2. Создать .env из шаблона
cp .env.example .env            # Windows PowerShell: Copy-Item .env.example .env

# 3. Поднять PostgreSQL
docker compose up -d
docker compose ps               # ожидаем статус "Up (healthy)"

# 4. Создать окружение и поставить зависимости
python3 -m venv .venv           # Windows: py -3.11 -m venv .venv
source .venv/bin/activate       # Windows: .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# 5. Запустить ноутбук
jupyter lab notebooks/etl.ipynb
```

В открывшемся ноутбуке: **Kernel → Restart & Run All**. Ноутбук выполняется сверху вниз
без ручных правок; все параметры берутся из `.env`.

**Проверка результата** (после выполнения ноутбука):

```bash
docker compose exec postgres psql -U de_user -d raw_data -c "SELECT count(*) FROM stg.proteins;"
```

Ожидаемый результат:

```text
 count
-------
   104
(1 row)
```

Число записей зафиксировано на 2026-12-07. UniProt обновляется, поэтому при запуске позже
`count(*)` может отличаться на несколько строк — это нормально. Важнее, что пайплайн
отрабатывает и повторная загрузка не создаёт дублей.

Дополнительно:

```sql
SELECT is_isoform, count(*) AS proteins
FROM stg.proteins
GROUP BY is_isoform
ORDER BY is_isoform;

SELECT accession, protein_name, sequence_length, ec_numbers
FROM stg.proteins
ORDER BY accession
LIMIT 5;
```

**Остановка:** `docker compose down` (данные в томе `pg_data` сохраняются).
Полный сброс с повторной инициализацией схемы: `docker compose down -v`.

---

## 6. Результат

Скриншот ноутбука после выполнения (лог Extract → Load и последняя ячейка проверки):

![Результат выполнения ноутбука](docs/result.png)

Вывод последней ячейки:

```text
Всего строк в stg.proteins: 104
```

Разрез по изоформам:

| is_isoform | proteins | min_len | avg_len | max_len |
|---|---:|---:|---:|---:|
| false | 61 | 118 | 495.1 | 677 |
| true | 43 | 102 | 378.1 | 579 |

Самые частые EC-номера:

| ec_numbers | proteins |
|---|---:|
| 1.14.14.1 | 42 |
| 1.14.14.- | 10 |
| 1.14.13.- | 7 |
| 5.3.99.5 | 4 |
| 1.14.14.25 | 3 |

---

## 7. Идемпотентность

Загрузка идёт через `INSERT ... ON CONFLICT (accession) DO UPDATE`:

- повторный запуск обновляет существующие строки, но **не добавляет новые**;
- после двух прогонов подряд `count(*) = 104`, дублей по `accession` нет;
- `loaded_at` обновляется при каждой загрузке — видно, что строка перезаписалась;
- изоформы не схлопываются: у них разные accession и флаг `is_isoform = true`.

Проверка, выполненная при подготовке работы:

```sql
SELECT count(*) AS rows,
       count(DISTINCT accession) AS distinct_ids
FROM stg.proteins;
```

```text
 rows | distinct_ids
------+--------------
  104 |          104
```

---

## 8. Что можно улучшить

- **Инкрементальная загрузка** по `info.modified`: забирать только записи, изменённые после последней загрузки.
- **Пагинация по `Link: rel="next"`** вместо ручного `offset += size` — устойчивее к смене размера страницы.
- **Кэширование ответов** (ETag/If-None-Match) и сохранение сырого JSON в S3/MinIO как landing-слой.
- **Слои хранилища**: dbt-модели `stg → dds → dm` и тесты `unique`/`not_null`/`relationships`.
- **Оркестрация**: запуск в Apache Airflow по расписанию с алертами.
- **Качество данных**: проверка длины, алфавита, дублей и ссылочной целостности (dbt tests / Great Expectations).
- **Наблюдаемость**: логи в файл/ELK, метрики длительности страниц и числа отброшенных записей.
- **Секреты**: при появлении API-ключа — Docker secrets / vault вместо `.env`.
- **Тесты и CI**: `nbconvert --execute` и SQL-проверки в GitHub Actions на каждый push.
- **Декомпозиция**: вынести Extract/Transform/Load в Python-модули и покрыть unit-тестами.
