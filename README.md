# Введение в Data Engineering — домашние задания

> **Курс:** «Введение в Data Engineering»
>
> **Программа:** Магистратура «Искусственный интеллект»
>
> **Студент:** Козин Максим Сергеевич
>
> **Репозиторий:** [github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW](https://github.com/mskozin/HSE_AI_Introduction_to_Data_Engineering_HW)
>
> **ИИ-ассистент:** задания выполнялись с консультациями DeepSeek — ассистент помогал с кодом, отладкой, проверками и оформлением README.

Каждое задание лежит в отдельной папке и самодостаточно: свой `docker-compose.yml`,
`.env.example`, README с описанием источника, слоёв, запуска и evidence.

## Домашние задания

| # | Тема | Папка | Стек |
|---|---|---|---|
| **ДЗ1** | Первый ETL-пайплайн: цитохромы P450 человека из REST API → PostgreSQL | [`hw_1/`](hw_1/README.md) | Python 3.11, pandas, psycopg2, PostgreSQL 15, Docker Compose |
| **ДЗ2** | Airflow-пайплайн: слои STG/ODS/DDS, инкрементальная загрузка, SCD2, dbt | [`hw_2/`](hw_2/README.md) | Apache Airflow 2.11, dbt 1.9, PostgreSQL 15, Docker Compose |
| **ДЗ3** | Аналитическая витрина P450 и дашборд в Superset | [`hw_3/`](hw_3/README.md) | dbt 1.9, PostgreSQL 15, Apache Superset 6.0.0, Docker Compose |

## Быстрые ссылки

- ДЗ1: [README](hw_1/README.md) · [ноутбук](hw_1/notebooks/etl.ipynb) · [init.sql](hw_1/init/init.sql)
- ДЗ2: [README](hw_2/README.md) · [DAG](hw_2/dags/proteins_p450_etl.py) · [dbt-проект](hw_2/dbt) · [evidence](hw_2/evidence)
- ДЗ3: [README](hw_3/README.md) · [dbt-модели](hw_3/dbt/models) · [setup_bi.py](hw_3/superset/setup_bi.py) · [evidence](hw_3/evidence)

## Порты локальных стендов

| Задание | Сервис | Адрес |
|---|---|---|
| ДЗ1 | PostgreSQL | `localhost:15432` |
| ДЗ2 | PostgreSQL с данными | `localhost:25432` |
| ДЗ2 | Airflow UI | `http://localhost:28080` |
| ДЗ2 | метаданные Airflow | `localhost:25433` |
| ДЗ3 | PostgreSQL с сохранённой выборкой ODS/DDS | `localhost:35432` |
| ДЗ3 | Superset UI | `http://localhost:38080` |

Порты разных заданий не пересекаются, поэтому стенды можно держать одновременно.
