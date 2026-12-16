"""Готовим Superset для ДЗ3: подключение, datasets, метрики, карточки и фильтры.

Запуск: docker compose exec superset python /app/pythonpath/setup_bi.py
Скрипт идемпотентен по slug дашборда: повторный запуск ничего не дублирует.
"""
import json
import os
from urllib.parse import quote_plus

from superset.app import create_app
from superset import db, security_manager

TITLE = "P450 — витрина и динамика каталога"
SLUG = "hw3-p450-mart"
DATABASE_NAME = "ДЗ3 — витрина P450"

# Метрики одинаковы для обоих dataset: агрегируем по семантике показателя.
METRICS = [
    ("proteins", "Белков, шт.", "SUM(proteins)", ",.0f"),
    ("isoforms", "Изоформ, шт.", "SUM(isoforms)", ",.0f"),
    ("share_isoforms", "Доля изоформ, %", "SUM(isoforms)::numeric / NULLIF(SUM(proteins), 0)", ".1%"),
    ("avg_sequence_length", "Средняя длина, а.о.",
     "SUM(total_sequence_length)::numeric / NULLIF(SUM(proteins), 0)", ",.1f"),
    ("avg_mass", "Средняя масса, Да",
     "SUM(total_mass)::numeric / NULLIF(SUM(proteins_with_mass), 0)", ",.0f"),
]


def main():
    app = create_app()
    with app.app_context():
        from superset.models.core import Database
        from superset.connectors.sqla.models import SqlaTable, SqlMetric
        from superset.models.slice import Slice
        from superset.models.dashboard import Dashboard

        admin = security_manager.find_user(
            username=os.environ.get("SUPERSET_ADMIN_USERNAME", "teacher"))
        if not admin:
            raise RuntimeError("Сначала выполните docker compose run --rm superset-init")

        existing = db.session.query(Dashboard).filter_by(slug=SLUG).one_or_none()
        if existing:
            print(f"Дашборд уже существует: /superset/dashboard/{SLUG}/ (id={existing.id})")
            return

        # Подключение только на чтение витрины, под пользователем bi_reader.
        database = db.session.query(Database).filter_by(database_name=DATABASE_NAME).one_or_none()
        if database is None:
            database = Database(database_name=DATABASE_NAME, expose_in_sqllab=True)
            database.sqlalchemy_uri = (
                "postgresql+psycopg2://"
                f"{quote_plus(os.environ.get('BI_USER', 'bi_reader'))}:"
                f"{quote_plus(os.environ.get('BI_PASSWORD', 'bi_password'))}"
                f"@postgres:5432/{quote_plus(os.environ.get('POSTGRES_DB', 'p450_dm'))}"
            )
            db.session.add(database)
            db.session.flush()

        datasets = {}
        for table_name, description in (
            ("ec_snapshot_stats", "Витрина as_of_date × EC-класс: белки, изоформы, длины и массы."),
            ("ec_latest_stats", "Тот же состав, только актуальный срез as_of (для KPI)."),
        ):
            dataset = db.session.query(SqlaTable).filter_by(
                database_id=database.id, schema="dm", table_name=table_name).one_or_none()
            if dataset is None:
                dataset = SqlaTable(database=database, schema="dm", table_name=table_name,
                                    owners=[admin], main_dttm_col="as_of_date")
                db.session.add(dataset)
                db.session.flush()
            dataset.fetch_metadata()
            dataset.main_dttm_col = "as_of_date"
            dataset.description = description
            for name, label, expression, fmt in METRICS:
                metric = next((m for m in dataset.metrics if m.metric_name == name), None)
                if metric is None:
                    metric = SqlMetric(metric_name=name, table=dataset)
                    db.session.add(metric)
                metric.verbose_name = label
                metric.expression = expression
                metric.d3format = fmt
            db.session.flush()
            datasets[table_name] = dataset

        snap = datasets["ec_snapshot_stats"]
        latest = datasets["ec_latest_stats"]

        def common(dataset):
            return {
                "datasource": f"{dataset.id}__table",
                "time_range": "No filter",
                "granularity_sqla": "as_of_date",
                "adhoc_filters": [],
                "row_limit": 1000,
            }

        specs = [
            ("KPI — белков P450 в актуальном срезе, шт.", "big_number_total", latest,
             {"metric": "proteins", "y_axis_format": ",.0f"}),
            ("Динамика числа белков по снимкам", "echarts_timeseries_line", snap,
             {"metrics": ["proteins"], "x_axis": "as_of_date", "time_grain_sqla": "P1D",
              "groupby": [], "y_axis_format": ",.0f",
              "x_axis_title": "Срез (as_of)", "y_axis_title": "Белков, шт."}),
            ("Сравнение EC-классов, белков", "echarts_timeseries_bar", snap,
             {"metrics": ["proteins"], "x_axis": "ec_class", "groupby": [], "order_desc": True,
              "y_axis_format": ",.0f",
              "x_axis_title": "EC-класс", "y_axis_title": "Белков, шт."}),
            ("Доля изоформ по EC-классам, %", "echarts_timeseries_bar", snap,
             {"metrics": ["share_isoforms"], "x_axis": "ec_class", "groupby": [], "order_desc": True,
              "y_axis_format": ".1%",
              "x_axis_title": "EC-класс", "y_axis_title": "Доля изоформ, %"}),
        ]

        charts = []
        for name, kind, dataset, options in specs:
            chart = db.session.query(Slice).filter_by(
                slice_name=name, datasource_id=dataset.id, datasource_type="table").first()
            if chart is None:
                chart = Slice(slice_name=name, datasource_id=dataset.id,
                              datasource_type="table", owners=[admin])
                db.session.add(chart)
            chart.viz_type = kind
            chart.description = "ДЗ3: витрина P450 из сохранённой выборки ODS/DDS ДЗ2."
            chart.params = json.dumps({**common(dataset), "viz_type": kind, **options},
                                      ensure_ascii=False)
            db.session.flush()
            charts.append(chart)

        positions = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
            "GRID_ID": {"id": "GRID_ID", "type": "GRID",
                        "children": ["ROW-1", "ROW-2"], "parents": ["ROOT_ID"]},
            "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITLE}},
        }
        layout = [(1, [(charts[0], 4), (charts[1], 8)]), (2, [(charts[2], 6), (charts[3], 6)])]
        for row, row_charts in layout:
            row_id = f"ROW-{row}"
            ids = [f"CHART-{c.id}" for c, _ in row_charts]
            positions[row_id] = {"id": row_id, "type": "ROW", "children": ids,
                                 "parents": ["ROOT_ID", "GRID_ID"],
                                 "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            for chart, width in row_charts:
                chart_id = f"CHART-{chart.id}"
                positions[chart_id] = {
                    "id": chart_id, "type": "CHART", "children": [],
                    "parents": ["ROOT_ID", "GRID_ID", row_id],
                    "meta": {"chartId": chart.id, "sliceName": chart.slice_name,
                             "uuid": str(chart.uuid), "width": width, "height": 50}}

        # Фильтр среза не применяется к KPI (там всегда актуальный срез), фильтр
        # EC-класса применяется ко всем карточкам, включая KPI.
        scope_snap = {"rootPath": ["ROOT_ID"], "excluded": [f"CHART-{charts[0].id}"]}
        scope_all = {"rootPath": ["ROOT_ID"], "excluded": []}
        filters = [
            {"id": "NATIVE_FILTER-as-of", "name": "Срез (as_of)", "filterType": "filter_select",
             "targets": [{"datasetId": snap.id, "column": {"name": "as_of_date"}}],
             "scope": scope_snap, "cascadeParentIds": [], "controlValues": {
                 "multiSelect": True, "enableEmptyFilter": False,
                 "defaultToFirstItem": False, "searchAllOptions": False},
             "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
             "type": "NATIVE_FILTER"},
            {"id": "NATIVE_FILTER-ec-class", "name": "EC-класс", "filterType": "filter_select",
             "targets": [
                 {"datasetId": snap.id, "column": {"name": "ec_class"}},
                 {"datasetId": latest.id, "column": {"name": "ec_class"}},
             ],
             "scope": scope_all, "cascadeParentIds": [], "controlValues": {
                 "multiSelect": True, "enableEmptyFilter": False,
                 "defaultToFirstItem": False, "searchAllOptions": False},
             "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
             "type": "NATIVE_FILTER"},
        ]

        dashboard = Dashboard(
            dashboard_title=TITLE, slug=SLUG, published=True, owners=[admin], slices=charts,
            position_json=json.dumps(positions, ensure_ascii=False),
            json_metadata=json.dumps({"native_filter_configuration": filters,
                                      "color_scheme": "supersetColors",
                                      "refresh_frequency": 0}, ensure_ascii=False))
        db.session.add(dashboard)
        db.session.commit()
        print(f"ГОТОВО: /superset/dashboard/{SLUG}/; "
              f"datasets={snap.id},{latest.id}; {len(charts)} карточки и {len(filters)} фильтра")


if __name__ == "__main__":
    main()
