"""Настройки локального Superset для ДЗ3: синхронные запросы без Celery."""
import os
from urllib.parse import quote_plus

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "hw3-local-demo-secret-change-for-public-deployment-2026")
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://"
    f"{quote_plus(os.environ.get('POSTGRES_USER', 'de_user'))}:"
    f"{quote_plus(os.environ.get('POSTGRES_PASSWORD', 'de_password'))}"
    "@postgres:5432/superset"
)
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False
ENABLE_PROXY_FIX = True
LOAD_EXAMPLES = False
SQLLAB_TIMEOUT = 120
SUPERSET_WEBSERVER_TIMEOUT = 120
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
FEATURE_FLAGS = {"ENABLE_TEMPLATE_PROCESSING": False}
LANGUAGES = {"en": {"flag": "us", "name": "English"}}
