"""AtmoSync's shared Superset web, worker, and scheduler configuration."""

import os

from flask_caching.backends.filesystemcache import FileSystemCache
from sqlalchemy.engine import URL


def required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Required environment variable {name} is missing")
    return value


SECRET_KEY = required("SUPERSET_SECRET_KEY")
SQLALCHEMY_DATABASE_URI = URL.create(
    "postgresql+psycopg2",
    username=required("SUPERSET_META_USER"),
    password=required("SUPERSET_META_PASSWORD"),
    host=os.getenv("SUPERSET_META_HOST", "superset-db"),
    port=int(os.getenv("SUPERSET_META_PORT", "5432")),
    database=required("SUPERSET_META_DB"),
).render_as_string(hide_password=False)

SUPERSET_REDIS_URL = os.getenv("SUPERSET_REDIS_URL", "redis://superset-redis:6379")


def redis_url(db: int) -> str:
    return f"{SUPERSET_REDIS_URL.rstrip('/')}/{db}"


CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "atmosync_cache_",
    "CACHE_REDIS_URL": redis_url(2),
}
DATA_CACHE_CONFIG = CACHE_CONFIG.copy()
FILTER_STATE_CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 86400,
    "CACHE_KEY_PREFIX": "atmosync_filter_",
    "CACHE_REDIS_URL": redis_url(3),
}
EXPLORE_FORM_DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 86400,
    "CACHE_KEY_PREFIX": "atmosync_explore_",
    "CACHE_REDIS_URL": redis_url(4),
}


class CeleryConfig:
    broker_url = redis_url(0)
    imports = (
        "superset.sql_lab",
        "superset.tasks.scheduler",
        "superset.tasks.thumbnails",
        "superset.tasks.cache",
    )
    result_backend = redis_url(1)
    worker_prefetch_multiplier = 1
    task_acks_late = False


CELERY_CONFIG = CeleryConfig
RESULTS_BACKEND = FileSystemCache("/app/superset_home/sqllab")
RATELIMIT_STORAGE_URI = redis_url(5)
WEBDRIVER_BASEURL = "http://superset:8090/"
WEBDRIVER_BASEURL_USER_FRIENDLY = f"http://localhost:{os.getenv('SUPERSET_PORT', '8090')}/"
ALERT_REPORTS_NOTIFICATION_DRY_RUN = True
SQLLAB_CTAS_NO_LIMIT = False

# Native Superset geographic charts use MapLibre with public OpenStreetMap tiles.
DEFAULT_MAP_RENDERER = "maplibre"
DECKGL_BASE_MAP = [
    ["https://tile.openstreetmap.org/{z}/{x}/{y}.png", "OpenStreetMap"],
]

# AtmoSync product identity for the Superset navigation, browser title, and
# browser tab. Superset 6 renders the logo through theme tokens.
APP_NAME = "AtmoSync Analytics"
APP_ICON = "/static/assets/images/atmosync-logo.svg"
LOGO_TARGET_PATH = "/superset/dashboard/atmosync-live-container-monitoring/"
LOGO_TOOLTIP = APP_NAME
FAVICONS = [
    {
        "href": "/static/assets/images/atmosync-mark.svg",
        "type": "image/svg+xml",
        "rel": "icon",
    }
]

BRAND_TOKENS = {
    "brandAppName": APP_NAME,
    "brandLogoUrl": APP_ICON,
    "brandLogoAlt": APP_NAME,
    "brandLogoHref": LOGO_TARGET_PATH,
    "brandLogoHeight": "32px",
    "brandIconMaxWidth": 56,
    "colorPrimary": "#3979D6",
    "colorLink": "#3979D6",
    "colorSuccess": "#16A36A",
    "colorWarning": "#F2A93B",
    "colorError": "#DC4C4C",
}
THEME_DEFAULT = {"token": BRAND_TOKENS.copy(), "algorithm": "default"}
THEME_DARK = {
    "token": {
        **BRAND_TOKENS,
        "brandLogoUrl": "/static/assets/images/atmosync-logo-dark.svg",
    },
    "algorithm": "dark",
}

FEATURE_FLAGS = {
    "ALERT_REPORTS": True,
    "DATASET_FOLDERS": True,
    "ENABLE_EXTENSIONS": True,
    "MOBILE_CONSUMPTION_MODE": True,
    "SEMANTIC_LAYERS": True,
}
