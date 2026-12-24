"""Superset configuration (docker/superset.Dockerfile bakes it in).

Data access is Trino's job, not Superset's: the Trino connection impersonates
the logged-in user, so masks, row filters and denials apply per person
(infra/trino/build_rules.py). Superset roles only decide which dashboards
someone can open.
"""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DATABASE_URI"]
REDIS_URL = os.environ.get("SUPERSET_REDIS_URL", "redis://superset-redis:6379/0")

# Cached query results expire well inside the 15-minute logical-erasure target
# (docs/design.md), so an erased record cannot be served from cache after it
# is gone from the lake.
CACHE_TTL_SECONDS = 600


def _redis(prefix: str, timeout: int = CACHE_TTL_SECONDS) -> dict:
    return {
        "CACHE_TYPE": "RedisCache",
        "CACHE_DEFAULT_TIMEOUT": timeout,
        "CACHE_KEY_PREFIX": prefix,
        "CACHE_REDIS_URL": REDIS_URL,
    }


CACHE_CONFIG = _redis("superset_")
DATA_CACHE_CONFIG = _redis("superset_data_")
FILTER_STATE_CACHE_CONFIG = _redis("superset_filter_", 86400)
EXPLORE_FORM_DATA_CACHE_CONFIG = _redis("superset_explore_", 86400)
RATELIMIT_STORAGE_URI = REDIS_URL

FEATURE_FLAGS = {
    "DASHBOARD_RBAC": True,
    # Required with impersonation: without it the results cache is keyed by
    # query only, and the first viewer's unmasked results are served to every
    # later viewer of the same chart. (Off by default in Superset; found by
    # tests/test_superset.py.) The database also sets per_user_caching.
    "CACHE_IMPERSONATION": True,
}
# No CSV or Excel export of raw rows: dashboards are for aggregates.
ROW_LIMIT = 10000
SQL_MAX_ROW = 10000
