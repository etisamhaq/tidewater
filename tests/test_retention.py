import re
from pathlib import Path

from firehose.maintenance import RETENTION_DAYS

ROOT = Path(__file__).resolve().parents[1]


def test_dbt_and_maintenance_agree_on_event_log_retention():
    project = (ROOT / "dbt" / "dbt_project.yml").read_text()
    m = re.search(r"^\s*event_log_retention_days:\s*(\d+)\s*$", project, re.M)
    assert m, "dbt var event_log_retention_days not found"
    assert int(m.group(1)) == RETENTION_DAYS
