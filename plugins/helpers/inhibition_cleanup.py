"""Bounded optional cleanup via the evidence owner, using the effective DAG policy."""
import os
from pathlib import Path
import time

import requests


def clean_retained_inhibition(*, retention_enabled, retention_days):
    key = Path(os.environ.get('ALERTMANAGER_APIKEY_FILE', '/run/secrets/alertmanager_apikey')).read_text().strip()
    if not key:
        raise ValueError('Inhibition cleanup credential unavailable')
    url = os.environ.get('INHIBITION_CLEANUP_URL',
        'http://alertmanager-middleware:9400/api/v1/alerts/internal/inhibition/cleanup')
    deadline = time.monotonic() + 45
    batches = 0
    with requests.Session() as session:
        for _ in range(20):
            if time.monotonic() >= deadline:
                break
            with session.post(url, json={'retention_enabled': retention_enabled, 'retention_days': retention_days},
                    headers={'X-API-Key': key, 'X-Internal-Service': 'airflow'},
                    timeout=(1, 3), allow_redirects=False, stream=True) as response:
                if response.status_code != 200:
                    raise RuntimeError('Inhibition cleanup unavailable')
                batches += 1
    return {'batches': batches}
