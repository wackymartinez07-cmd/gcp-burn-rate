import base64
import hashlib
import json
import math
import os
from datetime import datetime, timedelta, timezone
from urllib.parse import quote, urlencode

import pytest

from sandbox import GCP, api, output, request
from src import drill
from src.model import bucket, encode, score, trailing, validate
from src.store import owned_bucket


PREFIX = 'burn-rate/'


def object_url(key):
    return f"{GCP}/storage/v1/b/{quote(output('bucket'), safe='')}/o/{quote(PREFIX + key, safe='')}"


def read_object(key):
    status, body, _ = request('GET', object_url(key) + '?alt=media')
    assert status in (200, 404)
    return None if status == 404 else json.loads(body)


def generation(key):
    return api('GET', object_url(key))['generation']


def listed(prefix):
    found = []
    token = None
    while True:
        params = {'prefix': PREFIX + prefix}
        if token:
            params['pageToken'] = token
        url = f"{GCP}/storage/v1/b/{quote(output('bucket'), safe='')}/o?{urlencode(params)}"
        page = api('GET', url)
        found.extend(item['name'] for item in page.get('items', []))
        token = page.get('nextPageToken')
        if not token:
            return found


def measured(service, boundary, size):
    end = datetime.strptime(boundary, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
    found = []
    for offset in range(size, 0, -1):
        minute = (end - timedelta(minutes=offset)).strftime('%Y-%m-%dT%H:%M:00Z')
        document = read_object(f'minutes/{service}/{minute}.json')
        found.append(None if document is None else document['bucket'])
    if any(item is None for item in found):
        return None
    total = sum(item['total'] for item in found)
    if total == 0:
        return None
    errors = sum(item['errors'] for item in found)
    return {'total': total, 'errors': errors, 'burn': errors * 1000 / total}


def assert_windows(service, boundary, result):
    for label, size in [('5m', 5), ('60m', 60)]:
        actual = measured(service, boundary, size)
        reported = result['windows'][label]
        if actual is None:
            assert reported is None
        else:
            assert {k: reported[k] for k in actual} == actual


def metrics():
    status, body, _ = request('GET', 'http://127.0.0.1:8080/healthz')
    assert status == 200
    status, body, _ = request('GET', 'http://127.0.0.1:8080/metrics')
    assert status == 200
    return {name: float(value) for name, value in (line.split(' ', 1) for line in body.decode().splitlines())}


def assert_metrics(service, boundary):
    actual = metrics()
    assert set(actual) == {'incident_pages_total', 'slo_burn_ratio{window="5m"}',
                           'slo_burn_ratio{window="60m"}'}
    assert actual['incident_pages_total'] == len(listed('pages/'))
    for label, size in [('5m', 5), ('60m', 60)]:
        assert math.isclose(actual[f'slo_burn_ratio{{window="{label}"}}'],
                            measured(service, boundary, size)['burn'])


def test_phase_drill():
    seen = set()
    evidence = {}

    def observe(stage, data):
        seen.add(stage)
        service = data.get('service')
        boundary = data.get('boundary')
        if stage == 'healthy':
            assert len(listed(f'minutes/{service}/')) == 60
            assert_windows(service, boundary, data['result'])
            assert read_object(f'states/{service}.json')['status'] == 'CLOSED'
            assert not listed('pages/')
            assert_metrics(service, boundary)
        elif stage == 'replay':
            assert data['killed_message_id'] == data['redelivered_message_id']
            document = read_object(f'minutes/{service}/{data["minute"]}.json')
            assert document['bucket'] == data['record']
            assert base64.b64decode(document['source']) == encode(data['record'])
            assert len(listed(f'minutes/{service}/')) == 1
        elif stage == 'ingested':
            assert len(listed(f'minutes/{service}/')) == 60
            for record in data['records']:
                document = read_object(f'minutes/{service}/{record["minute"]}.json')
                assert document['bucket'] == record
                assert base64.b64decode(document['source']) == encode(record)
            paths = listed('quarantine/')
            assert len(paths) == data['quarantine_count'] == 8
            reasons = []
            conflicts = []
            for path in paths:
                item = read_object(path[len(PREFIX):])
                raw = base64.b64decode(item['data'])
                assert item['sha256'] == hashlib.sha256(raw).hexdigest()
                assert path.endswith(hashlib.sha256(item['message_id'].encode()).hexdigest() + '.json')
                reasons.append(item['reason'])
                if item['reason'] == 'conflict':
                    conflicts.append(raw)
            assert reasons.count('conflict') == 2 and reasons.count('invalid') == 6
            assert any(json.loads(raw)['errors'] == 3 for raw in conflicts)
            assert any(json.loads(raw) == data['records'][-1] and raw != encode(data['records'][-1])
                       for raw in conflicts)
        elif stage == 'pending':
            state = read_object(f'states/{service}.json')
            assert state['status'] == 'OPEN' and state['pending']
            evidence['generation'] = generation(f'states/{service}.json')
            assert not listed('pages/')
        elif stage == 'pending_intent':
            state = read_object(f'states/{service}.json')
            assert state['status'] == 'OPEN' and state['pending']
            assert generation(f'states/{service}.json') == evidence['generation']
            assert read_object(f'pages/{service}/1.json') == {'service': service, 'incident': 1}
            evidence['intent_generation'] = generation(f'pages/{service}/1.json')
            assert len(listed('pages/')) == 1
        elif stage == 'opened':
            state = read_object(f'states/{service}.json')
            assert state['status'] == 'OPEN' and not state['pending']
            assert state['number'] == 1 and generation(f'states/{service}.json') != evidence['generation']
            assert read_object(f'pages/{service}/1.json') == {'service': service, 'incident': 1}
            assert generation(f'pages/{service}/1.json') == evidence['intent_generation']
            assert len(listed('pages/')) == 1
            assert_windows(service, boundary, data['result'])
            assert_metrics(service, boundary)
        elif stage == 'open_gap':
            assert read_object(f'states/{service}.json')['status'] == 'OPEN'
            assert_windows(service, boundary, data['result'])
            assert data['result']['outcome'] == 'NO_DATA'
            assert metrics() == {'incident_pages_total': 1.0}
        elif stage == 'zero_open':
            assert read_object(f'states/{service}.json')['status'] == 'OPEN'
            assert_windows(service, boundary, data['result'])
            assert measured(service, boundary, 5) is None
            assert measured(service, boundary, 60)['burn'] == 20
            assert metrics() == {'incident_pages_total': 1.0, 'slo_burn_ratio{window="60m"}': 20.0}
        elif stage == 'closed':
            assert read_object(f'states/{service}.json')['status'] == 'CLOSED'
            assert_windows(service, boundary, data['result'])
            assert measured(service, boundary, 5)['burn'] == 0
            assert measured(service, boundary, 60)['burn'] > 14.4
            assert len(listed('pages/')) == 1
        elif stage == 'stale':
            state = read_object(f'states/{service}.json')
            assert state['status'] == 'CLOSED' and state['boundary'] == data['current_boundary']
            assert data['result']['outcome'] == 'STALE'
            assert_windows(service, boundary, data['result'])
            assert measured(service, boundary, 5)['burn'] == 20
            assert len(listed('pages/')) == 1
            assert_metrics(service, data['current_boundary'])
        elif stage == 'edge_cases':
            for name, result in data['results'].items():
                assert_windows(name, boundary, result)
                assert read_object(f'states/{name}.json')['status'] == 'CLOSED'
            assert measured('equality', boundary, 5)['burn'] == 14.4
            assert measured('equality', boundary, 60)['burn'] == 14.4
            assert measured('single', boundary, 5)['burn'] == 4
            assert measured('gap', boundary, 5) is not None and measured('gap', boundary, 60) is None
            assert measured('zero', boundary, 5) is None and measured('zero', boundary, 60) is None
            assert len(listed('pages/')) == 1
        elif stage == 'late':
            assert len(listed(f'minutes/{service}/')) == 60
            assert_windows(service, boundary, data['result'])
            assert measured(service, boundary, 60)['burn'] == 0
            state = read_object(f'states/{service}.json')
            assert state['status'] == 'CLOSED' and state['boundary'] == boundary
            assert len(listed('pages/')) == 1
        elif stage == 'final':
            assert len(listed(f'minutes/{service}/')) == data['expected_records'] == 70
            assert_windows(service, boundary, data['result'])
            assert_metrics(service, boundary)

    phase = os.environ['LAB_PHASE']
    assert phase in ('healthy', 'incident')
    if phase == 'healthy':
        drill.healthy(observe)
        assert seen == {'healthy'}
    else:
        drill.incident(observe)
        assert seen == {'replay', 'ingested', 'pending', 'pending_intent', 'opened', 'open_gap',
                        'zero_open', 'closed', 'stale', 'edge_cases', 'late', 'final'}


def test_bucket_validation_and_canonicalization():
    row = bucket('api', '2025-01-01T00:00:00Z', 10, 1)
    value, canonical = validate(json.dumps(row, indent=2).encode())
    assert value == row and canonical == encode(row)
    for change in ({'errors': -1}, {'total': -1}, {'errors': 11}, {'errors': True},
                   {'total': 1.5}, {'id': 'other'}, {'minute': '2025-01-01T00:00:30Z'}):
        with pytest.raises(ValueError):
            validate(encode(dict(row, **change)))


def test_foreign_bucket_is_refused_before_use():
    run = 'a' * 16
    assert owned_bucket('gbr' + run, run) == 'gbr' + run
    for foreign in ('other' + run, 'gbr' + 'b' * 16, 'gbr' + run + '-extra'):
        with pytest.raises(AssertionError, match='foreign bucket'):
            owned_bucket(foreign, run)


def test_strict_threshold_and_no_data():
    assert score([{'total': 10000, 'errors': 144}])['burn'] == 14.4
    assert not score([{'total': 10000, 'errors': 144}])['above']
    assert score([{'total': 10000, 'errors': 145}])['above']
    assert score([None, {'total': 100, 'errors': 0}]) is None
    assert score([{'total': 0, 'errors': 0}]) is None
    assert trailing('2025-01-01T01:00:00Z', 2) == ['2025-01-01T00:58:00Z', '2025-01-01T00:59:00Z']
