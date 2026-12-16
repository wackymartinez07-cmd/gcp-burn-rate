import base64
import json
import sys
import time

from sandbox import WORK, check, event, metrics

from src import store
from src.model import SERVICE, encode, minute_key, score, trailing, validate


def state_key(service):
    check(SERVICE.fullmatch(service) is not None, 'invalid service')
    return store.PREFIX + f'states/{service}.json'


def state(service):
    key = state_key(service)
    value, generation = store.get_versioned(key)
    if value is None:
        initial = {'service': service, 'status': 'CLOSED', 'number': 0, 'pending': False, 'boundary': None}
        store.put(key, encode(initial), 0)
        value, generation = store.get_versioned(key)
        check(value is not None, 'incident state was not created')
    return value, generation


def reconcile(service, pause_after_intent=False):
    for _ in range(8):
        value, generation = state(service)
        if not value['pending']:
            return value, generation
        check(value['status'] == 'OPEN' and value['number'] > 0, 'invalid pending incident')
        intent = {'service': service, 'incident': value['number']}
        store.create_or_same(store.PREFIX + f'pages/{service}/{value["number"]}.json', intent)
        if pause_after_intent:
            hold(service)
        value['pending'] = False
        if store.put(state_key(service), encode(value), generation) is not None:
            return state(service)
    raise RuntimeError('incident state kept changing during intent reconciliation')


def read_window(service, boundary):
    records = []
    for minute in trailing(boundary, 60):
        raw = store.get(store.PREFIX + minute_key(service, minute))
        if raw is None:
            records.append(None)
        else:
            document = json.loads(raw)
            check(set(document) == {'bucket', 'source'}, 'invalid canonical object')
            source = base64.b64decode(document['source'], validate=True)
            value, _ = validate(source)
            check(document['bucket'] == value and encode(document) == raw
                  and value['service'] == service and value['minute'] == minute,
                  'canonical minute object does not match its key or source')
            records.append(value)
    return {'5m': score(records[-5:]), '60m': score(records)}


def hold(service):
    path = WORK / 'burn-controller-held.json'
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps({'service': service}))
    temporary.replace(path)
    sys.stdin.buffer.read(1)
    raise SystemExit(75)


def evaluate(service, boundary, pause=False, pause_after_intent=False):
    started = time.monotonic()
    windows = read_window(service, boundary)
    for _ in range(8):
        current, generation = reconcile(service, pause_after_intent)
        if current['boundary'] is not None and boundary < current['boundary']:
            event('evaluate', 'STALE', started, service=service, boundary=boundary,
                  windows=windows, state=current)
            return {'windows': windows, 'state': current}
        complete = all(windows[window] is not None for window in ('5m', '60m'))
        firing = complete and all(windows[window]['above'] for window in ('5m', '60m'))
        desired = dict(current, boundary=boundary)
        if complete and firing and current['status'] == 'CLOSED':
            desired.update(status='OPEN', number=current['number'] + 1, pending=True)
        elif complete and not firing and current['status'] == 'OPEN':
            desired.update(status='CLOSED', pending=False)
        if desired != current:
            if store.put(state_key(service), encode(desired), generation) is None:
                continue
            if desired['pending'] and pause:
                hold(service)
            current, _ = reconcile(service, pause_after_intent)
        values = {'incident_pages_total': len(store.names('pages/'))}
        for window in ('5m', '60m'):
            if windows[window] is not None:
                values[f'slo_burn_ratio{{window="{window}"}}'] = windows[window]['burn']
        metrics(values)
        event('evaluate', 'complete' if complete else 'NO_DATA', started,
              service=service, boundary=boundary, windows=windows, state=current)
        return {'windows': windows, 'state': current}
    raise RuntimeError('incident state kept changing during evaluation')


if __name__ == '__main__':
    from src.fault import protect_child

    protect_child()
    evaluate(sys.argv[1], sys.argv[2], '--pause-before-intent' in sys.argv[3:],
             '--pause-after-intent' in sys.argv[3:])
