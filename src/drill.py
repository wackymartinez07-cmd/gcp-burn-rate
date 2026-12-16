import base64
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sandbox import api, check, event, request

from src import fault, store
from src.model import bucket, encode, minute_key, moment, timestamp, trailing
from src.producer import endpoint, publish

FIXTURE = Path(__file__).resolve().parents[1] / 'fixtures/buckets.json'


def notify(observer, name, **values):
    if observer:
        observer(name, values)


def rows(service, boundary, counts):
    return [bucket(service, minute, counts['total'], counts['errors'])
            for minute in trailing(boundary, 60)]


def stored(record):
    return encode({'bucket': record, 'source': base64.b64encode(encode(record)).decode()})


def ingest(count):
    return fault.run('src.ingestor', count)


def evaluate(service, boundary):
    result = fault.run('src.controller', service, boundary)
    check(len(result) == 1 and result[0]['phase'] == 'evaluate', 'controller did not return its observation')
    return result[0]


def assert_window(result, window, total, errors):
    value = result['windows'][window]
    check(value is not None and value['total'] == total and value['errors'] == errors,
          f'{window} totals differ from recorded buckets')


def healthy(observer=None):
    config = json.loads(FIXTURE.read_text())
    boundary, service = config['boundary'], config['healthy_service']
    baseline = rows(service, boundary, config['healthy'])
    started = time.monotonic()
    publish(baseline)
    traces = ingest(len(baseline))
    check(sum(t['outcomes']['stored'] for t in traces) == 60, 'healthy buckets were not stored')
    result = evaluate(service, boundary)
    assert_window(result, '5m', 500, 0)
    assert_window(result, '60m', 6000, 0)
    check(result['state']['status'] == 'CLOSED' and not store.names('pages/'), 'healthy traffic paged')
    notify(observer, 'healthy', service=service, boundary=boundary, result=result)
    event('healthy', 'verified', started, buckets=60, pages=0)


def incident(observer=None):
    config = json.loads(FIXTURE.read_text())
    boundary, service = config['boundary'], config['incident_service']
    impact = rows(service, boundary, config['impact'])
    first = impact[-1]
    message_id, = publish([first])
    receipt = fault.kill_at_barrier('src.ingestor', 'burn-ingestor-held.json', 1, '--pause-before-ack')
    recovery = time.monotonic()
    check(receipt['message_id'] == message_id and receipt['outcome'] == 'stored', 'wrong worker fault point')
    check(store.get(store.PREFIX + minute_key(service, first['minute'])) == stored(first),
          'worker died before durable storage')
    api('POST', endpoint('subscription', 'modifyAckDeadline'),
        {'ackIds': [receipt['ack_id']], 'ackDeadlineSeconds': 0})
    replay = ingest(1)
    check(len(replay) == 1 and replay[0]['outcomes']['replay'] == 1
          and replay[0]['message_ids'] == [message_id], 'redelivery did not replay the stored message')
    check(store.get(store.PREFIX + minute_key(service, first['minute'])) == stored(first),
          'redelivery changed the stored minute')
    event('ingestor_recovery', 'verified', recovery, message_id=message_id)
    notify(observer, 'replay', service=service, minute=first['minute'], record=first,
           killed_message_id=message_id, redelivered_message_id=replay[0]['message_ids'][0])

    conflict = dict(first, errors=3)
    invalid = [b'not-json', dict(first, errors=101), dict(first, errors=-1),
               dict(first, total=1.5), dict(first, errors=True), dict(first, id='wrong')]
    # Arrival order is the reverse of event time; replay and conflict follow the durable first minute.
    batch = list(reversed(impact[:-1])) + [first, conflict, json.dumps(first, indent=2).encode()] + invalid
    publish(batch)
    traces = ingest(len(batch))
    totals = {key: sum(row['outcomes'][key] for row in traces)
              for key in ('stored', 'replay', 'conflict', 'invalid')}
    check(totals == {'stored': 59, 'replay': 1, 'conflict': 2, 'invalid': len(invalid)},
          'unexpected ingestion outcomes')
    notify(observer, 'ingested', service=service, boundary=boundary, outcomes=totals,
           records=impact, quarantine_count=len(invalid) + 2)

    held = fault.kill_at_barrier('src.controller', 'burn-controller-held.json',
                                 service, boundary, '--pause-before-intent')
    recovery = time.monotonic()
    check(held['service'] == service, 'wrong controller fault point')
    pending, _ = store.get_versioned(store.PREFIX + f'states/{service}.json')
    check(pending['status'] == 'OPEN' and pending['pending'] and not store.names('pages/'),
          'controller did not stop between state and page intent')
    notify(observer, 'pending', service=service, boundary=boundary)
    held = fault.kill_at_barrier('src.controller', 'burn-controller-held.json',
                                 service, boundary, '--pause-after-intent')
    check(held['service'] == service, 'wrong intent fault point')
    pending, _ = store.get_versioned(store.PREFIX + f'states/{service}.json')
    check(pending['pending'] and len(store.names('pages/')) == 1,
          'controller did not stop after creating its intent')
    notify(observer, 'pending_intent', service=service, boundary=boundary)
    result = evaluate(service, boundary)
    assert_window(result, '5m', 500, 10)
    assert_window(result, '60m', 6000, 120)
    check(result['windows']['5m']['burn'] == 20 and result['windows']['60m']['burn'] == 20,
          'impact was not 20x in both windows')
    check(result['state']['status'] == 'OPEN' and not result['state']['pending']
          and len(store.names('pages/')) == 1, 'restart did not reconcile one page intent')
    event('outbox_recovery', 'verified', recovery, pages=1)
    notify(observer, 'opened', service=service, boundary=boundary, result=result)

    gap_boundary = timestamp(moment(boundary) + timedelta(minutes=1))
    gap = evaluate(service, gap_boundary)
    check(gap['outcome'] == 'NO_DATA' and gap['state']['status'] == 'OPEN', 'missing minute closed an incident')
    notify(observer, 'open_gap', service=service, boundary=gap_boundary, result=gap)

    zero_boundary = timestamp(moment(boundary) + timedelta(minutes=5))
    zero_minutes = [bucket(service, minute, 0, 0) for minute in trailing(zero_boundary, 5)]
    publish(zero_minutes)
    ingest(len(zero_minutes))
    zero_open = evaluate(service, zero_boundary)
    check(zero_open['outcome'] == 'NO_DATA' and zero_open['windows']['5m'] is None
          and zero_open['state']['status'] == 'OPEN', 'zero traffic closed an incident')
    notify(observer, 'zero_open', service=service, boundary=zero_boundary, result=zero_open)

    recovery_boundary = timestamp(moment(boundary) + timedelta(minutes=10))
    healthy_minutes = [bucket(service, minute, **config['healthy'])
                       for minute in trailing(recovery_boundary, 5)]
    publish(healthy_minutes)
    ingest(len(healthy_minutes))
    recovered = evaluate(service, recovery_boundary)
    assert_window(recovered, '5m', 500, 0)
    assert_window(recovered, '60m', 5500, 100)
    check(recovered['state']['status'] == 'CLOSED' and len(store.names('pages/')) == 1,
          'five healthy minutes did not close the incident')
    notify(observer, 'closed', service=service, boundary=recovery_boundary, result=recovered)
    stale = evaluate(service, boundary)
    check(stale['outcome'] == 'STALE' and stale['state']['status'] == 'CLOSED'
          and len(store.names('pages/')) == 1, 'an older evaluation changed the recovered incident')
    notify(observer, 'stale', service=service, boundary=boundary,
           current_boundary=recovery_boundary, result=stale)

    equality = rows('equality', boundary, config['equality'])
    single = rows('single', boundary, config['healthy'])
    single[-1] = dict(single[-1], errors=2)
    isolated = rows('gap', boundary, config['healthy'])
    del isolated[20]
    zero = rows('zero', boundary, {'total': 0, 'errors': 0})
    other = equality + single + isolated + zero
    publish(list(reversed(other)))
    traces = ingest(len(other))
    check(sum(t['outcomes']['stored'] for t in traces) == len(other), 'edge-case buckets were not stored')
    results = {name: evaluate(name, boundary) for name in ('equality', 'single', 'gap', 'zero')}
    eq, one, missing, empty = (results[name] for name in ('equality', 'single', 'gap', 'zero'))
    for window in ('5m', '60m'):
        check(eq['windows'][window]['burn'] == 14.4 and not eq['windows'][window]['above'],
              'threshold equality must not open an incident')
        check(empty['windows'][window] is None, 'zero denominator was treated as a zero burn')
    check(one['windows']['5m']['burn'] == 4 and one['state']['status'] == 'CLOSED',
          'a single bad minute opened an incident')
    check(missing['windows']['5m'] is not None and missing['windows']['60m'] is None,
          'isolated gap was not NO_DATA')
    check(all(result['state']['status'] == 'CLOSED' for result in results.values())
          and len(store.names('pages/')) == 1, 'an edge case created an extra page')
    notify(observer, 'edge_cases', boundary=boundary, results=results)

    late = rows('gap', boundary, config['healthy'])[20]
    publish([late])
    ingest(1)
    filled = evaluate('gap', boundary)
    assert_window(filled, '60m', 6000, 0)
    check(filled['outcome'] == 'complete' and filled['state']['status'] == 'CLOSED'
          and len(store.names('pages/')) == 1, 'late minute did not fill the original window')
    notify(observer, 'late', service='gap', boundary=boundary, result=filled)

    final = evaluate(service, recovery_boundary)
    names = set(store.names(f'minutes/{service}/'))
    expected = {store.PREFIX + minute_key(service, record['minute'])
                for record in impact + zero_minutes + healthy_minutes}
    check(names == expected, 'committed minute records were lost or duplicated')
    check(not api('POST', endpoint('subscription', 'pull'),
                  {'maxMessages': 10, 'returnImmediately': True}).get('receivedMessages', []),
          'acknowledged messages remain available')
    notify(observer, 'final', service=service, boundary=recovery_boundary, result=final,
           expected_records=len(expected))
    event('incident', 'verified', recovery, pages=len(store.names('pages/')),
          committed_records=len(expected), lost_records=len(expected - names))


def cleanup():
    errors = []
    try:
        # The subscription is run-owned; seek discards even unacknowledged deliveries.
        pull = endpoint('subscription', 'pull')
        subscription = pull.rsplit(':', 1)[0]
        status, _, _ = request('GET', subscription)
        check(status in (200, 404), f'subscription cleanup read returned HTTP {status}')
        if status == 200:
            now = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
            api('POST', endpoint('subscription', 'seek'), {'time': now})
            check(not api('POST', pull, {'maxMessages': 10, 'returnImmediately': True})
                  .get('receivedMessages', []), 'subscription still has application messages')
    except Exception as exc:
        errors.append(f'subscription: {exc}')
    try:
        store.cleanup()
    except Exception as exc:
        errors.append(f'objects: {exc}')
    check(not errors, '; '.join(errors))


if __name__ == '__main__':
    check(len(sys.argv) == 2 and sys.argv[1] in ('healthy', 'incident'), 'expected healthy or incident')
    os.environ['LAB_PHASE'] = sys.argv[1]
    {'healthy': healthy, 'incident': incident}[sys.argv[1]]()
