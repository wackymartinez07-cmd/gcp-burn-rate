import base64
import hashlib
import json
import sys
import time

from sandbox import WORK, api, check, event, poll

from src import store
from src.model import minute_key, validate
from src.producer import endpoint


def quarantine(message_id, raw, reason):
    key = store.PREFIX + 'quarantine/' + hashlib.sha256(message_id.encode()).hexdigest() + '.json'
    store.create_or_same(key, {'message_id': message_id, 'reason': reason,
                               'data': base64.b64encode(raw).decode(),
                               'sha256': hashlib.sha256(raw).hexdigest()})


def record(message):
    message_id = message['messageId']
    raw = base64.b64decode(message['data'], validate=True)
    try:
        value, _ = validate(raw)
    except ValueError:
        quarantine(message_id, raw, 'invalid')
        return 'invalid'
    canonical = json.dumps({'bucket': value, 'source': base64.b64encode(raw).decode()},
                           sort_keys=True, separators=(',', ':')).encode()
    key = store.PREFIX + minute_key(value['service'], value['minute'])
    if store.put(key, canonical, 0) is not None:
        return 'stored'
    existing = store.get(key)
    check(existing is not None, 'canonical object disappeared')
    if existing == canonical:
        return 'replay'
    quarantine(message_id, raw, 'conflict')
    return 'conflict'


def hold_before_ack(row, outcome):
    path = WORK / 'burn-ingestor-held.json'
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps({'ack_id': row['ackId'], 'message_id': row['message']['messageId'],
                                     'outcome': outcome}))
    temporary.replace(path)
    # EOF also ends the child if its supervisor dies; it never acknowledges here.
    sys.stdin.buffer.read(1)
    raise SystemExit(75)


def consume(count, pause=False):
    done = 0
    while done < count:
        started = time.monotonic()
        rows = poll(lambda: api('POST', endpoint('subscription', 'pull'),
                                {'maxMessages': min(100, count - done), 'returnImmediately': True})
                    .get('receivedMessages', []), timeout=30)
        outcomes = {'stored': 0, 'replay': 0, 'conflict': 0, 'invalid': 0}
        for row in rows:
            outcome = record(row['message'])
            outcomes[outcome] += 1
            if pause:
                hold_before_ack(row, outcome)
        api('POST', endpoint('subscription', 'acknowledge'), {'ackIds': [row['ackId'] for row in rows]})
        done += len(rows)
        event('ingest', 'acknowledged', started, count=len(rows), outcomes=outcomes,
              message_ids=[row['message']['messageId'] for row in rows])


if __name__ == '__main__':
    from src.fault import protect_child

    protect_child()
    consume(int(sys.argv[1]), '--pause-before-ack' in sys.argv[2:])
