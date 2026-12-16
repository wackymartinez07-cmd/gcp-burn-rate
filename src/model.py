import json
import re
from datetime import datetime, timedelta, timezone

SERVICE = re.compile(r'[a-z][a-z0-9-]{0,39}\Z')
MINUTE = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00Z\Z')


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode()


def moment(text):
    if not isinstance(text, str) or not MINUTE.fullmatch(text):
        raise ValueError('minute must be a UTC minute boundary')
    return datetime.strptime(text, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)


def timestamp(value):
    return value.strftime('%Y-%m-%dT%H:%M:00Z')


def bucket(service, minute, total, errors):
    return {'id': service + '/' + minute, 'service': service, 'minute': minute,
            'total': total, 'errors': errors}


def validate(raw):
    try:
        value = json.loads(raw)
        if not isinstance(value, dict) or set(value) != {'id', 'service', 'minute', 'total', 'errors'}:
            raise ValueError('invalid bucket fields')
        service = value['service']
        if not isinstance(service, str) or not SERVICE.fullmatch(service):
            raise ValueError('invalid service')
        moment(value['minute'])
        if value['id'] != service + '/' + value['minute']:
            raise ValueError('id must identify the service and minute')
        total, errors = value['total'], value['errors']
        if type(total) is not int or type(errors) is not int or total < 0 or errors < 0 or errors > total:
            raise ValueError('invalid counts')
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
        raise ValueError('invalid bucket') from exc
    return value, encode(value)


def minute_key(service, minute):
    if not isinstance(service, str) or not SERVICE.fullmatch(service):
        raise ValueError('invalid service')
    moment(minute)
    return f'minutes/{service}/{minute}.json'


def trailing(boundary, count):
    end = moment(boundary)
    return [timestamp(end - timedelta(minutes=i)) for i in range(count, 0, -1)]


def score(records):
    if any(row is None for row in records):
        return None
    total = sum(row['total'] for row in records)
    errors = sum(row['errors'] for row in records)
    if total == 0:
        return None
    return {'total': total, 'errors': errors, 'burn': errors * 1000 / total,
            'above': errors * 10000 > 144 * total}
