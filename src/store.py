import json
import os
import re
from urllib.parse import quote, urlencode

from sandbox import GCP, api, check, output, request

from src.model import encode

PREFIX = 'burn-rate/'


def owned_bucket(name, run):
    check(re.fullmatch(r'[a-f0-9]{16}', run) is not None and name == 'gbr' + run, 'foreign bucket')
    return name


def bucket():
    return owned_bucket(output('bucket'), os.environ['LAB_RUN'])


def object_url(key):
    check(key.startswith(PREFIX), 'foreign object prefix')
    return f'{GCP}/storage/v1/b/{quote(bucket(), safe="")}/o/{quote(key, safe="")}'


def put(key, value, generation=0):
    check(key.startswith(PREFIX), 'foreign object prefix')
    params = urlencode({'uploadType': 'media', 'name': key, 'ifGenerationMatch': str(generation)})
    url = f'{GCP}/upload/storage/v1/b/{quote(bucket(), safe="")}/o?{params}'
    status, body, _ = request('POST', url, value, headers={'Content-Type': 'application/json'})
    check(status in (200, 201, 412), f'conditional object write returned HTTP {status}')
    return None if status == 412 else json.loads(body)['generation']


def get(key):
    status, body, _ = request('GET', object_url(key) + '?alt=media')
    check(status in (200, 404), f'object read returned HTTP {status}')
    return None if status == 404 else body


def get_versioned(key):
    status, body, _ = request('GET', object_url(key))
    check(status in (200, 404), f'object metadata returned HTTP {status}')
    if status == 404:
        return None, 0
    generation = json.loads(body)['generation']
    value = get(key)
    check(value is not None, 'object disappeared during read')
    return json.loads(value), generation


def create_or_same(key, value):
    raw = encode(value)
    if put(key, raw, 0) is None:
        check(get(key) == raw, 'existing object conflicts with durable intent')


def names(subprefix=''):
    prefix = PREFIX + subprefix
    page = None
    found = []
    while True:
        params = {'prefix': prefix}
        if page:
            params['pageToken'] = page
        url = f'{GCP}/storage/v1/b/{quote(bucket(), safe="")}/o?{urlencode(params)}'
        result = api('GET', url)
        for item in result.get('items', []):
            check(item['name'].startswith(prefix), 'object listing escaped owned prefix')
            found.append(item['name'])
        page = result.get('nextPageToken')
        if not page:
            return found


def cleanup():
    status, _, _ = request('GET', f'{GCP}/storage/v1/b/{quote(bucket(), safe="")}')
    check(status in (200, 404), f'bucket cleanup read returned HTTP {status}')
    if status == 404:
        return
    for key in names():
        status, _, _ = request('DELETE', object_url(key))
        check(status in (200, 204, 404), f'object cleanup returned HTTP {status}')
    check(not names(), 'application objects remain after cleanup')
