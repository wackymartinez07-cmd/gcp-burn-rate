import base64

from sandbox import GCP, api, check, output

from src.model import encode
from src.store import bucket


def endpoint(which, action):
    resource = output(which)
    kind, suffix = {'topic': ('topics', '-topic'), 'subscription': ('subscriptions', '-pull')}[which]
    check(resource == f'projects/sre-local/{kind}/{bucket()}{suffix}', 'foreign Pub/Sub resource')
    return f'{GCP}/v1/{resource}:{action}'


def publish(values):
    ids = []
    for start in range(0, len(values), 100):
        chunk = values[start:start + 100]
        messages = [{'data': base64.b64encode(v if isinstance(v, bytes) else encode(v)).decode()}
                    for v in chunk]
        result = api('POST', endpoint('topic', 'publish'), {'messages': messages})['messageIds']
        check(len(result) == len(chunk) and len(set(result)) == len(result), 'invalid published message IDs')
        ids.extend(result)
    check(len(set(ids)) == len(ids), 'duplicate published message IDs')
    return ids
