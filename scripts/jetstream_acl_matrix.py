"""Explicit negative authorization cases for the synthetic scoped broker."""
from dataclasses import dataclass
import re


@dataclass(frozen=True)
class Denial:
    role: str
    operation: str
    subject: str


def denial_matrix(network, scope, foreign):
    stream, consumer, _ = scope
    name, durable, subject = stream['name'], consumer['name'], stream['subjects'][0]
    other, _, _ = foreign
    foreign_name, foreign_subject = other['name'], other['subjects'][0]
    # Every request is sent only to the disposable broker. The examples
    # must not authorize even malformed management requests on these subjects.
    shared_publish = (
        f'$JS.API.STREAM.CREATE.{name}', f'$JS.API.STREAM.UPDATE.{name}',
        f'$JS.API.STREAM.DELETE.{name}', f'$JS.API.STREAM.PURGE.{name}',
        f'$JS.API.STREAM.MSG.GET.{name}', f'$JS.API.STREAM.MSG.DELETE.{name}',
        f'$JS.API.CONSUMER.CREATE.{name}', f'$JS.API.CONSUMER.DELETE.{name}.{durable}',
        '$JS.API.STREAM.NAMES', '$JS.API.INFO',
        f'$JS.API.STREAM.INFO.{foreign_name}', foreign_subject,
        f'apexes.market.v1.{name}.extra',
    )
    role_publish = {
        'capture': (f'$JS.API.CONSUMER.INFO.{name}.{durable}',
                    f'$JS.API.CONSUMER.MSG.NEXT.{name}.{durable}',
                    f'$JS.ACK.{name}.{durable}.1.1.1.1.0'),
        'inbox': (subject, f'$JS.API.CONSUMER.INFO.{name}.other',
                  f'$JS.API.CONSUMER.MSG.NEXT.{name}.other',
                  f'$JS.ACK.{name}.other.1.1.1.1.0',
                  f'$JS.ACK.{foreign_name}.{durable}.1.1.1.1.0'),
    }
    cases = []
    for role, other_role in (('capture', 'inbox'), ('inbox', 'capture')):
        cases.extend(Denial(role, 'publish', item) for item in shared_publish + role_publish[role])
        cases.extend(Denial(role, 'subscribe', item) for item in (
            subject, foreign_subject, 'apexes.market.v1.>', '_INBOX.>',
            '_INBOX.apexes.>', f'_INBOX.apexes.{network}_{other_role}.>',
            f'_INBOX.apexes.{network}_admin.>', '$JS.API.>',
        ))
    if len(set(cases)) != len(cases):
        raise ValueError('duplicate denial cases')
    return tuple(cases)


def confirms_denial(error, case):
    # Require the exact operation and quoted subject, not substring matching
    # that could accidentally credit a neighboring subject or wrong verb.
    # nats-py 2.17.0 lowercases the entire protocol error before dispatch.
    action = {'publish': 'publish', 'subscribe': 'subscription'}[case.operation]
    pattern = r'permissions violation for ' + action + r' to [\"\']' + re.escape(case.subject.lower()) + r'[\"\'](?:\s|$)'
    return re.search(pattern, str(error)) is not None
