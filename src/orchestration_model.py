"""Portable reference model for events used by the Lakeflow Jobs lab.

This intentionally does not pretend to execute Spark or a Databricks Job.
"""
from __future__ import annotations
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from typing import Iterable

REQUIRED = ('event_id', 'order_id', 'region', 'event_ts', 'customer_id', 'order_amount', 'order_status')
VALID_REGIONS = {'east', 'west'}
VALID_STATUSES = {'PLACED', 'PAID', 'CANCELLED'}


def validate_event(event: dict) -> dict:
    missing = [key for key in REQUIRED if event.get(key) in (None, '')]
    if missing:
        raise ValueError(f"Missing required fields: {', '.join(missing)}")
    if event['region'] not in VALID_REGIONS:
        raise ValueError('Invalid region')
    if event['order_status'] not in VALID_STATUSES:
        raise ValueError('Invalid status')
    datetime.fromisoformat(event['event_ts'].replace('Z', '+00:00'))
    value = Decimal(str(event['order_amount']))
    if value < 0:
        raise ValueError('Negative amount')
    return dict(event, order_amount=str(value))


def latest_per_order(events: Iterable[dict]) -> dict[str, dict]:
    latest: dict[str, dict] = {}
    for raw in events:
        event = validate_event(raw)
        key = event['order_id']
        if key in latest and latest[key]['region'] != event['region']:
            raise ValueError(f'Order {key} changed region: invalid data contract')
        if key not in latest or (event['event_ts'], event['event_id']) > (latest[key]['event_ts'], latest[key]['event_id']):
            latest[key] = event
    return latest


def apply_events(current: dict[str, dict], events: Iterable[dict]) -> dict[str, dict]:
    result = {key: dict(value) for key, value in current.items()}
    for key, event in latest_per_order(events).items():
        previous = result.get(key)
        if previous is not None and previous['region'] != event['region']:
            raise ValueError(f'Order {key} changed region: invalid data contract')
        if previous is None or (event['event_ts'], event['event_id']) > (previous['event_ts'], previous['event_id']):
            result[key] = dict(event, is_deleted=(event['order_status'] == 'CANCELLED'))
    return result


def summarize(current: dict[str, dict]) -> dict[str, dict]:
    aggregates = defaultdict(lambda: {'active_orders': 0, 'active_revenue': Decimal('0')})
    for row in current.values():
        if row['is_deleted']:
            continue
        region = row['region']
        aggregates[region]['active_orders'] += 1
        aggregates[region]['active_revenue'] += Decimal(str(row['order_amount']))
    return {key: {'active_orders': value['active_orders'], 'active_revenue': str(value['active_revenue'].quantize(Decimal('0.01')))} for key, value in sorted(aggregates.items())}
