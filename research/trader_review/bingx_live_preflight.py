"""Read-only live-account preparation using the same planning path as VST.

Never submits exchange mutations. Live execution semantics still require
independent API validation; preflight observations are not copy signals.
"""
import json
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from .bingx_demo_worker import SharedParityExecution
from .full_copy_contract import CopyBlocked, number
from .strict_bingx_copy import source_snapshot


class BingXLiveParityExecution(SharedParityExecution):
    def __init__(self, *args, allocation=None, **kwargs):
        if kwargs.pop('environment', 'live') != 'live':
            raise ValueError('Live preflight cannot use VST')
        if kwargs.pop('trading_enabled', False):
            raise CopyBlocked('live_preflight_is_read_only')
        super().__init__(*args, allocation=allocation, environment='live',
                         trading_enabled=False, **kwargs)

    def _request(self, method, path, **parameters):
        # A second, transport-level guard: even a caller changing a flag
        # cannot send a POST/DELETE or other mutation through this adapter.
        if method != 'GET':
            raise CopyBlocked('live_preflight_is_read_only')
        return super()._request(method, path, **parameters)

    @property
    def allocation_blocked_reason(self):
        return 'aggregate_live_margin_exceeds_full_balance'

    def _margin_history_page(self, **params):
        page = super()._margin_history_page(**params)
        # BingX live docs specify "list"; observed VST uses "records".
        # Do not silently choose conflicting fields or invented row schemas.
        if not isinstance(page, dict):
            return page
        if 'list' in page and 'records' in page:
            if page['list'] != page['records']:
                return None
        if 'list' in page and 'records' not in page:
            page = {**page, 'records': page['list']}
        return page


def snapshot_live_preflight(executions, *, min_equity=Decimal("10")):
    if not executions:
        raise ValueError('No sources configured')
    first = executions[0]
    first.verify_account_identity()
    equity = first.equity()
    if not equity.is_finite() or equity < 0:
        raise CopyBlocked('invalid_live_equity')
    positions = first._request('GET', 'user/positions')
    orders = first._orders(None)
    hedge = first.hedge_mode()
    result = dict(real_orders_enabled=False, account_uid_verified=True,
                  balance_read=True, positions_read=True,
                  actual_exchange_equity=str(equity),
                  min_equity=str(min_equity), funding_threshold_met=(equity >= min_equity),
                  exchange_positions=sum(number(p['positionAmt']) != 0 for p in positions),
                  exchange_open_orders=len(orders), hedge_mode=hedge,
                  entry_policy='LIMIT_FOK', max_adverse_entry_pct='0.2',
                  allocation_policy='full_balance' if first.allocation is None else 'fixed',
                  execution_parity_proven=False, sources=[])
    for runner in executions:
        account, source_orders, stamp = source_snapshot(runner.source_client, runner.source_address)
        source_positions = [p['position'] for p in account['assetPositions']
                            if number(p['position']['szi']) != 0]
        entry = dict(address=runner.source_address, snapshot_ms=stamp,
                     source_positions=len(source_positions), source_open_orders=len(source_orders))
        try:
            entry['preview_ratio'] = str(runner.copy_ratio(account, equity))
        except CopyBlocked as error:
            entry['preview_blocked'] = str(error)
        result['sources'].append(entry)
    # This never claims a copied fill, never seeds existing positions, and
    # never uses an old real trading journal. A non-flat state is reported.
    return result


def run_read_only(api_key, secret, uid, addresses, client_factory,
                  *, allocation=None, min_equity=Decimal("10"), once=False):
    import time
    if not uid or not uid.isdigit():
        raise ValueError('Pinned live account UID required')
    with TemporaryDirectory(prefix='bingx-live-preflight-') as root:
        paths = [Path(root) / f'{i}.sqlite' for i in range(len(addresses))]
        runners = [BingXLiveParityExecution(api_key, secret, path,
                     allocation=allocation, source_client=client_factory(),
                     source_address=address, expected_uid=uid)
                   for path, address in zip(paths, addresses)]
        for runner, path in zip(runners, paths):
            runner.peer_journals = tuple(other for other in paths if other != path)
        while True:
            try:
                print(json.dumps(snapshot_live_preflight(runners, min_equity=min_equity)), flush=True)
            except Exception as error:
                # Do not expose signed URLs or unverified group states.
                print(json.dumps(dict(real_orders_enabled=False,
                                      preflight_blocked=type(error).__name__)), flush=True)
                if once:
                    raise
            if once:
                return
            time.sleep(60)
