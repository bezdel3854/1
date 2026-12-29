"""Copy to BingX's real VST exchange, using a shared allocation of its funds.

No local/synthetic balance or PnL. This executable has no live-host option.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from threading import Thread
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP

from .bingx_execution import BingXAPIError, EntryUnfilled, HyperliquidBingXCopy, ReconciliationRequired, require_entry_deadline, balance_equity
from .bingx_copy_worker import cycle, cycle_sources
from .finmonster_feed import Observer
from .full_copy_contract import CopyBlocked, number
from .hyperliquid_feed import FillObserver, PublicInfo, ADDRESS, ordered_fills
from .strict_bingx_copy import StrictBingXExecution, source_snapshot


# Documented routing, validation and margin precondition refusals. Unknown,
# busy and transport outcomes remain pending; this endpoint is not idempotent.
_DEFINITE_MARGIN_REJECTIONS = frozenset({
    100001, 100004, 100400, 100404, 100412, 100413, 100419, 100421,
    101206, 101253, 101479, 109400, 109420, 110426,
})
_MARGIN_TOLERANCE = Decimal('.01')
# VST position initialMargin is reported at 4 decimals; history amounts
# retain 8 decimals and can differ from the dispatched delta by one last unit.
_MARGIN_HISTORY_QUANTUM = Decimal('.0001')
_MARGIN_HISTORY_DELTA_UNIT = Decimal('.00000001')


class SharedParityExecution(StrictBingXExecution):
    """Common verified-copy calculations; concrete adapters select the exchange."""
    demo_parity = True
    required_source_protection = False
    copy_executed_entries_only = True
    adverse_entry_limit = Decimal('.002')
    supports_isolated_collateral = True
    recheck_entry_order_races = True
    refresh_new_entry_take_profit = True

    def __init__(self, *args, allocation, environment, **kwargs):
        if environment == 'live' and kwargs.get('trading_enabled', False):
            raise CopyBlocked('live_preflight_is_read_only')
        self.full_demo_balance = allocation is None
        self.allocation = None if self.full_demo_balance else Decimal(allocation)
        if self.allocation is not None and (not self.allocation.is_finite() or self.allocation < 10):
            raise ValueError('Invalid allocation')
        self._next_margin_check = 0.0
        super().__init__(*args, environment=environment, **kwargs)
        with sqlite3.connect(self.journal_path) as db:
            db.execute('CREATE TABLE IF NOT EXISTS copy_margin_dispatch '
                       '(id INTEGER PRIMARY KEY,epoch TEXT,position_id TEXT,symbol TEXT,'
                       'before_margin TEXT,target_margin TEXT,quantity TEXT,result TEXT)')
            # Keep the existing dispatch schema readable across upgrades.
            # A definitive response must survive an interrupted verification.
            db.execute('CREATE TABLE IF NOT EXISTS copy_margin_receipts '
                       '(dispatch_id INTEGER PRIMARY KEY, requested_ms INTEGER NOT NULL, '
                       'status TEXT NOT NULL, api_code INTEGER, error_type TEXT)')

    def _request(self, method, path, *, _deadline_ms=None, **parameters):
        if self.environment == 'live' and method != 'GET':
            raise CopyBlocked('live_preflight_is_read_only')
        if path == 'trade/marginType' and method == 'GET':
            delay = self._next_margin_check - time.monotonic()
            if delay > 0:
                require_entry_deadline(None if _deadline_ms is None else _deadline_ms - int(delay * 1000))
                time.sleep(delay)
            self._next_margin_check = time.monotonic() + 1.1
        return super()._request(method, path, _deadline_ms=_deadline_ms, **parameters)

    def equity(self):
        rows = self._request('GET', 'user/balance', version=3)
        return balance_equity(rows, ('VST', 'USDT') if self.environment == 'demo' else ('USDT',))

    def contract_capital(self):
        # A spending allocation from actual VST funds, never a fake account balance.
        return self.capital_from_equity(self.equity())

    def capital_from_equity(self, equity):
        return equity if self.full_demo_balance else min(equity, self.allocation)

    @property
    def allocation_blocked_reason(self):
        return ('aggregate_demo_margin_exceeds_full_balance' if self.full_demo_balance
                else 'aggregate_demo_margin_exceeds_300_allocation')

    def copy_ratio(self, account, capital):
        summary = account['marginSummary']
        # An underwater source may use more margin than its current equity.
        # Scale DOWN to fit actual allocated demo funds; leave 1% for fees.
        denominator = max(Decimal(summary['accountValue']),
                          Decimal(summary['totalMarginUsed']))
        collateral = Decimal(0)
        for row in account.get('assetPositions', []):
            p = row['position']
            margin = number(p['marginUsed'])
            if p.get('leverage', {}).get('type') == 'isolated':
                margin -= number(p['unrealizedPnl'])
            collateral += margin
        denominator = max(denominator, collateral)
        if denominator <= 0:
            raise CopyBlocked('invalid_source_capital')
        used = sum((self._effective_isolated_margin(p)
                    for p in self._request('GET', 'user/positions') if number(p['positionAmt'])), Decimal(0))
        available = min(capital, self.contract_capital()) - used
        if available <= 0:
            raise CopyBlocked(self.allocation_blocked_reason)
        return available * Decimal('.99') / denominator

    def isolated_accounting(self, position, signed_quantity, entry_notional):
        # A plain isolated opening deducts source execution fees from its
        # collateral, and Hyperliquid then credits/debits funding in place.
        # Neither is a trader-initiated transfer; BingX books both on its own.
        # Only normalize a complete, unchanged single-order opening from flat.
        # Multi-order adds, partial closes, flips, and incomplete evidence have
        # their previous handling; never infer fees from a rounded entry price.
        try:
            coin = position['coin']
            with sqlite3.connect(self.journal_path) as db:
                db.execute('BEGIN')
                if not all(db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
                        ).fetchone() for name in ('hl_fills', 'meta')):
                    return None
                meta = dict(db.execute("SELECT key,value FROM meta WHERE key IN ('hl_cursor','hl_address')"))
                if meta.get('hl_address') != self.source_address or 'hl_cursor' not in meta:
                    return None
                cursor = json.loads(meta['hl_cursor'])
                if number(cursor['exact_positions'].get(coin)) != signed_quantity:
                    return None
                epoch_id = cursor['epochs'][coin]
                if not isinstance(epoch_id, str):
                    return None
                epoch = epoch_id.split(':')
                if len(epoch) != 5 or epoch[0:2] != ['hl', coin] or epoch[4] != 'position':
                    return None
                start = int(epoch[2])
                rows = db.execute('SELECT payload FROM hl_fills WHERE time>=? AND id LIKE ? LIMIT 201',
                                  (start, coin+':%')).fetchall()
            if len(rows) > 200:
                return None
            fills = ordered_fills([json.loads(payload) for payload, in rows])
            if not fills or str(fills[0]['tid']) != epoch[3] or not str(fills[0]['oid']).isdigit():
                return None
            expected, notional, fees = Decimal(0), Decimal(0), Decimal(0)
            side, direction, sign = ('B', 'Open Long', 1) if signed_quantity > 0 else ('A', 'Open Short', -1)
            for fill in fills:
                if (fill['time'] != start or fill['oid'] != fills[0]['oid']
                        or fill['coin'] != coin or fill['side'] != side or fill['dir'] != direction
                        or fill['feeToken'] != 'USDC' or number(fill['closedPnl']) != 0
                        or number(fill['startPosition']) != expected):
                    return None
                quantity = number(fill['sz'], positive=True)
                fee = number(fill['fee'])
                if fee < 0:
                    return None
                expected += sign * quantity
                notional += quantity * number(fill['px'], positive=True)
                fees += fee
            if expected != signed_quantity or notional != entry_notional:
                return None
            # Hyperliquid positive cumFunding means paid; credit is negative.
            funding = position['cumFunding']
            since_open = number(funding['sinceOpen'])
            if since_open != number(funding['sinceChange']):
                return None
            return -fees - since_open
        except (KeyError, TypeError, ValueError, sqlite3.Error):
            return None

    def opening_parameters(self, signal_id, symbol, side, quantity, deadline_ms):
        if self.has_submission(signal_id):
            return super().opening_parameters(signal_id, symbol, side, quantity, deadline_ms)
        # Bound all positions to the demo allocation. An isolated position
        # can retain more collateral than its current mark notional / leverage.
        positions = self._request('GET', 'user/positions')
        used = Decimal(0)
        for position in positions:
            size = abs(number(position['positionAmt']))
            if not size:
                continue
            margin = size * number(position['markPrice'], positive=True) / number(position['leverage'], positive=True)
            if position.get('isolated') is True:
                margin = max(margin, self._effective_isolated_margin(position))
            used += margin
        rules = self._rules(symbol)
        account = self.source_client.get('clearinghouseState', user=self.source_address)
        source = next(p['position'] for p in account['assetPositions']
                      if p['position']['coin'] == symbol.removesuffix('-USDT'))
        additional = quantity * Decimal(str(rules['price'])) / Decimal(str(source['leverage']['value']))
        if source['leverage'].get('type') == 'isolated':
            # Added source collateral is part of the shared budget, not a
            # reason to silently copy the leverage without its backing funds.
            collateral = number(source['marginUsed']) - number(source['unrealizedPnl'])
            additional = max(additional, quantity * collateral / abs(number(source['szi'], positive=False)))
        if used + additional > self.contract_capital():
            raise CopyBlocked(self.allocation_blocked_reason)
        return super().opening_parameters(signal_id, symbol, side, quantity, deadline_ms)

    def verify_refreshed_entry_budget(self, contract, quantity, price):
        # The refreshed contract covers the total resulting target position,
        # including verified isolated collateral. Count other positions once.
        used = Decimal(0)
        same = Decimal(0)
        for p in self._request('GET', 'user/positions'):
            if not number(p['positionAmt']):
                continue
            margin = abs(number(p['positionAmt'])) * number(p['markPrice'], positive=True) / number(p['leverage'], positive=True)
            if p.get('isolated') is True:
                margin = max(margin, self._effective_isolated_margin(p))
            if p['symbol'] == contract.symbol:
                same += margin
            else:
                used += margin
        if used + max(same, number(contract.target_margin, positive=True)) > self.contract_capital():
            raise CopyBlocked(self.allocation_blocked_reason)

    def _effective_isolated_margin(self, position):
        """Use an independently verified margin transfer when VST reports the
        original initialMargin. Keep the extra collateral in shared budgets.
        Unknown changes of quantity or reported margin still require review.
        """
        raw = number(position.get('initialMargin'), positive=True)
        position_id = str(position.get('positionId', ''))
        symbol = position.get('symbol')
        if position.get('isolated') is not True or not position_id.isdigit() or not symbol:
            return raw
        matches = []
        for path in (self.journal_path, *self.peer_journals):
            uri = Path(path).resolve().as_uri() + '?mode=ro'
            with sqlite3.connect(uri, uri=True) as db:
                rows = db.execute(
                    'SELECT quantity,target_margin,result FROM copy_margin_dispatch '
                    'WHERE position_id=? AND symbol=? AND result IS NOT NULL ORDER BY id DESC',
                    (position_id,symbol)).fetchall()
            for qty,target,serialized in rows:
                result = json.loads(serialized)
                if result.get('verified') is not None and not result.get('flat'):
                    matches.append((qty,target,result))
                    break
        if not matches:
            return raw
        if len(matches) != 1:
            raise ReconciliationRequired('Isolated margin history belongs to multiple journals')
        qty,target,result = matches[0]
        if not result.get('history_verified'):
            return raw  # normal exact signed position readback
        target = number(target, positive=True)
        reported = number(result['history_verified']['reported_initial_margin'], positive=True)
        if abs(number(position['positionAmt'])) != number(qty):
            raise ReconciliationRequired('History-verified collateral quantity changed')
        if abs(raw-target) <= _MARGIN_TOLERANCE:
            return raw
        if raw == reported:
            return target
        raise ReconciliationRequired('History-verified collateral readback changed')

    def _margin_history_page(self, **params):
        return self._request('GET', 'positionMargin/history', version=1, **params)

    def _verify_margin_history(self, position_id, symbol, before, target, requested_ms):
        """Confirm the exact acknowledged addition, not an arbitrary record."""
        if (type(requested_ms) is not int or requested_ms <= 0 or
                not str(position_id).isdigit() or target <= before):
            return None
        now = time.time_ns() // 1_000_000
        lower = requested_ms//1000*1000
        upper = min(now, lower+10_000)
        if upper < lower:
            return None
        try:
            page = self._margin_history_page(
                symbol=symbol,positionId=position_id,startTime=lower,endTime=upper,
                pageIndex=1,pageSize=20)
            if (not isinstance(page,dict) or not isinstance(page.get('records'),list)
                    or type(page.get('total')) is not int or page['total'] != len(page['records'])
                    or page['total'] > 20):
                return None
            manual = []
            for row in page['records']:
                if (not isinstance(row,dict) or str(row.get('positionId')) != position_id
                        or row.get('symbol') != symbol):
                    return None
                stamp = int(number(row['time']))
                if not lower <= stamp <= upper:
                    return None
                if row.get('changeReason') == 'ManualMarginAddition':
                    manual.append(row)
                elif row.get('changeReason') not in ('FundingFeeSettlement','OpenPosition'):
                    return None
            if len(manual)!=1:
                return None
            row = manual[0]
            change = number(row['marginChange'])
            after = number(row['marginAfterChange'])
            # Observed signed VST history #28/#29: the position API
            # rounds opening collateral to 4 places while the history
            # uses the actual 8-place amount. Verify *both* balances
            # at position precision and the write delta within one
            # history unit, not the broad reconciliation tolerance.
            if (change <= 0 or abs(change - (target-before)) > _MARGIN_HISTORY_DELTA_UNIT or
                    (after-change).quantize(_MARGIN_HISTORY_QUANTUM, rounding=ROUND_HALF_UP) != before or
                    after.quantize(_MARGIN_HISTORY_QUANTUM, rounding=ROUND_HALF_UP) != target):
                return None
            return {'time':int(number(row['time'])), 'margin_change':str(change),
                    'margin_after_change':str(after)}
        except (OSError,ValueError,RuntimeError,ArithmeticError,KeyError,TypeError):
            return None  # absence or malformed history never authorizes another POST

    def _margin_position(self, symbol, position_id=None):
        positions = self._positions(symbol)
        if not positions:
            return None
        if (len(positions) != 1 or positions[0].get('isolated') is not True
                or (position_id is not None and str(positions[0].get('positionId')) != position_id)):
            raise ReconciliationRequired('Isolated margin position identity differs')
        return positions[0]

    def _margin_receipt(self, dispatch, status, *, api_code=None, error_type=None):
        with sqlite3.connect(self.journal_path) as db:
            db.execute('UPDATE copy_margin_receipts SET status=?, api_code=?, error_type=? '
                       'WHERE dispatch_id=?', (status, api_code, error_type, dispatch))

    def _recover_margins(self):
        # No duplicate margin transfer after timeouts or process restarts.
        # Missing receipts on pre-upgrade rows are deliberately ambiguous.
        with sqlite3.connect(self.journal_path) as db:
            rows = db.execute(
                'SELECT d.id,d.position_id,d.symbol,d.before_margin,d.target_margin,d.quantity,'
                'r.status,r.api_code,r.requested_ms FROM copy_margin_dispatch d '
                'LEFT JOIN copy_margin_receipts r ON r.dispatch_id=d.id '
                'WHERE d.result IS NULL').fetchall()
            for identity, position_id, symbol, before, target, quantity, status, api_code, requested_ms in rows:
                position = self._margin_position(symbol, position_id)
                if position is None:
                    result = {'verified': None, 'flat': True}
                else:
                    raw = number(position['initialMargin'])
                    current = self._effective_isolated_margin({**position,'symbol':symbol})
                    same_quantity = abs(number(position['positionAmt'])) == number(quantity)
                    if status == 'definitive_refusal':
                        # An exact, unchanged readback plus the durable
                        # definitive refusal can unlock safely after a restart.
                        # A conflicting position cannot inherit that receipt.
                        if not same_quantity or current != number(before):
                            raise ReconciliationRequired('Definitive margin refusal conflicts with position readback')
                        result = {'rejected': True, 'api_code': api_code}
                    elif same_quantity and abs(current - number(target)) <= _MARGIN_TOLERANCE:
                        result = {'verified': position, 'flat': False}
                    elif status == 'acknowledged' and same_quantity and current == number(before):
                        history = self._verify_margin_history(position_id,symbol,number(before),number(target),requested_ms)
                        if history is None:
                            raise ReconciliationRequired('Isolated margin transfer unconfirmed; never repeat blindly')
                        history['reported_initial_margin'] = str(raw)
                        result = {'verified': position, 'flat': False, 'history_verified':history}
                    else:
                        raise ReconciliationRequired('Isolated margin transfer unconfirmed; never repeat blindly')
                db.execute('UPDATE copy_margin_dispatch SET result=? WHERE id=? AND result IS NULL',
                           (json.dumps(result), identity))
                db.commit()
                if result.get('history_verified'):
                    print(json.dumps({'copy_status':'isolated_collateral_history_verified',
                        'symbol':symbol,'dispatch_id':identity,
                        'before_margin':before,'target_margin':target,
                        'history':result['history_verified']}), flush=True)
                if result.get('rejected'):
                    print(json.dumps({'copy_status': 'isolated_collateral_rejected', 'symbol': symbol,
                                      'dispatch_id': identity, 'api_code': api_code,
                                      'before_margin': before, 'target_margin': target}), flush=True)

    def _same_margin_refusal(self, epoch, position_id, symbol, quantity, before, target):
        with sqlite3.connect(self.journal_path) as db:
            last = db.execute(
                'SELECT before_margin,target_margin,quantity,result FROM copy_margin_dispatch '
                'WHERE epoch=? AND position_id=? AND symbol=? ORDER BY id DESC LIMIT 1',
                (epoch, position_id, symbol)).fetchone()
        return (last is not None and last[3] is not None and json.loads(last[3]).get('rejected') is True
                and number(last[0]) == before and number(last[2]) == quantity
                and abs(number(last[1]) - target) <= _MARGIN_TOLERANCE)

    def _sync_collateral(self, epoch, contract):
        if contract['margin_type'] != 'ISOLATED':
            return
        if contract.get('isolated_collateral_verified') is False:
            # Exit synchronization can retain protection on a valid position
            # while the source's collateral is unverified. It cannot authorize
            # a margin write or use the legacy fallback amount.
            print(json.dumps({'copy_status': 'isolated_collateral_unverified',
                              'symbol': contract['symbol']}), flush=True)
            return
        self.verify_account_identity()
        self._recover_margins()
        position = self._margin_position(contract['symbol'])
        if position is None:
            raise ReconciliationRequired('Isolated collateral position disappeared')
        quantity = abs(number(position['positionAmt']))
        if (quantity != number(contract['target_quantity'])
                or position.get('positionSide') not in (contract['position_side'], 'BOTH')):
            raise ReconciliationRequired('Isolated collateral quantity/side differs')
        position_id = str(position.get('positionId', ''))
        if not position_id.isdigit():
            raise ReconciliationRequired('Isolated collateral position ID missing')
        before = self._effective_isolated_margin({**position,'symbol':contract['symbol']})
        extra = contract.get('isolated_extra_margin')
        if extra is not None or contract.get('isolated_collateral_adjusted') is False:
            # Source/target fill prices differ. This is not a source margin
            # adjustment and must never cause a compensating transfer.
            base = (abs(number(position['positionAmt'])) * number(position['avgPrice'], positive=True)
                    / number(position['leverage'], positive=True))
            target = base + (number(extra) if extra is not None else Decimal(0))
        else:
            target = number(contract['target_margin'], positive=True)  # Legacy contracts.
        if target <= 0:
            raise CopyBlocked('invalid_target_isolated_collateral')
        target = target.quantize(Decimal('.0001'), rounding=ROUND_FLOOR)
        delta = target - before
        if abs(delta) <= _MARGIN_TOLERANCE:
            return
        # A definitive refusal is visible as a collateral discrepancy, not
        # an unknown mutation. Don't repeat it each cycle or after restart.
        if self._same_margin_refusal(epoch, position_id, contract['symbol'], quantity, before, target):
            return
        if not self.trading_enabled:
            raise CopyBlocked('isolated_margin_mutation_disabled')
        # Check the account-wide allocation again just before the transfer.
        used = Decimal(0)
        for p in self._request('GET', 'user/positions'):
            if number(p['positionAmt']):
                used += self._effective_isolated_margin(p)
        if used + max(delta, Decimal(0)) > self.contract_capital():
            raise CopyBlocked(self.allocation_blocked_reason)
        with sqlite3.connect(self.journal_path) as db:
            dispatch = db.execute('INSERT INTO copy_margin_dispatch '
                '(epoch,position_id,symbol,before_margin,target_margin,quantity) VALUES (?,?,?,?,?,?)',
                (epoch, position_id, contract['symbol'], str(before), str(target),
                 str(quantity))).lastrowid
            db.execute('INSERT INTO copy_margin_receipts '
                       '(dispatch_id,requested_ms,status) VALUES (?,?,?)',
                       (dispatch, time.time_ns() // 1_000_000, 'prepared'))
            db.commit()  # Persist BEFORE a non-idempotent transfer.
        try:
            # BingX uses positionId in preference to side. The ID and side
            # were verified above; omit the optional side to avoid one-way
            # accounts rejecting LONG/SHORT as an invalid mode argument.
            self._request('POST', 'trade/positionMargin', symbol=contract['symbol'],
                          positionId=position_id,
                          amount=format(abs(delta), 'f'), type=1 if delta > 0 else 2)
        except BingXAPIError as error:
            if error.code in _DEFINITE_MARGIN_REJECTIONS:
                self._margin_receipt(dispatch, 'definitive_refusal', api_code=error.code)
                try:
                    self._recover_margins()
                except (OSError, ValueError, RuntimeError) as read_error:
                    print(json.dumps({'copy_status': 'isolated_collateral_refusal_readback_pending',
                                      'symbol': contract['symbol'], 'dispatch_id': dispatch,
                                      'api_code': error.code, 'error_type': type(read_error).__name__}), flush=True)
                    raise
                return
            self._margin_receipt(dispatch, 'unknown', api_code=error.code,
                                 error_type=type(error).__name__)
            print(json.dumps({'copy_status': 'isolated_collateral_outcome_unknown',
                              'symbol': contract['symbol'], 'dispatch_id': dispatch,
                              'before_margin': str(before), 'target_margin': str(target),
                              'api_code': error.code}), flush=True)
            raise
        except (OSError, ValueError, RuntimeError) as error:
            # Do not log raw response or exception details (may contain signed
            # URLs). A transport or malformed reply is not a rejection.
            self._margin_receipt(dispatch, 'unknown', error_type=type(error).__name__)
            print(json.dumps({'copy_status': 'isolated_collateral_outcome_unknown',
                              'symbol': contract['symbol'], 'dispatch_id': dispatch,
                              'before_margin': str(before), 'target_margin': str(target),
                              'error_type': type(error).__name__}), flush=True)
            raise
        self._margin_receipt(dispatch, 'acknowledged')
        try:
            self._recover_margins()
        except (OSError, ValueError, RuntimeError) as error:
            print(json.dumps({'copy_status': 'isolated_collateral_ack_readback_pending',
                              'symbol': contract['symbol'], 'dispatch_id': dispatch,
                              'error_type': type(error).__name__}), flush=True)
            raise
        print(json.dumps({'copy_status': 'isolated_collateral_verified', 'symbol': contract['symbol'],
                          'dispatch_id': dispatch, 'target_margin': str(target)}), flush=True)

    def after_entry_commit(self, signal_id):
        with sqlite3.connect(self.journal_path) as db:
            row = db.execute('SELECT epoch,contract FROM copy_entry_children WHERE signal_id=?',
                             (signal_id,)).fetchone()
        if row:
            contract = json.loads(row[1])
            # A terminal partial entry has less exposure than its original
            # contract. Preserve the source collateral per unit of size.
            positions = self._positions(contract['symbol']) if contract['margin_type'] == 'ISOLATED' else []
            if positions:
                qty = abs(number(positions[0]['positionAmt']))
                contract['target_margin'] = str(number(contract['target_margin']) * qty /
                                                 number(contract['target_quantity'], positive=True))
                if contract.get('isolated_extra_margin') is not None:
                    contract['isolated_extra_margin'] = str(number(contract['isolated_extra_margin']) * qty /
                                                           number(contract['target_quantity'], positive=True))
                contract['target_quantity'] = str(qty)
                self._sync_collateral(row[0], contract)

    def synchronize_exits(self, copy_db):
        margin_error = None
        try:
            self._recover_margins()
        except (OSError, ValueError, RuntimeError) as error:
            margin_error = error
        # An uncertain collateral transfer fences NEW exposure, but must not
        # prevent ownership/protection reconciliation or source-driven exits.
        super().synchronize_exits(copy_db)
        if margin_error is not None:
            raise margin_error
        with sqlite3.connect(self.journal_path) as db:
            contracts = db.execute('SELECT epoch,payload FROM copy_contracts').fetchall()
        for epoch, payload in contracts:
            if copy_db.execute('SELECT 1 FROM copied_positions WHERE epoch=?', (epoch,)).fetchone():
                self._sync_collateral(epoch, json.loads(payload))

    def entry_price_parameters(self, side, source_price, rules):
        tick = number(rules['price_tick'], positive=True)
        if side == 'BUY':
            boundary = source_price * (1 + self.adverse_entry_limit)
            price = (boundary / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
        else:
            boundary = source_price * (1 - self.adverse_entry_limit)
            price = (boundary / tick).to_integral_value(rounding=ROUND_CEILING) * tick
        if price <= 0:
            raise CopyBlocked('entry_price_limit_below_exchange_tick')
        return dict(type='LIMIT', timeInForce='FOK', price=format(price, 'f'))

    def check_entry_result(self, signal_id, symbol, order):
        client_id = self.client_id(signal_id)
        with sqlite3.connect(self.journal_path) as db:
            params = json.loads(db.execute('SELECT parameters FROM bingx_submissions WHERE client_id=?',
                                           (client_id,)).fetchone()[0])
            if params.get('timeInForce') != 'FOK':
                return  # Older market orders remain recoverable.
            if order.get('status') in ('CANCELLED', 'CANCELED', 'EXPIRED') and number(order['executedQty']) == 0:
                saved = db.execute('SELECT before_ids FROM copy_entry_children WHERE signal_id=?',
                                   (signal_id,)).fetchone()
                existing = set(json.loads(saved[0])) if saved else set()
                active = {str(o.get('orderID', o.get('orderId'))) for o in self._orders(symbol)}
                if active - existing:
                    raise ReconciliationRequired('Unfilled demo entry left unexpected open orders')
                db.execute('UPDATE copy_entry_children SET adopted=1 WHERE signal_id=?', (signal_id,))
                db.commit()
                raise EntryUnfilled('BingX confirmed zero fill at the entry price limit')
            if order.get('status') == 'FILLED':
                price, limit = number(order['avgPrice'], positive=True), number(params['price'], positive=True)
                if (price > limit if params['side'] == 'BUY' else price < limit):
                    raise ReconciliationRequired('BingX entry fill outside the submitted price limit')

    def entry_brackets(self, contract):
        try:
            return contract.entry_brackets()
        except CopyBlocked as error:
            if str(error) != 'entry_requires_single_full_position_market_sl_and_tp':
                raise
            # Demo may reproduce an absent or partial source protection. Its
            # visible exits are placed and verified after the demo entry.
            return {}


class BingXDemoExecution(SharedParityExecution):
    @property
    def api_origin(self):
        return 'https://open-api-vst.bingx.com'

    def __init__(self, *args, allocation, **kwargs):
        if kwargs.pop('environment', 'demo') != 'demo':
            raise ValueError('Demo worker cannot use real funds')
        super().__init__(*args, allocation=allocation, environment='demo', **kwargs)


def seed_snapshot(source, copier, execution):
    db = copier.db
    state = db.execute("SELECT value FROM meta WHERE key='demo_seed_state'").fetchone()
    if state:
        if state[0] != 'complete':
            # Recovery is allowed only with positive evidence that no order was
            # ever dispatched and no exchange exposure exists. Preserve plans.
            for table in ('bingx_submissions', 'copied_positions', 'copy_exit_dispatch',
                          'copy_exit_orders'):
                if db.execute('SELECT count(*) FROM ' + table).fetchone()[0]:
                    raise RuntimeError('Interrupted demo seed requires reconciliation; no automatic repeat')
            if any(Decimal(str(p['positionAmt'])) for p in execution._request('GET','user/positions')):
                raise CopyBlocked('demo_seed_recovery_found_exchange_position')
            if execution._orders(None):
                raise CopyBlocked('demo_seed_recovery_found_exchange_orders')
            with db:
                db.execute('CREATE TABLE IF NOT EXISTS demo_abandoned_preflight '
                           '(reconciled_ms INTEGER, table_name TEXT, payload TEXT)')
                for table in ('copy_contracts', 'copy_entry_children'):
                    for row in db.execute('SELECT * FROM ' + table).fetchall():
                        db.execute('INSERT INTO demo_abandoned_preflight VALUES (?,?,?)',
                                   (time.time_ns()//1_000_000,table,json.dumps(row)))
                    db.execute('DELETE FROM ' + table)
                db.execute("INSERT OR REPLACE INTO meta VALUES ('demo_unsent_seed_reconciled',?)",
                           (str(time.time_ns()//1_000_000),))
                db.execute("DELETE FROM meta WHERE key='demo_seed_state'")
        else:
            return
    source.poll()
    account, _, stamp = source_snapshot(source.client, source.address)
    source.poll()
    cursor = json.loads(db.execute("SELECT value FROM meta WHERE key='hl_cursor'").fetchone()[0])
    positions = [p['position'] for p in account['assetPositions'] if Decimal(p['position']['szi'])]
    for p in positions:
        expected = cursor.get('positions',{}).get(p['coin'])
        if expected is not None and abs(Decimal(str(expected))-Decimal(p['szi'])) > Decimal('0.00000001'):
            raise CopyBlocked('source_changed_before_initial_demo_snapshot')
    with db:
        db.execute("INSERT INTO meta VALUES ('demo_seed_state','in_progress')")
        db.execute("INSERT OR REPLACE INTO meta VALUES ('demo_initial_snapshot_ms',?)",(str(stamp),))
    ratio = execution.copy_ratio(account, execution.contract_capital())
    now = time.time_ns()//1_000_000
    for p in positions:
        coin = p['coin']
        if not coin.isalnum() or coin.upper()!=coin:
            raise CopyBlocked('unsupported_source_position_in_initial_snapshot')
        qty = abs(Decimal(p['szi']))
        epoch = f'{coin}:demo-snapshot:{stamp}'
        event = dict(orderId=f'demo-snapshot:{stamp}:{coin}',positionId=epoch,symbol=coin+'USDT',
                     action='OPEN',side='BUY' if Decimal(p['szi'])>0 else 'SELL',quantity=str(qty),
                     price=str(Decimal(p['positionValue'])/qty),updatedAt=now,
                     source_kind='initial_current_position_snapshot')
        rules = execution._rules(coin+'-USDT')
        market=tuple(Decimal(str(rules[k])) for k in ['price','quantity_step','minimum_quantity','minimum_notional'])
        execution.set_context(event,Decimal(0),ratio)
        copier.apply(event,Decimal(0),ratio,market)
        cursor.setdefault('epochs',{})[coin]=epoch
        cursor.setdefault('positions',{})[coin]=float(p['szi'])
    cursor['baseline_ms']=now
    with db:
        db.execute("INSERT OR REPLACE INTO meta VALUES ('hl_cursor',?)",(json.dumps(cursor),))
        db.execute("UPDATE meta SET value='complete' WHERE key='demo_seed_state'")


def confirm_demo_funding(source, copier, execution, allocation, *, adopt_funded=False):
    """Adopt an existing flat VST account without resetting its real balance."""
    execution.verify_account_identity()
    actual = execution.equity()
    if allocation is None:
        if not adopt_funded or actual < 10:
            return False
    elif actual < allocation or (not adopt_funded and actual != allocation):
        return False
    policy = 'full_balance' if allocation is None else 'fixed'
    effective_allocation = actual if allocation is None else allocation
    db = copier.db
    for table in ('bingx_submissions', 'copied_positions', 'copy_exit_dispatch',
                  'copy_exit_orders', 'copy_plans'):
        if db.execute('SELECT 1 FROM ' + table + ' LIMIT 1').fetchone():
            raise ReconciliationRequired('Cannot adopt VST funds over an existing trading journal')
    if execution._request('GET', 'user/positions') or execution._orders(None):
        raise CopyBlocked('initial_demo_funding_requires_empty_exchange_account')
    # Baseline the new source only after signed balance and flat-account checks.
    # Historical observations remain auditable but can never become new orders.
    source.poll()
    start = time.time_ns() // 1_000_000
    with db:
        db.execute("INSERT OR REPLACE INTO meta VALUES ('demo_funding_verified',?)",
                   (json.dumps({'actual_equity': str(actual), 'allocation': str(effective_allocation), 'allocation_policy': policy,
                                'adopted_existing_funds': adopt_funded, 'time_ms': start}),))
        db.execute('UPDATE copy_cutover SET ms=? WHERE id=1', (start,))
    copier.cutover_ms = start
    print(json.dumps({'mode': 'BINGX_VST', 'status': 'funding_confirmed_waiting_for_new_entry',
                      'source': source.address, 'account_uid_verified': True,
                      'actual_exchange_equity': str(actual), 'allocation_from_vst': str(effective_allocation), 'allocation_policy': policy,
                      'exchange_positions': 0, 'exchange_open_orders': 0}), flush=True)
    return True


def demo_journal_paths(primary, addresses):
    return [primary, *(primary.with_name(f'{primary.stem}-{a[2:]}{primary.suffix}')
                       for a in addresses[1:])]



def audit_closed_margin_history(execution, offset=0):
    """Read-only evidence for the latest acknowledged-but-unverified transfer.

    Never interpret empty history as a refusal or authorize another POST.
    Runs once per worker startup, off the trading loop.
    """
    if execution.environment != 'demo' or execution.api_origin != 'https://open-api-vst.bingx.com':
        return
    stage = "journal"
    try:
        # Open the existing journal without writes and release it before network I/O.
        uri = Path(execution.journal_path).resolve().as_uri() + '?mode=ro'
        with sqlite3.connect(uri, uri=True) as db:
            rows = db.execute(
                "SELECT d.id,d.position_id,d.symbol,d.before_margin,d.target_margin,"
                "r.requested_ms,d.result FROM copy_margin_dispatch d "
                "JOIN copy_margin_receipts r ON r.dispatch_id=d.id "
                "WHERE r.status='acknowledged' AND d.result IS NOT NULL "
                "ORDER BY d.id DESC LIMIT 10").fetchall()
        eligible = [r for r in rows if json.loads(r[6]).get('flat') is True
                    and json.loads(r[6]).get('verified') is None]
        row = eligible[offset] if 0 <= offset < len(eligible) else None
        if row is None:
            return
        dispatch, position_id, symbol, before, target, requested, _ = row
        now = time.time_ns() // 1_000_000
        # Narrow window around the dispatch; exclude stale, malformed journal rows.
        if (not str(position_id).isdigit() or not symbol.endswith('-USDT')
                or type(requested) is not int or requested <= 0 or requested > now
                or now-requested > 30*24*60*60*1000):
            return
        stage = "identity"
        execution.verify_account_identity()
        start, end = max(0, requested-60_000), min(now, requested+6*60*60*1000)
        print(json.dumps({'copy_status':'demo_margin_history_requested',
            'source':execution.source_address, 'dispatch_id':dispatch,
            'symbol':symbol, 'position_id':str(position_id), 'requested_ms':requested,
            'before_margin':str(number(before)), 'target_margin':str(number(target))}), flush=True)
        stage = "request"
        data = execution._request('GET', 'positionMargin/history', version=1,
            symbol=symbol, positionId=position_id, startTime=start, endTime=end,
            pageIndex=1, pageSize=20)
        stage = "schema"
        total = data.get('total') if isinstance(data, dict) else None
        total = int(total) if type(total) in (int, str) and str(total).isdigit() else None
        rows = data.get('list') if isinstance(data, dict) else None
        field = 'list'
        keys = sorted(k for k in data if isinstance(k,str) and len(k)<=40
                      and k.replace('_','').isalnum())[:30] if isinstance(data,dict) else []
        # Some demo responses omit list when total is zero or use another
        # array field. Report the actual shape, not an inferred execution.
        if rows is None and isinstance(data,dict):
            candidates = [(k,data[k]) for k in keys if isinstance(data[k],list)]
            if len(candidates)==1:
                field, rows = candidates[0]
            elif total==0 and not candidates:
                field,rows = None,[]
        if (total is None or not isinstance(rows,list) or len(rows)>20
                or any(not isinstance(r,dict) for r in rows)):
            print(json.dumps({'copy_status':'demo_margin_history_schema_unexpected',
                'source':execution.source_address, 'dispatch_id':dispatch,
                'data_type':type(data).__name__, 'total':total,
                'fields':keys, 'list_type':type(rows).__name__,
                'list_length':len(rows) if isinstance(rows,list) else None}), flush=True)
            return
        # The documented record fields are incomplete. Keep bounded numerical
        # fields and operation enum labels from this exact position only.
        # Never log credentials, free text, URLs, nested values, or raw response.
        records = []
        for record in rows:
            safe = {}
            fields = []
            for key, raw in record.items():
                if (not isinstance(key,str) or len(key)>40 or
                        not key.replace('_','').isalnum() or any(
                        word in key.lower() for word in ('secret','token','key','password','signature',
                                                        'email','phone','address','uid','account'))):
                    continue
                fields.append(key)
                if type(raw) not in (str,int,float) or len(str(raw))>40:
                    continue
                try:
                    value = number(raw)
                    safe[key] = str(value)
                except (ArithmeticError, ValueError, TypeError, CopyBlocked):
                    label = str(raw)
                    if (any(word in key.lower() for word in ('type','action','operation','status','reason','currency','asset'))
                        and label.replace('_','').replace(' ','').replace('-','').isalnum()):
                        safe[key] = label
                if len(safe)>=30:
                    break
            records.append({'fields':sorted(fields)[:40], **safe})
        print(json.dumps({'copy_status':'demo_margin_history_audit',
            'source':execution.source_address, 'dispatch_id':dispatch,
            'symbol':symbol, 'position_id':str(position_id), 'requested_ms':requested,
            'before_margin':str(number(before)), 'target_margin':str(number(target)),
            'total':total, 'record_field':field, 'fields':keys, 'records':records}), flush=True)
    except BingXAPIError as error:
        print(json.dumps({'copy_status':'demo_margin_history_unavailable',
            'source':execution.source_address, 'stage':stage, 'api_code':error.code}), flush=True)
    except Exception as error:
        print(json.dumps({'copy_status':'demo_margin_history_unavailable',
            'source':execution.source_address, 'stage':stage, 'error_type':type(error).__name__}), flush=True)


def audit_demo_margin_histories(executions):
    # Serial queries on independent journals; no added delay in the copy loop.
    for execution in executions:
        audit_closed_margin_history(execution)
        audit_closed_margin_history(execution, offset=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', required=True, type=Path)
    parser.add_argument('--address', required=True)
    parser.add_argument('--additional-address', action='append', default=[],
                        help='Follow another trader on the SAME shared VST allocation')
    parser.add_argument('--allocation', default='300',
                        help='Shared fixed VST amount, or full for current signed VST equity')
    parser.add_argument('--uid', required=True)
    parser.add_argument('--seed-current', action='store_true')
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--adopt-funded-account', action='store_true',
                        help='Adopt existing flat VST funds after UID verification')
    args = parser.parse_args()
    if args.allocation == 'full':
        if not args.adopt_funded_account:
            parser.error('Full balance requires explicit funded VST account adoption')
        args.allocation = None
    else:
        try:
            args.allocation = Decimal(args.allocation)
            if not args.allocation.is_finite() or args.allocation < 10:
                raise ValueError('Invalid allocation')
        except (ArithmeticError, ValueError):
            parser.error('Allocation must be a finite VST amount of at least 10, or full')
    policy = 'full_balance' if args.allocation is None else 'fixed'
    if args.seed_current:
        parser.error('Existing source positions must not be copied; wait for a new entry')
    addresses = [a.lower() for a in [args.address, *args.additional_address]]
    if (any(not ADDRESS.fullmatch(a) for a in addresses)
            or len(set(addresses)) != len(addresses) or not args.uid.isdigit()):
        parser.error('Distinct valid source addresses and a numeric UID are required')
    if args.db.name != 'hyperliquid-bingx-demo.sqlite':
        parser.error('Dedicated demo DB name required')
    args.db.parent.mkdir(parents=True, exist_ok=True)
    with args.db.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        paths = demo_journal_paths(args.db, addresses)
        workers = []
        for address, path in zip(addresses, paths):
            observer = Observer(path, address, 'Hyperliquid BingX VST copy')
            source = FillObserver(observer.db, address)
            runner = BingXDemoExecution(os.environ['BINGX_API_KEY'], os.environ['BINGX_API_SECRET'], path,
                allocation=args.allocation, trading_enabled=True, source_client=PublicInfo(),
                source_address=address, expected_uid=args.uid)
            runner.peer_journals = tuple(other for other in paths if other != path)
            runner.verify_account_identity()
            actual = runner.equity()
            if actual < 10:
                raise RuntimeError('Insufficient ACTUAL VST exchange equity')
            copier = HyperliquidBingXCopy(observer.db, runner, time.time_ns() // 1_000_000)
            workers.append((source, copier, runner))
            print(json.dumps({'mode': 'BINGX_VST', 'api_origin': runner.api_origin,
                'source': address, 'journal': str(path), 'allocation_policy': policy,
                'shared_allocation_from_vst': str(runner.capital_from_equity(actual)),
                'entry_policy': 'confirmed_fills_only', 'entry_order': 'LIMIT_FOK',
                'max_adverse_entry_pct': '0.2'}), flush=True)
            funding = observer.db.execute("SELECT value FROM meta WHERE key='demo_funding_verified'").fetchone()
            if not funding:
                while not confirm_demo_funding(source, copier, runner, args.allocation,
                                               adopt_funded=args.adopt_funded_account):
                    print(json.dumps({'mode': 'BINGX_VST', 'status': 'paused_until_actual_vst_funding',
                        'source': address, 'actual_exchange_equity': str(runner.equity()),
                        'required_equity': str(10 if args.allocation is None else args.allocation)}), flush=True)
                    if args.once:
                        return
                    time.sleep(15)
        execution = workers[0][2]
        from .copy_health import start_health
        start_health(execution, paths)
        if not args.once:
            Thread(target=audit_demo_margin_histories,
                   args=([runner for _, _, runner in workers],), daemon=True).start()
        while True:
            try:
                if len(workers) == 1:
                    cycle(*workers[0], min_equity=Decimal('10'), copy_allocation=args.allocation)
                else:
                    # Each adapter checks ALL account positions before any new
                    # margin is added. The allocation is shared, never multiplied.
                    cycle_sources(workers, min_equity=Decimal('10'), allowed_symbols=None)
                actual = execution.equity()
                print(json.dumps({'mode': 'BINGX_VST', 'poll_ms': time.time_ns() // 1_000_000,
                    'actual_exchange_equity': str(actual), 'allocation_policy': policy,
                    'shared_allocation_from_vst': str(execution.capital_from_equity(actual)), 'sources': addresses,
                    'managed_positions': sum(c.db.execute('SELECT count(*) FROM copied_positions').fetchone()[0]
                                             for _, c, _ in workers)}), flush=True)
            except Exception as error:
                print(json.dumps({'mode': 'BINGX_VST', 'status': 'blocked', 'error': str(error)}), flush=True)
                if args.once:
                    raise
            if args.once:
                return
            time.sleep(5)


if __name__ == '__main__':
    main()
