"""Fail-closed source settings and protection adapter.

Never run this module to enable trading automatically. The worker's explicit
order flag is still required. Unsupported source semantics block new exposure.
"""
from dataclasses import asdict, replace
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
import hashlib
import json
import sqlite3
import time

from .bingx_execution import BingXAPIError, BingXExecution, EntryUnfilled, ReconciliationRequired, require_entry_deadline, balance_row
from .full_copy_contract import (CopyBlocked, compile_contract, number,
                                 settings_plan, verify_target_settings, exit_sync_plan)


def source_signature(account):
    return sorted((p['position']['coin'], p['position']['szi'],
                   json.dumps(p['position'].get('leverage'), sort_keys=True))
                  for p in account.get('assetPositions', []))


def terminal_entry_signature(order):
    """Compare immutable execution facts, ignoring optional response metadata."""
    from .bingx_account_stream import order_id
    status = order.get('status')
    if status == 'CANCELLED':
        status = 'CANCELED'
    return (order_id(order.get('orderID', order.get('orderId'))),
            order.get('clientOrderID', order.get('clientOrderId')),
            order.get('symbol'), order.get('side'), order.get('type'),
            order.get('positionSide'), status,
            number(order.get('origQty'), positive=True), number(order.get('executedQty')))


def source_only_grew(before, after):
    """Allow executed adds only; preserve coin set, direction and leverage settings.

    Isolated rawUsd changes mechanically with filled size. The newer complete
    account response is subsequently certified by compile_contract, including
    its collateral identity and target budget; it is never combined with old PnL.
    """
    a = [r['position'] for r in before.get('assetPositions', [])]
    b = [r['position'] for r in after.get('assetPositions', [])]
    old, new = {p['coin']: p for p in a}, {p['coin']: p for p in b}
    if len(old) != len(a) or len(new) != len(b) or old.keys() != new.keys():
        return False
    for coin, p in old.items():
        q = new[coin]
        size, latest = number(p['szi']), number(q['szi'])
        if size * latest <= 0 or abs(latest) < abs(size):
            return False
        lev, refreshed = dict(p.get('leverage', {})), dict(q.get('leverage', {}))
        if abs(latest) > abs(size):
            lev.pop('rawUsd', None); refreshed.pop('rawUsd', None)
        if lev != refreshed:
            return False
    return True


def source_entry_identity(account):
    # Mark-dependent PnL/margin can move without any position change. The
    # signed size, entry basis and full leverage (including rawUsd) cannot.
    return (source_signature(account), sorted(
        (row['position']['coin'], str(row['position'].get('entryPx')))
        for row in account.get('assetPositions', [])))


def source_snapshot(client, address, *, allow_entry_growth=False,
                    order_retry_deadline_ms=None, entry_stage=None):
    def now():
        return time.time_ns() // 1_000_000

    def pair(pool, timeout=None):
        opts = {} if timeout is None else {'_timeout': timeout}
        account = pool.submit(client.get, 'clearinghouseState', user=address, **opts)
        orders = pool.submit(client.get, 'frontendOpenOrders', user=address, **opts)
        return account.result(), orders.result()

    started = now()
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, orders = pair(pool)
        verified_started = now()
        b, second_orders = pair(pool)
        ended = now()
        if ended - verified_started > 5000 or ended - started > 15000:
            raise CopyBlocked('source_snapshot_too_slow')
        stable = source_signature(a) == source_signature(b)
        if orders == second_orders:
            if not stable and not (allow_entry_growth and source_only_grew(a, b)):
                raise CopyBlocked('source_changed_during_snapshot')
            return b, second_orders, verified_started

        if order_retry_deadline_ms is None:
            raise CopyBlocked('source_changed_during_snapshot')
        anchor = source_entry_identity(a)
        def record_retry(result):
            # No source address, prices or order contents in diagnostics.
            print(json.dumps({'copy_status': 'source_entry_snapshot_recheck',
                'stage': entry_stage, 'result': result}), flush=True)

        if anchor != source_entry_identity(b):
            record_retry('position_and_orders_changed')
            raise CopyBlocked('source_changed_during_snapshot')
        # One read-only retry, bounded by the original snapshot and entry
        # deadlines. Two completely new pairs must agree; never reuse an old
        # half-pair, retry a submission, or extend the signal lifetime.
        retry_until = min(order_retry_deadline_ms, started + 15000, ended + 4000)
        def remaining():
            require_entry_deadline(order_retry_deadline_ms)
            left = retry_until - now()
            if left <= 0:
                record_retry('snapshot_timeout')
                raise CopyBlocked('source_snapshot_too_slow')
            return left / 1000

        c, third_orders = pair(pool, remaining())
        if anchor != source_entry_identity(c):
            record_retry('position_changed')
            raise CopyBlocked('source_changed_during_snapshot')
        verified_started = now()
        d, fourth_orders = pair(pool, remaining())
        remaining()
        if anchor != source_entry_identity(d) or third_orders != fourth_orders:
            record_retry('position_or_orders_still_changed')
            raise CopyBlocked('source_changed_during_snapshot')
        record_retry('stable')
        return d, fourth_orders, verified_started


class StrictBingXExecution(BingXExecution):
    strict_sizing = True
    demo_parity = False
    required_source_protection = False
    copy_executed_entries_only = True
    peer_journals = ()
    supports_isolated_collateral = False
    recheck_entry_order_races = False
    refresh_new_entry_take_profit = False
    isolated_accounting = None
    adverse_entry_limit = None
    def __init__(self, *args, source_client, source_address, expected_uid=None,
                 live_allocation=None, use_account_equity=False, adverse_entry_limit=None, **kwargs):
        if adverse_entry_limit is not None:
            self.adverse_entry_limit = number(adverse_entry_limit, positive=True)
            if self.adverse_entry_limit > Decimal('.002'):
                raise ValueError('Entry price tolerance cannot exceed 0.2 percent')
        self.live_allocation = None if live_allocation is None else number(live_allocation, positive=True)
        self.use_account_equity = use_account_equity
        if (self.live_allocation is not None or use_account_equity) and kwargs.get('environment', 'live') != 'live':
            raise ValueError('Live allocation requires the live exchange')
        super().__init__(*args, **kwargs)
        self.source_client, self.source_address = source_client, source_address
        self.expected_uid = str(expected_uid) if expected_uid is not None else None
        self.context = None
        self.open_blocker = None
        self.account_stream = None
        self.event_journal_path = self.journal_path
        with sqlite3.connect(self.journal_path) as db:
            from .bingx_account_stream import initialize
            initialize(db)
            db.execute('CREATE TABLE IF NOT EXISTS copy_contracts '
                       '(epoch TEXT PRIMARY KEY, symbol TEXT, ratio TEXT, payload TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS copy_exit_orders '
                       '(epoch TEXT, source_id TEXT, order_id TEXT, parameters TEXT, '
                       'PRIMARY KEY(epoch,source_id))')
            db.execute('CREATE TABLE IF NOT EXISTS copy_exit_dispatch '
                       '(id INTEGER PRIMARY KEY, epoch TEXT, source_id TEXT, action TEXT, '
                       'payload TEXT, result TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS copy_exit_receipts '
                       '(dispatch_id INTEGER PRIMARY KEY, order_id TEXT NOT NULL, response TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS copy_entry_children '
                       '(signal_id TEXT PRIMARY KEY, epoch TEXT, symbol TEXT, quantity TEXT, '
                       'before_ids TEXT, contract TEXT, adopted INTEGER DEFAULT 0)')
            db.execute('CREATE TABLE IF NOT EXISTS copy_zero_entries '
                       '(signal_id TEXT PRIMARY KEY,response TEXT NOT NULL,checked_ms INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS copy_partial_entries '
                       '(signal_id TEXT PRIMARY KEY,response TEXT NOT NULL,checked_ms INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS copy_exit_fills '
                       '(order_id TEXT PRIMARY KEY, executed_qty TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS copy_exit_history '
                       '(epoch TEXT,order_id TEXT,parameters TEXT NOT NULL,PRIMARY KEY(epoch,order_id))')
            db.execute('CREATE TABLE IF NOT EXISTS locally_exited_epochs '
                       '(epoch TEXT PRIMARY KEY, reason TEXT)')

    def set_context(self, event, source_before, ratio):
        self.context = (event, source_before, ratio)

    def verify_account_identity(self):
        if not self.expected_uid or not self.expected_uid.isdigit():
            raise CopyBlocked('account_uid_not_pinned')
        try:
            actual = self._request('GET', 'uid', api_family='account', version=1).get('uid')
        except BingXAPIError as error:
            if self.environment != 'live' or str(error.code) != '100400':
                raise
            # The live account endpoint may be unavailable. The signed USDT
            # balance also carries the account identity when BingX sends it in full.
            balances = self._request('GET', 'user/balance', version=3)
            row = balance_row(balances, ('USDT',))
            actual = row.get('shortUid', row.get('userId'))
        if str(actual) != self.expected_uid:
            raise CopyBlocked('account_uid_mismatch_no_mutations_allowed')

    def _positions(self, symbol):
        return [p for p in self._request('GET', 'user/positions', symbol=symbol)
                if number(p['positionAmt']) != 0]

    def _orders(self, symbol):
        data = self._request('GET', 'trade/openOrders', **({'symbol': symbol} if symbol else {}))
        out = data.get('orders') if isinstance(data, dict) else data
        if not isinstance(out, list):
            raise CopyBlocked('invalid_target_open_orders')
        return out

    def reserved_peer_symbols(self):
        symbols = set()
        for path in self.peer_journals:
            # Each peer journal is initialized before either source is polled.
            # A missing or unreadable peer must stop dispatch, not hide exposure.
            with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True) as db:
                symbols.update(row[0] for row in db.execute('SELECT symbol FROM copy_contracts'))
        return symbols

    def peer_owns(self, symbol):
        return symbol in self.reserved_peer_symbols()

    def _rules(self, symbol):
        contracts = self._request('GET', 'quote/contracts', symbol=symbol)
        contract = next((c for c in contracts if c.get('symbol') == symbol), None)
        if not contract:
            raise CopyBlocked('unsupported_target_contract')
        ticker = self._request('GET', 'quote/premiumIndex', symbol=symbol)
        if isinstance(ticker, list):
            ticker = next(t for t in ticker if t.get('symbol') == symbol)
        return dict(price=ticker['markPrice'],
                    price_tick=Decimal(1).scaleb(-int(contract['pricePrecision'])),
                    quantity_step=Decimal(1).scaleb(-int(contract['quantityPrecision'])),
                    minimum_quantity=contract['tradeMinQuantity'],
                    minimum_notional=contract['tradeMinUSDT'])

    def _contract(self, symbol, ratio, quantity, *, for_exit_sync=False, snapshot_options=None):
        # Fetch target rules first so the source snapshot is fresh at compile.
        rules = self._rules(symbol)
        equity = self.contract_capital()
        account, orders, stamp = source_snapshot(self.source_client, self.source_address,
            allow_entry_growth=not for_exit_sync and self.copy_executed_entries_only,
            **(snapshot_options or {}))
        return compile_contract(account, orders, symbol.removesuffix('-USDT'),
                                equity, rules, observed_ms=stamp,
                                ratio=ratio, target_quantity=quantity,
                                require_protection=self.required_source_protection,
                                copy_executed_entries_only=self.copy_executed_entries_only,
                                for_exit_sync=for_exit_sync,
                                allow_isolated_collateral=self.supports_isolated_collateral,
                                isolated_accounting=self.isolated_accounting,
                                allow_native_tp_limit_default=(self.environment == 'demo' or self.demo_parity))

    def _entry_contract(self, symbol, ratio, quantity, deadline_ms, *, stage):
        if self.recheck_entry_order_races and deadline_ms is not None:
            return self._contract(symbol, ratio, quantity, snapshot_options={
                'order_retry_deadline_ms': deadline_ms, 'entry_stage': stage})
        return self._contract(symbol, ratio, quantity)

    def contract_capital(self):
        equity = self.equity()
        return min(equity, self.live_allocation) if self.live_allocation is not None else equity

    def verify_live_margin_budget(self, positions, quantity, leverage, price):
        if self.live_allocation is None and not self.use_account_equity:
            return
        committed = sum((number(p.get('initialMargin'), positive=True) for p in positions), Decimal(0))
        order_margin = quantity * price / leverage
        if committed + order_margin > self.contract_capital():
            raise CopyBlocked('entry_exceeds_live_margin_allocation')

    def verify_refreshed_entry_budget(self, contract, quantity, price):
        positions = [p for p in self._request('GET', 'user/positions')
                     if number(p['positionAmt']) != 0]
        self.verify_live_margin_budget(positions, quantity, contract.leverage, price)

    def entry_brackets(self, contract):
        try:
            return contract.entry_brackets(require_pair=False)
        except CopyBlocked as error:
            if str(error) != 'entry_requires_single_full_position_market_sl_and_tp':
                raise
            # Ladders and limit exits cannot be attached atomically by this API.
            # Keep their exact order types and place them through the durable
            # exit dispatcher after the entry has been confirmed.
            return {}

    def entry_price_parameters(self, side, source_price, rules):
        if self.adverse_entry_limit is not None:
            tick = number(rules['price_tick'], positive=True)
            boundary = source_price * (1 + self.adverse_entry_limit if side == 'BUY'
                                       else 1 - self.adverse_entry_limit)
            price = (boundary / tick).to_integral_value(
                rounding=ROUND_FLOOR if side == 'BUY' else ROUND_CEILING) * tick
            if price <= 0:
                raise CopyBlocked('entry_price_limit_below_exchange_tick')
            return dict(type='LIMIT', timeInForce='FOK', price=format(price, 'f'))
        deviation = number(rules['price'], positive=True) / source_price - 1
        adverse = deviation if side == 'BUY' else -deviation
        if adverse > Decimal('.001'):
            raise CopyBlocked('cross_exchange_entry_price_deviation_exceeds_0.1_percent')
        return {}

    def opening_parameters(self, signal_id, symbol, side, quantity, deadline_ms):
        with sqlite3.connect(self.journal_path) as db:
            saved = db.execute('SELECT parameters FROM bingx_submissions WHERE client_id=?',
                               (self.client_id(signal_id),)).fetchone()
        if saved:
            # An ambiguous/successful old submission is reconciled, never
            # rewritten using newer source stops and never sent twice.
            params = json.loads(saved[0])
            return {key: params[key] for key in ('stopLoss', 'takeProfit', 'type', 'price', 'timeInForce')
                    if key in params}
        if self.account_stream is not None:
            self.account_stream.require_ready()
        if self.open_blocker:
            raise CopyBlocked(self.open_blocker)
        if self.context is None or self.context[0]['orderId'] != signal_id:
            raise CopyBlocked('missing_signal_contract_context')
        event, before, ratio = self.context
        with sqlite3.connect(self.journal_path) as db:
            if db.execute('SELECT 1 FROM copy_contracts WHERE symbol=? AND epoch<>?',
                          (symbol, event['positionId'])).fetchone():
                raise ReconciliationRequired('Previous epoch protection cleanup required before entry')
            if db.execute('SELECT 1 FROM locally_exited_epochs WHERE epoch=?', (event['positionId'],)).fetchone():
                raise CopyBlocked('local_protection_filled_do_not_reopen_epoch')
        if not ratio or not number(ratio, positive=True):
            raise CopyBlocked('invalid_copy_ratio')
        expected = number(event['quantity'], positive=True) * number(ratio, positive=True)
        if quantity > expected:
            raise CopyBlocked('minimum_order_would_increase_source_risk')
        require_entry_deadline(deadline_ms)
        all_positions = [p for p in self._request('GET', 'user/positions')
                         if number(p['positionAmt']) != 0]
        with sqlite3.connect(self.journal_path) as db:
            has_positions_table = db.execute("SELECT 1 FROM sqlite_master WHERE name='copied_positions'").fetchone()
            managed_symbols = ({r[0] for r in db.execute(
                'SELECT c.symbol FROM copy_contracts c JOIN copied_positions p ON p.epoch=c.epoch')}
                if has_positions_table else set())
        peer_symbols = self.reserved_peer_symbols()
        if symbol in peer_symbols:
            raise CopyBlocked('symbol_reserved_by_another_trader')
        if any(p.get('symbol') not in managed_symbols | peer_symbols for p in all_positions):
            raise CopyBlocked('manual_or_unowned_position_requires_separate_copy_account')
        if (self.environment == 'demo' or self.demo_parity) and before:
            # One request per endpoint, no order writes in parallel. Keep the
            # whole-account read above and the final pre-dispatch checks below.
            with ThreadPoolExecutor(max_workers=2) as pool:
                position_read = pool.submit(self._positions, symbol)
                order_read = pool.submit(self._orders, symbol)
                positions, orders = position_read.result(), order_read.result()
        else:
            positions, orders = self._positions(symbol), self._orders(symbol)
        with sqlite3.connect(self.journal_path) as db:
            owned_ids = {r[0] for r in db.execute('SELECT order_id FROM copy_exit_orders')}
        if any(str(o.get('orderID', o.get('orderId'))) not in owned_ids for o in orders):
            raise CopyBlocked('unowned_target_orders_prevent_exclusive_mirroring')
        actual = sum(abs(number(p['positionAmt'])) for p in positions)
        contract = self._entry_contract(symbol, ratio, actual + quantity, deadline_ms, stage='preflight')
        rules = self._rules(symbol)
        source_price = number(event.get('price'), positive=True)
        price_params = self.entry_price_parameters(side, source_price, rules)
        self.verify_live_margin_budget(all_positions, quantity, contract.leverage,
                                       max(source_price, number(rules['price'], positive=True)))
        if (side == 'BUY') != (contract.position_side == 'LONG'):
            raise CopyBlocked('source_reversed_before_dispatch')
        brackets = self.entry_brackets(contract)
        if (self.environment == 'demo' or self.demo_parity) and before:
            with ThreadPoolExecutor(max_workers=3) as pool:
                leverage_read = pool.submit(self._request, 'GET', 'trade/leverage', symbol=symbol)
                margin_read = pool.submit(self._request, 'GET', 'trade/marginType', symbol=symbol)
                hedge_read = pool.submit(self.hedge_mode)
                leverage, margin, hedge = leverage_read.result(), margin_read.result(), hedge_read.result()
        else:
            leverage = self._request('GET', 'trade/leverage', symbol=symbol)
            margin = self._request('GET', 'trade/marginType', symbol=symbol)
            hedge = self.hedge_mode()
        changes = settings_plan(contract, leverage, margin, hedge=hedge,
                                target_has_position=bool(positions), target_has_orders=bool(orders))
        for method, path, parameters in changes:
            require_entry_deadline(deadline_ms)
            if not self.trading_enabled:
                raise CopyBlocked('settings_mutation_disabled')
            self._request(method, path, _deadline_ms=deadline_ms, **parameters)
        verify_target_settings(contract,
            self._request('GET', 'trade/leverage', symbol=symbol),
            self._request('GET', 'trade/marginType', symbol=symbol))
        require_entry_deadline(deadline_ms)
        # Recheck source settings/orders after changing exchange configuration.
        latest = self._entry_contract(symbol, ratio, actual + quantity, deadline_ms, stage='pre_dispatch')
        protection_refreshed = False
        if latest.fingerprint() != contract.fingerprint():
            old_exits = set(contract.exits)
            added = tuple(order for order in latest.exits if order not in old_exits)
            if (self.refresh_new_entry_take_profit and (self.environment == 'demo' or self.demo_parity)
                    and deadline_ms is not None and not before and not actual
                    and replace(latest, exits=contract.exits).fingerprint() == contract.fingerprint()
                    and len(latest.exits) == len(contract.exits) + 1
                    and old_exits.issubset(latest.exits)
                    and not any(order.kind.startswith('TAKE_PROFIT') for order in contract.exits)
                    and len(added) == 1 and added[0].kind == 'TAKE_PROFIT_MARKET'
                    and added[0].full_position):
                # Demo only: for a first, whole-position TP appearing after
                # preflight, rebuild once under the original signal deadline.
                # A further change, even to another valid TP, aborts the entry.
                confirmed = self._entry_contract(
                    symbol, ratio, actual + quantity, deadline_ms, stage='pre_dispatch_refresh')
                if confirmed.fingerprint() != latest.fingerprint():
                    raise CopyBlocked('source_contract_changed_before_dispatch')
                latest = confirmed
                brackets = self.entry_brackets(latest)
                protection_refreshed = True
            else:
                # The existing growth path cannot accept reductions, reversals,
                # changed settings or amended protection.
                unchanged = replace(latest, source_quantity=contract.source_quantity)
                if (number(latest.source_quantity, positive=True)
                        < number(contract.source_quantity, positive=True)
                        or unchanged.fingerprint() != contract.fingerprint()):
                    raise CopyBlocked('source_contract_changed_before_dispatch')
            self.verify_refreshed_entry_budget(latest, quantity, max(
                source_price, number(rules['price'], positive=True)))
            require_entry_deadline(deadline_ms)
            contract = latest
        if self.account_stream is not None:
            self.account_stream.require_ready()
        epoch = event['positionId']
        recorded_contract = {**asdict(contract), 'entry_brackets_attached': bool(brackets)}
        with sqlite3.connect(self.journal_path) as db:
            db.execute('INSERT OR REPLACE INTO copy_contracts VALUES (?,?,?,?)',
                       (epoch, symbol, str(ratio), json.dumps(recorded_contract, sort_keys=True)))
            db.execute('INSERT OR IGNORE INTO copy_entry_children '
                       '(signal_id,epoch,symbol,quantity,before_ids,contract) VALUES (?,?,?,?,?,?)',
                       (signal_id, epoch, symbol, str(quantity),
                        json.dumps([str(o.get('orderID', o.get('orderId'))) for o in orders]),
                        json.dumps(recorded_contract, sort_keys=True)))
        if protection_refreshed:
            print(json.dumps({'copy_status': 'demo_entry_protection_refreshed',
                              'symbol': symbol, 'signal_id': signal_id}), flush=True)
        return {**brackets, **price_params}

    def submit(self, signal_id, symbol, side, quantity, *, reduce_only=False, deadline_ms=None):
        self.verify_account_identity()
        result = super().submit(signal_id, symbol, side, quantity,
                                reduce_only=reduce_only, deadline_ms=deadline_ms)
        if not reduce_only:
            self.check_entry_result(signal_id, symbol, result.get('order', result))
            self.adopt_entry_children(signal_id)
        return result

    def check_entry_result(self, signal_id, symbol, order):
        """Certify terminal zero/partial execution without replaying its remainder."""
        if order.get('status') == 'FILLED':
            with sqlite3.connect(self.journal_path) as db:
                saved = db.execute('SELECT parameters FROM bingx_submissions WHERE client_id=?',
                                   (self.client_id(signal_id),)).fetchone()
            params = json.loads(saved[0]) if saved else {}
            if params.get('type') == 'LIMIT' and params.get('timeInForce') == 'FOK':
                price, limit = number(order.get('avgPrice'), positive=True), number(params['price'], positive=True)
                if (price > limit if params['side'] == 'BUY' else price < limit):
                    raise ReconciliationRequired('Entry execution exceeded immutable price limit')
        if order.get('status') not in ('CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED'):
            return
        if 'executedQty' not in order:
            return
        filled = number(order['executedQty'])
        if filled < 0:
            raise ReconciliationRequired('Invalid terminal entry execution')
        from .bingx_account_stream import order_id
        try:
            order_id(order.get('orderID', order.get('orderId')))
        except ValueError:
            raise ReconciliationRequired('Terminal entry lacks exchange identity') from None
        client_id = self.client_id(signal_id)
        with sqlite3.connect(self.journal_path) as db:
            saved = db.execute('SELECT parameters FROM bingx_submissions WHERE client_id=?', (client_id,)).fetchone()
            child = db.execute('SELECT quantity,before_ids,contract FROM copy_entry_children WHERE signal_id=?',
                               (signal_id,)).fetchone()
            if not saved or not child:
                raise ReconciliationRequired('Terminal entry lacks immutable preparation metadata')
            params = json.loads(saved[0])
            if (order.get('symbol') != symbol or order.get('side') != params['side']
                    or order.get('type') != params['type']
                    or order.get('positionSide') != params['positionSide']
                    or order.get('clientOrderID', order.get('clientOrderId')) != client_id
                    or number(order.get('origQty'), positive=True) != number(params['quantity'], positive=True)):
                raise ReconciliationRequired('Terminal entry response differs from saved request')
            if filled:
                prior = db.execute('SELECT response FROM copy_partial_entries WHERE signal_id=?', (signal_id,)).fetchone()
                if prior:
                    if terminal_entry_signature(json.loads(prior[0])) != terminal_entry_signature(order):
                        raise ReconciliationRequired('Terminal entry receipt changed after confirmation')
                    return
            before = number(json.loads(child[2])['target_quantity']) - number(child[0], positive=True)
            before_ids = set(json.loads(child[1]))
            positions = self._positions(symbol)
            side = 'LONG' if params['side'] == 'BUY' else 'SHORT'
            if (filled > number(child[0], positive=True) or before < 0
                    or sum((abs(number(p['positionAmt'])) for p in positions), Decimal(0)) != before + filled
                    or any(p.get('positionSide') != side for p in positions)
                    or (not filled and any(str(o.get('orderID', o.get('orderId'))) not in before_ids
                           for o in self._orders(symbol)))):
                raise ReconciliationRequired('Terminal entry changed exposure or left unexpected protection')
            if filled:
                if filled >= number(child[0], positive=True):
                    raise ReconciliationRequired('Terminal entry must have a strictly partial execution')
                payload = json.dumps(order, sort_keys=True)
                prior = db.execute('SELECT response FROM copy_partial_entries WHERE signal_id=?', (signal_id,)).fetchone()
                if prior and terminal_entry_signature(json.loads(prior[0])) != terminal_entry_signature(order):
                    raise ReconciliationRequired('Terminal entry receipt changed after confirmation')
                db.execute('INSERT OR IGNORE INTO copy_partial_entries VALUES (?,?,?)',
                           (signal_id, payload, time.time_ns() // 1_000_000))
                return
            db.execute('INSERT OR REPLACE INTO copy_zero_entries VALUES (?,?,?)',
                       (signal_id, json.dumps(order, sort_keys=True), time.time_ns() // 1_000_000))
            db.execute('UPDATE copy_entry_children SET adopted=1 WHERE signal_id=?', (signal_id,))
        raise EntryUnfilled('Exchange confirmed terminal entry with zero execution',
                            reason='entry_cancelled_without_execution')

    def confirmed_partial_quantity(self, signal_id, order, requested):
        with sqlite3.connect(self.journal_path) as db:
            row = db.execute('SELECT response FROM copy_partial_entries WHERE signal_id=?', (signal_id,)).fetchone()
        if not row or terminal_entry_signature(json.loads(row[0])) != terminal_entry_signature(order):
            raise ReconciliationRequired('Terminal execution lacks an immutable verified receipt')
        filled = number(order.get('executedQty'), positive=True)
        if filled >= requested:
            raise ReconciliationRequired('Invalid partial execution quantity')
        return filled

    def commit_partial_ratio(self, db, epoch, ratio):
        db.execute('UPDATE copy_contracts SET ratio=? WHERE epoch=?', (str(ratio), epoch))

    def close_plan_satisfied_by_protection(self, signal_id, epoch, symbol):
        # Accepted/unknown close requests must still be reconciled by their
        # immutable client ID. Only unsent or definitive rejections qualify.
        if self.needs_reconciliation(signal_id):
            return False
        with sqlite3.connect(self.journal_path) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='copy_close_attempts'").fetchone():
                pending = db.execute('SELECT signal_id FROM copy_close_attempts WHERE root_id=? AND response IS NULL',
                                     (signal_id,)).fetchall()
                if any(self.has_submission(row[0]) and self.needs_reconciliation(row[0]) for row in pending):
                    return False
            proof = db.execute('SELECT 1 FROM locally_exited_epochs WHERE epoch=? AND reason=?',
                               (epoch, 'confirmed_bot_protection_fill')).fetchone()
            remaining = db.execute('SELECT 1 FROM copied_positions WHERE epoch=?', (epoch,)).fetchone()
        if not proof or remaining:
            return False
        self.verify_account_identity()
        if self._positions(symbol):
            raise ReconciliationRequired('Position appeared after confirmed local exit; do not abandon close plan')
        return True

    def _reduction_request(self, signal_id, symbol, side, quantity):
        client_id = self.client_id(signal_id)
        with sqlite3.connect(self.journal_path) as db:
            saved = db.execute('SELECT parameters FROM bingx_submissions WHERE client_id=?', (client_id,)).fetchone()
        if not saved:
            raise ReconciliationRequired('Reduction lacks a saved exchange request')
        params = json.loads(saved[0])
        position = 'LONG' if side == 'SELL' else 'SHORT'
        if (params.get('symbol') != symbol or params.get('side') != side or params.get('type') != 'MARKET'
                or params.get('clientOrderId') != client_id or number(params.get('quantity'), positive=True) != quantity
                or (params.get('positionSide') == 'BOTH' and params.get('reduceOnly') != 'true')
                or (params.get('positionSide') != 'BOTH' and params.get('positionSide') != position)):
            raise ReconciliationRequired('Reduction request is not the intended risk-reducing order')
        return params

    def reduction_rejection_receipt(self, signal_id, symbol, side, quantity):
        if not self.has_submission(signal_id) or self.needs_reconciliation(signal_id):
            return None
        self._reduction_request(signal_id, symbol, side, quantity)
        with sqlite3.connect(self.journal_path) as db:
            row = db.execute('SELECT code FROM bingx_submission_errors WHERE client_id=?',
                             (self.client_id(signal_id),)).fetchone()
        return {'kind': 'definitive_api_rejection', 'code': row[0]} if row else None

    def confirmed_reduction_quantity(self, signal_id, symbol, side, quantity, order):
        params = self._reduction_request(signal_id, symbol, side, quantity)
        from .bingx_account_stream import order_id
        if (order.get('status') not in ('FILLED', 'CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED')
                or order.get('symbol') != symbol or order.get('side') != side
                or order.get('type') != params['type'] or order.get('positionSide') != params['positionSide']
                or order.get('clientOrderID', order.get('clientOrderId')) != params['clientOrderId']
                or number(order.get('origQty'), positive=True) != quantity):
            raise ReconciliationRequired('Reduction outcome is not confirmed terminal execution')
        order_id(order.get('orderID', order.get('orderId')))
        filled = number(order.get('executedQty'))
        if not 0 <= filled <= quantity or (order.get('status') == 'FILLED' and filled != quantity):
            raise ReconciliationRequired('Invalid terminal reduction quantity')
        return filled

    def adopt_entry_children(self, signal_id):
        from .full_copy_contract import ExitOrder
        with sqlite3.connect(self.journal_path) as db:
            row = db.execute('SELECT epoch,symbol,quantity,before_ids,contract,adopted '
                             'FROM copy_entry_children WHERE signal_id=?', (signal_id,)).fetchone()
            if not row or row[-1]:
                return
            epoch, symbol, quantity, before_json, contract_json, _ = row
            parent_id = self.client_id(signal_id)
            parent = self.order(symbol, parent_id)
            parent = parent.get('order', parent)
            partial = db.execute('SELECT response FROM copy_partial_entries WHERE signal_id=?', (signal_id,)).fetchone()
            partial = bool(partial and terminal_entry_signature(json.loads(partial[0])) == terminal_entry_signature(parent))
            if not partial and (parent.get('status') != 'FILLED' or number(parent.get('executedQty')) != number(quantity)):
                raise ReconciliationRequired('Entry is not fully confirmed; protection adoption blocked')
            before_ids = set(json.loads(before_json))
            new_orders = [o for o in self._orders(symbol)
                          if str(o.get('orderID', o.get('orderId'))) not in before_ids]
            contract = json.loads(contract_json)
            if partial:
                # The unfilled remainder is terminal, never resubmitted. Build
                # protection for the actual new exposure, rounding down only.
                from .full_copy_contract import scaled_quantity
                old_total = number(contract['target_quantity'], positive=True)
                new_total = old_total - number(quantity) + number(parent['executedQty'], positive=True)
                rules = self._rules(symbol)
                for spec in contract['exits']:
                    spec['quantity'] = str(new_total if spec['full_position'] else scaled_quantity(
                        spec['quantity'], new_total / old_total, rules['quantity_step'],
                        rules['minimum_quantity'], rules['minimum_notional'], rules['price']))
                contract['target_quantity'] = str(new_total)
                # Attached orders must first be proved and adopted below; a
                # source with no surviving attachments uses detached dispatch.
                already_owned = {o['order_id'] for o in self._owned(db, epoch).values()}
                if not any(str(o.get('orderID', o.get('orderId'))) not in already_owned for o in new_orders):
                    contract['entry_brackets_attached'] = False
            if not contract.get('entry_brackets_attached', True):
                if not contract['exits']:
                    if new_orders:
                        raise ReconciliationRequired('Unprotected source entry left unexpected target orders')
                    db.execute('UPDATE copy_entry_children SET adopted=1 WHERE signal_id=?', (signal_id,))
                    return
                owned_ids = {o['order_id'] for o in self._owned(db, epoch).values()}
                if any(str(o.get('orderID', o.get('orderId'))) not in owned_ids for o in new_orders):
                    raise ReconciliationRequired('Unexpected orders during initial protection setup')
                if db.execute('SELECT 1 FROM copy_exit_dispatch WHERE result IS NULL LIMIT 1').fetchone():
                    raise ReconciliationRequired('Pending initial protection requires read-only recovery')
                hedge = self.hedge_mode()
                specs = tuple(ExitOrder(**raw) for raw in contract['exits'])
                from .full_copy_contract import CopyContract
                current = CopyContract(**{**{k:v for k,v in contract.items()
                                            if k != 'entry_brackets_attached'}, 'exits': specs})
                for change in exit_sync_plan(current, self._owned(db, epoch), hedge=hedge):
                    if self._dispatch_exit(db, epoch, change, symbol):
                        break  # Reconcile the fill against the copied position next cycle.
                db.execute('UPDATE copy_entry_children SET adopted=1 WHERE signal_id=?', (signal_id,))
                print(json.dumps({'copy_mode':self.environment,'source_exit_orders':len(contract['exits']),
                                  'invented_protection':False}), flush=True)
                return
            if len(new_orders) != len(contract['exits']):
                new_orders = self._recover_entry_children(parent, symbol, before_ids, new_orders)
                if len(new_orders) != len(contract['exits']):
                    raise ReconciliationRequired('Entry attached protection count differs from request')
            hedge = self.hedge_mode()
            matched = set()
            for raw in contract['exits']:
                spec = ExitOrder(**{**raw, 'quantity': quantity})
                params = spec.bingx(symbol, hedge=hedge)
                matches = [o for o in new_orders if self._matches(o, params)]
                if not matches and partial:
                    # Exchanges can size attached children to the executed
                    # amount instead of the original entry request.
                    params = ExitOrder(**raw).bingx(symbol, hedge=hedge)
                    matches = [o for o in new_orders if self._matches(o, params)]
                if len(matches) != 1:
                    raise ReconciliationRequired('Entry SL/TP not confirmed uniquely on exchange')
                oid = str(matches[0].get('orderID', matches[0].get('orderId', '')))
                if not oid or oid in matched:
                    raise ReconciliationRequired('Attached protection identity ambiguous')
                matched.add(oid)
                canonical = raw['source_id']
                if db.execute('SELECT 1 FROM copy_exit_orders WHERE epoch=? AND source_id=?', (epoch, canonical)).fetchone():
                    canonical += '#'+oid
                db.execute('INSERT OR IGNORE INTO copy_exit_orders VALUES (?,?,?,?)',
                           (epoch, canonical, oid, json.dumps(params, sort_keys=True)))
            if partial:
                from .full_copy_contract import CopyContract
                current = CopyContract(**{**{k:v for k,v in contract.items()
                                            if k != 'entry_brackets_attached'},
                                          'exits': tuple(ExitOrder(**raw) for raw in contract['exits'])})
                for change in exit_sync_plan(current, self._owned(db, epoch), hedge=hedge):
                    if self._dispatch_exit(db, epoch, change, symbol):
                        break
            db.execute('UPDATE copy_entry_children SET adopted=1 WHERE signal_id=?', (signal_id,))

    def _recover_entry_children(self, parent, symbol, before_ids, active):
        from .bingx_account_stream import order_id
        try:
            parent_id = order_id(parent.get('orderID', parent.get('orderId')))
        except ValueError:
            raise ReconciliationRequired('Entry parent identity missing for protection recovery') from None
        if parent.get('symbol', symbol) != symbol:
            raise ReconciliationRequired('Entry parent symbol differs during protection recovery')
        with sqlite3.connect(self.event_journal_path) as events:
            linked = [r[0] for r in events.execute(
                'SELECT order_id FROM copy_exchange_links WHERE parent_id=? AND symbol=?', (parent_id, symbol))]
        candidates = {str(o.get('orderID', o.get('orderId'))): o for o in active}
        for oid in linked:
            if oid in before_ids:
                raise ReconciliationRequired('Parent-linked child predates entry; inspect exchange')
            if oid in candidates:
                continue
            response = self._request('GET', 'trade/order', symbol=symbol, orderId=oid)
            order = response.get('order', response)
            if (not self._protective_identity(order, oid)
                    or order.get('symbol') != symbol
                    or order.get('status') not in ('FILLED', 'CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED')
                    or 'executedQty' not in order
                    or not 0 <= number(order['executedQty']) <= number(order.get('origQty'), positive=True)):
                raise ReconciliationRequired('Parent-linked protection outcome not confirmed')
            candidates[oid] = order
        return list(candidates.values())

    def _owned(self, db, epoch):
        rows = db.execute('SELECT source_id,order_id,parameters FROM copy_exit_orders WHERE epoch=?', (epoch,))
        return {s: {'order_id': i, 'parameters': json.loads(p)} for s, i, p in rows}

    def synchronize_exits(self, copy_db):
        """Detect changes, own attached exits, mirror updates with a durable fence.

        Any uncertain exchange result blocks all later protection mutations;
        restarting cannot cause another POST for that operation.
        """
        self.verify_account_identity()
        with sqlite3.connect(self.journal_path) as db:
            # Preparing an entry reserves its protection metadata before the
            # durable POST claim. Expiry or a pre-dispatch read failure can
            # leave this reservation behind, even though no order was sent.
            for signal_id, epoch in db.execute(
                    'SELECT signal_id,epoch FROM copy_entry_children WHERE adopted=0').fetchall():
                if self.needs_reconciliation(signal_id):
                    continue  # Accepted/ambiguous requests retain their fence.
                db.execute('DELETE FROM copy_entry_children WHERE signal_id=?', (signal_id,))
                if (not copy_db.execute('SELECT 1 FROM copied_positions WHERE epoch=?', (epoch,)).fetchone()
                        and not db.execute('SELECT 1 FROM copy_entry_children WHERE epoch=?', (epoch,)).fetchone()
                        and not db.execute('SELECT 1 FROM copy_exit_orders WHERE epoch=?', (epoch,)).fetchone()):
                    db.execute('DELETE FROM copy_contracts WHERE epoch=?', (epoch,))
                db.commit()
                print(json.dumps({'copy_status': 'unaccepted_entry_reservation_released',
                                  'signal_id': signal_id}), flush=True)
            for (epoch,) in copy_db.execute('SELECT epoch FROM copied_positions'):
                if not db.execute('SELECT 1 FROM copy_contracts WHERE epoch=?', (epoch,)).fetchone():
                    raise ReconciliationRequired('Legacy copied position lacks verified protection contract')
            for dispatch_id, epoch, payload, oid, result in db.execute(
                    'SELECT d.id,d.epoch,d.payload,r.order_id,r.response FROM copy_exit_dispatch d '
                    'LEFT JOIN copy_exit_receipts r ON r.dispatch_id=d.id WHERE d.result IS NULL').fetchall():
                change = json.loads(payload)
                if change['action'] == 'cancel':
                    self._recover_cancellation(db, dispatch_id, epoch, change)
                    continue
                if not oid:
                    client_id = change.get('recovery_client_id')
                    if change['action'] != 'create' or not client_id:
                        raise ReconciliationRequired('Ambiguous protection operation; inspect exchange before resuming')
                    response = self._request('GET', 'trade/order', symbol=change['parameters']['symbol'],
                                             clientOrderId=client_id)
                    order = response.get('order', response)
                    oid = str(order.get('orderID', order.get('orderId', '')))
                    if (not oid.isdigit() or oid == '0'
                            or order.get('clientOrderID', order.get('clientOrderId')) != client_id):
                        raise ReconciliationRequired('Ambiguous protection: recovery lacks matching client identity')
                    db.execute('INSERT INTO copy_exit_receipts VALUES (?,?,?)',
                               (dispatch_id, oid, json.dumps(response)))
                    db.commit()
                    result = json.dumps(response)
                self._confirm_exit(db, dispatch_id, epoch, change, oid, json.loads(result))
            if db.execute('SELECT 1 FROM copy_entry_children WHERE adopted=0 LIMIT 1').fetchone():
                raise ReconciliationRequired('Unadopted entry protection; reconcile parent and children before resuming')
            for epoch, symbol, ratio, payload in db.execute('SELECT * FROM copy_contracts').fetchall():
                row = copy_db.execute('SELECT quantity FROM copied_positions WHERE epoch=?', (epoch,)).fetchone()
                positions = self._positions(symbol)
                if not row:
                    if copy_db.execute("SELECT 1 FROM sqlite_master WHERE name='copy_plans'").fetchone():
                        for (signal_id,) in db.execute('SELECT signal_id FROM copy_entry_children WHERE epoch=?', (epoch,)):
                            if copy_db.execute('SELECT 1 FROM copy_plans p WHERE p.id=? '
                                    'AND NOT EXISTS (SELECT 1 FROM copied_signals s WHERE s.id=p.id) '
                                    'AND NOT EXISTS (SELECT 1 FROM copy_skips k WHERE k.id=p.id)', (signal_id,)).fetchone():
                                raise ReconciliationRequired('Entry journal not committed; reconcile parent before cleanup')
                    if positions:
                        raise ReconciliationRequired('Exchange exposure exists without a copy position')
                    # No new entry until every owned stale exit is gone.
                    for sid, old in self._owned(db, epoch).items():
                        self._dispatch_exit(db, epoch, dict(action='cancel', source_id=sid, order_id=old['order_id']), symbol)
                        db.execute('DELETE FROM copy_exit_orders WHERE epoch=? AND source_id=?', (epoch, sid))
                    db.execute('DELETE FROM copy_contracts WHERE epoch=?', (epoch,)); db.commit()
                    continue
                qty = number(row[0], positive=True)
                actual = sum(abs(number(p['positionAmt'])) for p in positions)
                if len(positions) > 1:
                    raise ReconciliationRequired('Multiple target positions conflict with source one-way exposure')
                if actual != qty:
                    self._reconcile_protective_fills(db, copy_db, epoch, symbol, qty, actual)
                    qty = actual
                    if not qty:
                        # Cleanup sibling protective orders on the next pass.
                        continue
                prior = json.loads(payload)
                actual_lev = self._request('GET', 'trade/leverage', symbol=symbol)
                actual_margin = self._request('GET', 'trade/marginType', symbol=symbol)
                # Source position can be flat while the pending close fill is
                # waiting in the ordered feed; keep current protection then.
                try:
                    contract = self._contract(symbol, number(ratio, positive=True), qty,
                                              for_exit_sync=True)
                except CopyBlocked as error:
                    # Existing protection is retained; worker may still process
                    # risk-reducing source fills, but cannot add new exposure.
                    self.open_blocker = str(error)
                    print(json.dumps({'copy_status': 'source_protection_blocked', 'reason': str(error)}), flush=True)
                    continue
                hedge = self.hedge_mode()
                owned = self._owned(db, epoch)
                orders = self._orders(symbol)
                desired = {o.source_id: o.bingx(symbol, hedge=hedge) for o in contract.exits}
                if not owned and desired and self.required_source_protection:
                    raise ReconciliationRequired('Protection ownership metadata missing; never adopt manual orders')
                # Actual existence/configuration is checked every cycle,
                # including after restart, not just against cached requests.
                by_id = {str(o.get('orderID', o.get('orderId'))): o for o in orders}
                if set(by_id) != {o['order_id'] for o in owned.values()}:
                    raise ReconciliationRequired('Unowned target orders prevent exclusive protection synchronization')
                for sid, old in owned.items():
                    if old['order_id'] not in by_id or not self._matches(by_id[old['order_id']], old['parameters']):
                        raise ReconciliationRequired('Owned protection disappeared or differs on exchange')
                if actual_margin.get('marginType') != contract.margin_type:
                    raise CopyBlocked('margin_mode_changed_with_live_position_requires_reconciliation')
                side_key = 'longLeverage' if contract.position_side == 'LONG' else 'shortLeverage'
                max_key = 'maxLongLeverage' if contract.position_side == 'LONG' else 'maxShortLeverage'
                if contract.isolated_collateral_adjusted and not self.supports_isolated_collateral:
                    self.open_blocker = 'isolated_collateral_requires_separate_verified_transfer'
                    print(json.dumps({'copy_status': 'isolated_collateral_changed',
                                      'symbol': symbol, 'reason': self.open_blocker}), flush=True)
                elif number(actual_lev.get(side_key)) != contract.leverage:
                    if not self.trading_enabled or contract.leverage > number(actual_lev.get(max_key), positive=True):
                        raise CopyBlocked('live_leverage_change_not_available')
                    # Idempotent setting update only after ownership and
                    # protection are verified. Readback is mandatory.
                    self._request('POST', 'trade/leverage', symbol=symbol,
                                  side=contract.position_side if hedge else 'BOTH',
                                  leverage=contract.leverage)
                    actual_lev = self._request('GET', 'trade/leverage', symbol=symbol)
                if not contract.isolated_collateral_adjusted or self.supports_isolated_collateral:
                    verify_target_settings(contract, actual_lev, actual_margin)
                for change in exit_sync_plan(contract, owned, hedge=hedge):
                    if self._dispatch_exit(db, epoch, change, symbol):
                        remaining = sum(abs(number(p['positionAmt'])) for p in self._positions(symbol))
                        self._reconcile_protective_fills(db, copy_db, epoch, symbol, qty, remaining)
                        break
                db.execute('UPDATE copy_contracts SET payload=? WHERE epoch=?',
                           (json.dumps(asdict(contract), sort_keys=True), epoch)); db.commit()

    def _reconcile_protective_fills(self, db, copy_db, epoch, symbol, expected, actual):
        if actual < 0 or actual >= expected:
            raise ReconciliationRequired('Unexplained target position increase; do not add or resubmit')
        newly_filled = Decimal(0)
        updates = []
        terminal = []
        retired_terminal = []
        rows = db.execute('SELECT source_id,order_id,parameters FROM copy_exit_orders WHERE epoch=? '
                          'UNION ALL SELECT NULL,h.order_id,h.parameters FROM copy_exit_history h '
                          'WHERE h.epoch=? AND NOT EXISTS (SELECT 1 FROM copy_exit_orders o '
                          'WHERE o.epoch=h.epoch AND o.order_id=h.order_id)', (epoch, epoch)).fetchall()
        for sid, oid, payload in rows:
            result = self._request('GET', 'trade/order', symbol=symbol, orderId=oid)
            result = result.get('order', result)
            params = json.loads(payload)
            if (not self._protective_identity(result, oid)
                    or result.get('symbol') != symbol or result.get('side') != params['side']
                    or 'executedQty' not in result):
                raise ReconciliationRequired('Protective order identity or fill fields differ from owned order')
            filled = number(result['executedQty'])
            old = db.execute('SELECT executed_qty FROM copy_exit_fills WHERE order_id=?', (oid,)).fetchone()
            prior = number(old[0]) if old else Decimal(0)
            if filled < prior or filled > number(params['quantity'], positive=True):
                raise ReconciliationRequired('Invalid protective fill reconciliation')
            newly_filled += filled - prior
            updates.append((oid, str(filled)))
            if result.get('status') in ('FILLED', 'CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED'):
                if sid is None:
                    retired_terminal.append((epoch, oid))
                else:
                    terminal.append((epoch, sid))
        if newly_filled != expected - actual:
            raise ReconciliationRequired('Position change not explained by confirmed bot-owned protective fills')
        # Keep the verified fill and position update atomic on the worker's DB.
        same_file = db.execute('PRAGMA database_list').fetchone()[2]
        same_file = same_file and same_file == copy_db.execute('PRAGMA database_list').fetchone()[2]
        db.executemany('INSERT OR REPLACE INTO copy_exit_fills VALUES (?,?)', updates)
        # Retire only after its confirmed fills explain the position change.
        # Otherwise removing a just-filled stop would erase the evidence.
        db.executemany('DELETE FROM copy_exit_orders WHERE epoch=? AND source_id=?', terminal)
        db.executemany('DELETE FROM copy_exit_history WHERE epoch=? AND order_id=?', retired_terminal)
        if actual:
            # Partial protection execution leaves a managed position. It must
            # not prohibit genuinely new source adds as if the epoch were flat.
            db.execute('DELETE FROM locally_exited_epochs WHERE epoch=? AND reason=?',
                       (epoch, 'confirmed_bot_protection_fill'))
        else:
            db.execute('INSERT OR REPLACE INTO locally_exited_epochs VALUES (?,?)',
                       (epoch, 'confirmed_bot_protection_fill'))
        if not same_file:
            db.commit()
        target_db = db if same_file else copy_db
        with target_db:
            if actual:
                target_db.execute('UPDATE copied_positions SET quantity=? WHERE epoch=?', (str(actual), epoch))
            else:
                target_db.execute('DELETE FROM copied_positions WHERE epoch=?', (epoch,))

    @staticmethod
    def _protective_identity(order, owned_id):
        """BingX gives a triggered conditional order a new execution ID.

        Accept that ID only through the signed response's exact triggerOrderId.
        Matching symbol/size alone never establishes order ownership.
        Keep fill accounting keyed by the original owned trigger ID.
        """
        from .bingx_account_stream import order_id
        try:
            actual = order_id(order.get('orderID', order.get('orderId')))
            owned = order_id(owned_id)
            if actual == owned:
                return True
            trigger = order_id(order.get('triggerOrderId'))
        except ValueError:
            return False
        return (trigger == owned
                and order.get('type') in ('STOP', 'STOP_MARKET', 'TAKE_PROFIT', 'TAKE_PROFIT_MARKET')
                and order.get('status') in ('FILLED', 'PARTIALLYFILLED', 'PARTIALLY_FILLED',
                                            'CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED'))

    @staticmethod
    def _matches(order, parameters):
        for key in ('symbol', 'side', 'positionSide', 'type'):
            if order.get(key) != parameters.get(key):
                return False
        for key, response_key in [('quantity', 'origQty'), ('stopPrice', 'stopPrice'), ('price', 'price')]:
            if key in parameters and number(order.get(response_key)) != number(parameters[key]):
                return False
        for key in ('workingType', 'timeInForce'):
            if key in parameters and order.get(key) != parameters[key]:
                return False
        if 'reduceOnly' in parameters and str(order.get('reduceOnly')).lower() != parameters['reduceOnly']:
            return False
        return True

    def _dispatch_exit(self, db, epoch, change, symbol):
        if not self.trading_enabled:
            raise CopyBlocked('protection_mutation_disabled')
        action = change['action']
        existing = None
        if action == 'cancel':
            if not db.execute('SELECT 1 FROM copy_exit_orders '
                              'WHERE epoch=? AND source_id=? AND order_id=?',
                              (epoch, change['source_id'], change['order_id'])).fetchone():
                raise ReconciliationRequired('Cancellation lacks owned order metadata')
            # A failed read has no uncertain write outcome. Prepare the
            # cancellation fence only after this read succeeds, still before
            # any DELETE. Otherwise a transient GET failure can freeze syncing.
            response = self._request('GET', 'trade/order', symbol=symbol, orderId=change['order_id'])
            existing = response.get('order', response)
            if (not self._protective_identity(existing, change['order_id'])
                    or existing.get('symbol') != symbol):
                raise ReconciliationRequired('Cancellation preflight order identity differs')
        payload = json.dumps(change, sort_keys=True)
        cursor = db.execute('INSERT INTO copy_exit_dispatch(epoch,source_id,action,payload) VALUES (?,?,?,?)',
                            (epoch, change['source_id'], change['action'], payload))
        dispatch_id = cursor.lastrowid
        # BingX documents clientOrderId only for MARKET and LIMIT. Conditional
        # orders must not be sent an unsupported recovery parameter.
        if change['action'] == 'create' and change['parameters']['type'] == 'LIMIT':
            change = {**change, 'recovery_client_id': hashlib.sha256(
                f'exit:{self.source_address.lower()}:{epoch}:{dispatch_id}'.encode()).hexdigest()[:40]}
            db.execute('UPDATE copy_exit_dispatch SET payload=? WHERE id=?',
                       (json.dumps(change, sort_keys=True), dispatch_id))
        db.commit()  # uncertainty fence must exist BEFORE the request
        if action == 'cancel':
            if existing.get('status') not in ('FILLED', 'CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED'):
                self._request('DELETE', 'trade/order', symbol=symbol, orderId=change['order_id'])
                response = self._request('GET', 'trade/order', symbol=symbol, orderId=change['order_id'])
                existing = response.get('order', response)
            return self._finish_cancellation(db, dispatch_id, epoch, change, symbol, existing)
        else:
            params = change['parameters']
            if action == 'replace':
                result = self._request('POST', 'trade/cancelReplace', version=1,
                    cancelOrderId=change['order_id'], cancelReplaceMode='STOP_ON_FAILURE', **params)
                oid = self._replacement_id(result, change['order_id'])
            else:
                recovery = ({'clientOrderId': change['recovery_client_id']}
                            if 'recovery_client_id' in change else {})
                result = self._request('POST', 'trade/order', **recovery, **params)
                result_order = result.get('order', result)
                oid = str(result_order.get('orderID', result_order.get('orderId', '')))
            if not oid.isdigit() or oid == '0':
                raise ReconciliationRequired('Protection response missing valid order ID')
            db.execute('INSERT INTO copy_exit_receipts VALUES (?,?,?)', (dispatch_id, oid, json.dumps(result)))
            db.commit()
            return self._confirm_exit(db, dispatch_id, epoch, change, oid, result)
        db.execute('UPDATE copy_exit_dispatch SET result=? WHERE id=?', (json.dumps(result), dispatch_id)); db.commit()
        return False

    def _recover_cancellation(self, db, dispatch_id, epoch, change):
        """Recover a completed cancellation by reads; never issue another DELETE."""
        owned = db.execute('SELECT parameters FROM copy_exit_orders '
                           'WHERE epoch=? AND source_id=? AND order_id=?',
                           (epoch, change['source_id'], change['order_id'])).fetchone()
        if not owned:
            raise ReconciliationRequired('Pending cancellation lacks owned order metadata')
        symbol = json.loads(owned[0])['symbol']
        response = self._request('GET', 'trade/order', symbol=symbol, orderId=change['order_id'])
        order = response.get('order', response)
        return self._finish_cancellation(db, dispatch_id, epoch, change, symbol, order)

    def _finish_cancellation(self, db, dispatch_id, epoch, change, symbol, order):
        owned = db.execute('SELECT parameters FROM copy_exit_orders WHERE epoch=? AND source_id=? AND order_id=?',
                           (epoch, change['source_id'], change['order_id'])).fetchone()
        if not owned:
            raise ReconciliationRequired('Cancellation lacks owned order metadata')
        params = json.loads(owned[0])
        filled = number(order.get('executedQty'))
        if (not self._protective_identity(order, change['order_id'])
                or order.get('symbol') != symbol
                or order.get('status') not in ('FILLED', 'CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED')
                or not 0 <= filled <= number(params['quantity'], positive=True)
                or (filled and order.get('side') != params['side'])
                or (order.get('status') == 'FILLED' and filled != number(params['quantity']))
                or any(str(o.get('orderId', o.get('orderID'))) == change['order_id']
                       for o in self._orders(symbol))):
            raise ReconciliationRequired('Cancellation outcome remains uncertain; inspect exchange')
        with db:
            if not filled:
                db.execute('DELETE FROM copy_exit_orders WHERE epoch=? AND source_id=?',
                           (epoch, change['source_id']))
            db.execute('UPDATE copy_exit_dispatch SET result=? WHERE id=?',
                       (json.dumps({'confirmed_cancel': order}), dispatch_id))
        return filled > 0

    def _confirm_exit(self, db, dispatch_id, epoch, change, oid, result):
        params = change['parameters']
        symbol = params['symbol']
        active = {str(o.get('orderID', o.get('orderId'))): o for o in self._orders(symbol)}
        if change['action'] == 'replace' and change['order_id'] in active:
            raise ReconciliationRequired('Old protection still open after replacement; inspect orders')
        match = active.get(oid)
        filled = False
        if not match:
            response = self._request('GET', 'trade/order', symbol=symbol, orderId=oid)
            terminal = response.get('order', response)
            executed = number(terminal.get('executedQty'))
            requested = number(params['quantity'], positive=True)
            # BingX cancels resting hedge exits when the position closes. A
            # terminal zero fill is conclusive only for an already-flat epoch;
            # it must not hold every future source behind a stale write fence.
            terminal_params = {k: v for k, v in params.items()
                               if k not in ('timeInForce', 'workingType') or k in terminal}
            if (terminal.get('status') in ('CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED')
                    and executed == 0 and self._protective_identity(terminal, oid)
                    and self._matches(terminal, terminal_params)
                    and db.execute("SELECT 1 FROM sqlite_master WHERE name='copied_positions'").fetchone()
                    and not db.execute('SELECT 1 FROM copied_positions WHERE epoch=?', (epoch,)).fetchone()
                    and not self._positions(symbol) and not active):
                with db:
                    db.execute('UPDATE copy_exit_dispatch SET result=? WHERE id=?',
                               (json.dumps({'confirmed_terminal_zero': terminal}), dispatch_id))
                return False
            if (self._protective_identity(terminal, oid)
                    and self._matches(terminal, params)
                    and ((terminal.get('status') == 'FILLED' and executed == requested)
                         or (terminal.get('status') in ('CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED')
                             and 0 < executed <= requested))):
                match, filled = terminal, True
        if not match or not self._matches(match, params):
            raise ReconciliationRequired('Protection creation/replacement unconfirmed; never resubmit blindly')
        with db:
            if change['action'] == 'replace':
                old = db.execute('SELECT parameters FROM copy_exit_orders '
                                 'WHERE epoch=? AND source_id=? AND order_id=?',
                                 (epoch, change['source_id'], change['order_id'])).fetchone()
                if not old:
                    raise ReconciliationRequired('Replacement lacks original owned protection metadata')
                db.execute('INSERT OR IGNORE INTO copy_exit_history VALUES (?,?,?)',
                           (epoch, change['order_id'], old[0]))
            db.execute('INSERT OR REPLACE INTO copy_exit_orders VALUES (?,?,?,?)',
                       (epoch, change['source_id'], oid, json.dumps(params, sort_keys=True)))
            db.execute('UPDATE copy_exit_dispatch SET result=? WHERE id=?', (json.dumps(result), dispatch_id))
        return filled

    def _replacement_id(self, result, old_id):
        if result.get('cancelResult') == 'SUCCESS' and result.get('newOrderResult') == 'SUCCESS':
            new_id = result.get('newOrderId')
        elif (self.environment == 'demo' and result.get('cancelResult') in ('true', True)
              and result.get('replaceResult') in ('true', True)):
            cancelled = result.get('cancelResponse')
            created = result.get('newOrderResponse')
            if (not isinstance(cancelled, dict) or str(cancelled.get('cancelOrderId')) != old_id
                    or not isinstance(created, dict)):
                raise ReconciliationRequired('Protection replacement response has unverified order identities')
            new_id = created.get('orderId')
        else:
            raise ReconciliationRequired('Protection cancel/replace failed; inspect remaining protection immediately')
        if new_id is None or str(new_id) in ('', old_id):
            raise ReconciliationRequired('Protection replacement has no distinct new order ID')
        return str(new_id)
