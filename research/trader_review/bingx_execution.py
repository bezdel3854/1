"""BingX USDT-M execution for a separately configured one-way account."""

import hashlib
import hmac
import json
import re
import sqlite3
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_DOWN
from urllib.parse import urlencode, quote
from urllib.request import Request, urlopen
from urllib.error import HTTPError


class BingXAPIError(RuntimeError):
    def __init__(self, code, message):
        self.code = code
        self.message = message
        super().__init__(f"BingX API code {code}: {message}")


class ReconciliationRequired(RuntimeError):
    """An existing submission must be resolved without a second POST."""


MAX_ENTRY_AGE_MS = 30_000
MAX_SOURCE_CLOCK_SKEW_MS = 5_000


class EntryExpired(RuntimeError):
    """The entry has not been sent and must never be opened later."""


class EntryUnfilled(RuntimeError):
    """The exchange confirmed an immediate entry ended with zero execution."""

    def __init__(self, message='', *, reason='entry_price_limit_not_filled'):
        super().__init__(message)
        self.reason = reason


def require_entry_deadline(deadline_ms):
    if deadline_ms is not None and time.time_ns() // 1_000_000 >= deadline_ms:
        raise EntryExpired('source entry exceeded 30 second deadline')


def balance_row(balances, assets):
    if not isinstance(balances, list) or any(not isinstance(row, dict) for row in balances):
        raise ValueError('Invalid exchange balance response')
    rows = [row for row in balances if row.get('asset') in assets]
    if len(rows) != 1:
        raise ValueError('Missing or ambiguous exchange balance')
    return rows[0]


def balance_equity(balances, assets):
    value = balance_row(balances, assets).get('equity')
    try:
        equity = Decimal(str(value)) if not isinstance(value, bool) else Decimal('NaN')
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError('Invalid exchange equity') from None
    if not equity.is_finite() or equity < 0:
        raise ValueError('Invalid exchange equity')
    return equity


def read_number(value, *, positive=False):
    try:
        result = Decimal(str(value)) if not isinstance(value, bool) else Decimal('NaN')
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError('Malformed BingX numeric field') from None
    if not result.is_finite() or (positive and result <= 0):
        raise ValueError('Malformed BingX numeric field')
    return result


def validate_read_data(path, data, symbol=None):
    """Reject malformed successful reads before callers index their fields."""
    if path in ('user/positions', 'quote/contracts'):
        if not isinstance(data, list) or any(not isinstance(row, dict) for row in data):
            raise ValueError('Malformed BingX list response')
        for row in data:
            if path == 'user/positions':
                if read_number(row.get('positionAmt')):
                    if (not isinstance(row.get('symbol'), str)
                            or row.get('positionSide') not in ('LONG', 'SHORT', 'BOTH')):
                        raise ValueError('Malformed BingX position')
                    read_number(row.get('availableAmt'))
            else:
                if not isinstance(row.get('symbol'), str):
                    raise ValueError('Malformed BingX contract')
                if symbol and row['symbol'] != symbol:
                    continue  # Other contracts' sizing fields are not used.
                for key in ('quantityPrecision', 'pricePrecision'):
                    value = row.get(key)
                    if isinstance(value, bool) or not isinstance(value, (str, int)) or not str(value).isdigit():
                        raise ValueError('Malformed BingX contract precision')
                for key in ('tradeMinQuantity', 'tradeMinUSDT'):
                    if read_number(row.get(key)) < 0:
                        raise ValueError('Malformed BingX contract minimum')
    elif path == 'quote/premiumIndex':
        rows = data if isinstance(data, list) else [data]
        if not rows or any(not isinstance(row, dict) for row in rows):
            raise ValueError('Malformed BingX mark price response')
        for row in rows:
            if not isinstance(data, list) or not symbol or row.get('symbol') == symbol:
                read_number(row.get('markPrice'), positive=True)
        if isinstance(data, dict) and symbol and data.get('symbol', symbol) != symbol:
            raise ValueError('BingX mark price differs from requested symbol')
        if isinstance(data, list) and symbol and not any(row.get('symbol') == symbol for row in rows):
            raise ValueError('BingX mark price missing for requested symbol')
    elif path == 'trade/openOrders':
        rows = data.get('orders') if isinstance(data, dict) else data
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise ValueError('Malformed BingX open orders response')
    elif path in ('uid', 'positionSide/dual', 'trade/leverage', 'trade/marginType', 'quote/price', 'trade/order'):
        if not isinstance(data, dict):
            raise ValueError('Malformed BingX object response')
        if path == 'quote/price':
            if symbol and data.get('symbol', symbol) != symbol:
                raise ValueError('BingX price differs from requested symbol')
            read_number(data.get('price'), positive=True)
        elif path == 'trade/order':
            order = data.get('order', data)
            if not isinstance(order, dict) or not isinstance(order.get('status'), str):
                raise ValueError('Malformed BingX order response')
            if ((order['status'] not in ('NEW', 'PENDING') or 'executedQty' in order)
                    and read_number(order.get('executedQty')) < 0):
                raise ValueError('Malformed BingX order execution')
    return data


class BingXExecution:
    def __init__(self, api_key, secret, journal_path, *, trading_enabled=False, environment='live'):
        if environment not in ('live', 'demo'):
            raise ValueError('Unknown BingX environment')
        self._environment = environment
        self.api_key = api_key
        self.secret = secret.encode()
        self.journal_path = journal_path
        self.trading_enabled = trading_enabled
        with sqlite3.connect(journal_path) as journal:
            journal.execute(
                "CREATE TABLE IF NOT EXISTS bingx_submissions "
                "(client_id TEXT PRIMARY KEY, parameters TEXT NOT NULL)"
            )
            journal.execute(
                "CREATE TABLE IF NOT EXISTS bingx_submission_errors "
                "(client_id TEXT PRIMARY KEY, code INTEGER, message TEXT NOT NULL)"
            )

    @property
    def environment(self):
        return self._environment

    @property
    def api_origin(self):
        return {'live':'https://open-api.bingx.com', 'demo':'https://open-api-vst.bingx.com'}[self.environment]

    def _request(self, method, path, *, version=2, api_family='swap', _deadline_ms=None, **parameters):
        if api_family not in ('swap', 'account'):
            raise ValueError('Unsupported API family')
        require_entry_deadline(_deadline_ms)
        parameters["timestamp"] = time.time_ns() // 1_000_000
        if _deadline_ms is not None:
            remaining = _deadline_ms - parameters['timestamp']
            require_entry_deadline(_deadline_ms)
            # Bound acceptance at the exchange as well as local dispatch.
            parameters['recvWindow'] = min(5000, remaining)
        normalized = {}
        for key, value in parameters.items():
            if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', key):
                raise ValueError('Invalid API parameter name')
            if isinstance(value, (dict, list)):
                value = json.dumps(value, separators=(',', ':'), allow_nan=False)
            elif isinstance(value, bool):
                value = 'true' if value else 'false'
            else:
                value = str(value)
            if any(c in value for c in '&=?#\r\n'):
                raise ValueError('Invalid API parameter value')
            normalized[key] = value
        # BingX signs RAW values, then URL-encodes the transmitted query.
        # Signing percent-encoded JSON works for ordinary scalar calls but
        # fails as soon as attached TP/SL objects are present.
        canonical = '&'.join(f'{key}={value}' for key, value in sorted(normalized.items()))
        query = urlencode(sorted(normalized.items()), quote_via=quote)
        signature = hmac.digest(self.secret, canonical.encode(), "sha256").hex()
        request = Request(
            f"{self.api_origin}/openApi/{api_family}/v{version}/{path}?{query}&signature={signature}",
            headers={"X-BX-APIKEY": self.api_key, "X-SOURCE-KEY": "BX-AI-SKILL"},
            method=method,
        )
        # This demo endpoint has no useful success payload. Its ACK is not
        # proof of application; the worker independently verifies readback.
        demo_margin_write = (self.environment == 'demo' and method == 'POST'
                             and path == 'trade/positionMargin')
        demo_margin_history = (self.environment == 'demo' and method == 'GET'
                               and path == 'positionMargin/history')
        http_success = False

        def report_margin_reply(kind):
            if demo_margin_history:
                print(json.dumps({'copy_status': 'demo_margin_history_reply_unreadable',
                                  'reply_issue': kind}), flush=True)
            if demo_margin_write:
                print(json.dumps({'copy_status': 'demo_margin_reply_unreadable',
                                  'reply_issue': kind}), flush=True)

        try:
            require_entry_deadline(_deadline_ms)
            with urlopen(request, timeout=10) as response:
                try:
                    result = json.load(response)
                    http_success = demo_margin_write and 200 <= response.status < 300
                except (ValueError, TypeError):
                    report_margin_reply('invalid_json')
                    raise
        except HTTPError as error:
            # BingX may return its structured rejection with HTTP 400.
            try:
                result = json.load(error)
            except (ValueError, TypeError):
                report_margin_reply('http_error_invalid_json')
                raise RuntimeError(f"BingX HTTP {error.code}; response unavailable") from None
        issue = None
        if not isinstance(result, dict):
            issue = 'not_an_object'
        elif 'code' not in result:
            issue = 'code_missing'
        elif type(result['code']) is not int:
            issue = 'code_not_integer'
        elif result['code'] == 0 and 'data' not in result:
            issue = 'success_data_missing'
        if issue == 'success_data_missing' and demo_margin_write and http_success:
            print(json.dumps({'copy_status': 'demo_margin_empty_ack'}), flush=True)
            return {}
        if issue is not None:
            # A malformed response to a write is an UNKNOWN outcome. Keep
            # its durable claim and let the worker reconcile, never repost.
            report_margin_reply(issue)
            raise ValueError('Malformed BingX API response')
        if result["code"] != 0:
            message = str(result.get("msg", "No API error description"))
            # The exchange message is untrusted; never log request credentials.
            for private in (self.api_key, self.secret.decode(), signature, canonical, query):
                if private:
                    message = message.replace(private, "[REDACTED]")
            raise BingXAPIError(result["code"], message[:1000])
        data = result['data']
        return validate_read_data(path, data, parameters.get('symbol')) if method == 'GET' else data

    def equity(self):
        balances = self._request("GET", "user/balance", version=3)
        return balance_equity(balances, ('USDT',))

    def verify_position(self, symbol, direction, expected, closing_quantity):
        positions = self._request("GET", "user/positions", symbol=symbol)
        positions = [row for row in positions if Decimal(row["positionAmt"]) != 0]
        if not positions and expected == 0:
            return
        if len(positions) != 1:
            raise RuntimeError("Unexpected BingX position count")
        position = positions[0]
        if (position["positionSide"] != direction
                or abs(Decimal(position["positionAmt"])) != expected
                or abs(Decimal(position["availableAmt"])) < closing_quantity):
            raise RuntimeError("BingX position differs from the copy journal")

    def order(self, symbol, client_id):
        return self._request("GET", "trade/order", symbol=symbol, clientOrderId=client_id)

    def hedge_mode(self):
        value = self._request("GET", "positionSide/dual", version=1).get('dualSidePosition')
        if not (type(value) is bool or (isinstance(value, str) and value in ('true', 'false'))):
            raise ValueError("Unknown BingX position mode")
        return value is True or value == 'true'

    def client_id(self, signal_id):
        legacy = hashlib.sha256(signal_id.encode()).hexdigest()[:40]
        source = getattr(self, 'source_address', None)
        if not source:
            return legacy
        # Different followed wallets can be counterparties to the same public
        # trade. Their time/coin/tid signal IDs must not share a BingX client ID.
        # Previously sent orders retain their original ID for reconciliation.
        with sqlite3.connect(self.journal_path) as db:
            if db.execute('SELECT 1 FROM bingx_submissions WHERE client_id=?', (legacy,)).fetchone():
                return legacy
        return hashlib.sha256(f'{self.environment}:{source.lower()}:{signal_id}'.encode()).hexdigest()[:40]

    def has_submission(self, signal_id):
        client_id = self.client_id(signal_id)
        with sqlite3.connect(self.journal_path) as journal:
            return bool(journal.execute(
                'SELECT 1 FROM bingx_submissions WHERE client_id=?', (client_id,)
            ).fetchone())

    def needs_reconciliation(self, signal_id):
        client_id = self.client_id(signal_id)
        with sqlite3.connect(self.journal_path) as journal:
            row = journal.execute('SELECT e.code FROM bingx_submissions s LEFT JOIN '
                                  'bingx_submission_errors e ON e.client_id=s.client_id '
                                  'WHERE s.client_id=?', (client_id,)).fetchone()
        # Only explicit, definitive rejections can expire. Timeouts, system
        # errors and accepted orders remain fenced until reconciled.
        # 101400 can also mean duplicate clientOrderID: an earlier order may
        # exist, so it must remain recoverable by its immutable client ID.
        return bool(row and row[0] not in {109400, 109425, 101204, 101206, 100421})

    def submit(self, signal_id, symbol, side, quantity, *, reduce_only=False, deadline_ms=None):
        if not self.trading_enabled:
            raise RuntimeError("BingX order submission is disabled")
        if not signal_id or side not in {"BUY", "SELL"} or not quantity.is_finite() or quantity <= 0:
            raise ValueError("Order requires a signal ID, valid side and positive quantity")

        client_id = self.client_id(signal_id)
        with sqlite3.connect(self.journal_path) as journal:
            saved = journal.execute('SELECT parameters FROM bingx_submissions WHERE client_id=?', (client_id,)).fetchone()
            rejected = journal.execute('SELECT code,message FROM bingx_submission_errors WHERE client_id=?', (client_id,)).fetchone()
        if saved:
            params = json.loads(saved[0])
            expected_position = 'LONG' if (side == 'BUY') != reduce_only else 'SHORT'
            saved_kind_valid = (params.get('type') == 'MARKET' or
                (not reduce_only
                 and params.get('type') == 'LIMIT' and params.get('timeInForce') == 'FOK'))
            if (params.get('symbol') != symbol or params.get('side') != side or not saved_kind_valid
                    or read_number(params.get('quantity'), positive=True) != quantity
                    or params.get('clientOrderId') != client_id
                    or (params.get('positionSide') == 'BOTH'
                        and str(params.get('reduceOnly')).lower() != str(reduce_only).lower())
                    or (params.get('positionSide') != 'BOTH' and params.get('positionSide') != expected_position)):
                raise ValueError('Order parameters changed for an existing signal')
            if rejected and not self.needs_reconciliation(signal_id):
                raise ReconciliationRequired(f'Submission {client_id} rejected: BingX API code {rejected[0]}: '
                                             f'{rejected[1]}; no automatic resubmission')
            # Recovery is a read of the original request, independent of today's
            # account mode, current source orders, or a fresh entry deadline.
            return self._read_submitted_order(symbol, client_id)
        if not self.has_submission(signal_id):
            require_entry_deadline(deadline_ms)
        parameters = {
            "symbol": symbol,
            "side": side,
            "positionSide": "BOTH",
            "type": "MARKET",
            "quantity": format(quantity, "f"),
            "clientOrderId": client_id,
            "reduceOnly": "true" if reduce_only else "false",
        }
        if not reduce_only:
            parameters.update(self.opening_parameters(signal_id, symbol, side, quantity, deadline_ms))
        if self.hedge_mode():
            # In hedge mode LONG/SHORT selects the position being changed;
            # BUY/SELL selects increase vs reduction. reduceOnly is forbidden.
            long_position = (side == 'BUY') != reduce_only
            parameters['positionSide'] = 'LONG' if long_position else 'SHORT'
            del parameters['reduceOnly']
        payload = json.dumps(parameters, sort_keys=True)
        # Commit before submitting. A timeout or restart leaves the order
        # pending reconciliation, with no second POST for the same signal.
        with sqlite3.connect(self.journal_path) as journal:
            inserted = journal.execute(
                "INSERT OR IGNORE INTO bingx_submissions VALUES (?, ?)", (client_id, payload)
            ).rowcount
            saved_payload = journal.execute(
                "SELECT parameters FROM bingx_submissions WHERE client_id = ?", (client_id,)
            ).fetchone()[0]
            rejection = journal.execute(
                "SELECT code,message FROM bingx_submission_errors WHERE client_id=?", (client_id,)
            ).fetchone()
        if saved_payload != payload:
            raise ValueError("Order parameters changed for an existing signal")
        if rejection and not self.needs_reconciliation(signal_id):
            raise ReconciliationRequired(
                f"Submission {client_id} rejected: BingX API code {rejection[0]}: {rejection[1]}; "
                "no automatic resubmission"
            )
        if inserted:
            try:
                require_entry_deadline(deadline_ms)
                if deadline_ms is None:
                    self._request("POST", "trade/order", **parameters)
                else:
                    self._request("POST", "trade/order", _deadline_ms=deadline_ms, **parameters)
            except EntryExpired:
                # No network request was made. Release only this unsent claim;
                # ambiguous network failures keep their claim for reconciliation.
                with sqlite3.connect(self.journal_path) as journal:
                    journal.execute('DELETE FROM bingx_submissions WHERE client_id=? AND parameters=?',
                                    (client_id, payload))
                raise
            except BingXAPIError as error:
                with sqlite3.connect(self.journal_path) as journal:
                    journal.execute("INSERT OR REPLACE INTO bingx_submission_errors VALUES (?,?,?)",
                                    (client_id, error.code, error.message))
                raise
        return self._read_submitted_order(symbol, client_id)

    def _read_submitted_order(self, symbol, client_id):
        try:
            return self.order(symbol, client_id)
        except BingXAPIError as error:
            if error.code == 109421:
                raise ReconciliationRequired(
                    f"Submission {client_id} not found on BingX; "
                    "check exchange history and the saved request before any resubmission"
                ) from None
            raise

    def opening_parameters(self, signal_id, symbol, side, quantity, deadline_ms):
        """Legacy adapter hook; real workers use StrictBingXExecution."""
        return {}


def opening_quantity(source_quantity, copy_ratio, price, quantity_step, minimum_quantity,
                     minimum_notional):
    required = (source_quantity, copy_ratio, price, quantity_step)
    minimums = (minimum_quantity, minimum_notional)
    if any(not value.is_finite() or value <= 0 for value in required):
        raise ValueError("Source quantity, ratio, price and quantity step must be positive")
    if any(not value.is_finite() or value < 0 for value in minimums):
        raise ValueError("Exchange minimums must be non-negative")
    floor = max(Decimal("10"), minimum_notional)
    proportional_steps = (source_quantity * copy_ratio / quantity_step).to_integral_value(
        rounding=ROUND_DOWN
    )
    minimum_steps = (max(minimum_quantity, floor / price) / quantity_step).to_integral_value(
        rounding=ROUND_CEILING
    )
    return max(proportional_steps, minimum_steps) * quantity_step


def increase_quantity(source_quantity, position_ratio, quantity_step):
    """Round a proportional increase down without applying the opening floor."""
    values = (source_quantity, position_ratio, quantity_step)
    if any(not value.is_finite() or value <= 0 for value in values):
        raise ValueError("Increase inputs must be positive and finite")
    steps = (source_quantity * position_ratio / quantity_step).to_integral_value(
        rounding=ROUND_DOWN
    )
    return steps * quantity_step


def reduction_quantity(source_reduced, source_before, actual_quantity, quantity_step):
    """Apply the source reduction fraction to the current exchange position."""
    values = (source_reduced, source_before, actual_quantity, quantity_step)
    if any(not value.is_finite() or value <= 0 for value in values):
        raise ValueError("Reduction inputs must be positive and finite")
    if source_reduced > source_before:
        raise ValueError("Split a reversal into a full close and a new opening")
    if source_reduced == source_before:
        return actual_quantity
    return increase_quantity(actual_quantity, source_reduced / source_before, quantity_step)


class HyperliquidBingXCopy:
    """Consume ordered normalized observations using a dedicated SQLite journal."""

    def __init__(self, db, execution, cutover_ms):
        self.db = db
        self.execution = execution
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS copy_cutover (id INTEGER PRIMARY KEY, ms INTEGER)")
            db.execute("INSERT OR IGNORE INTO copy_cutover VALUES (1, ?)", (cutover_ms,))
            db.execute(
                "CREATE TABLE IF NOT EXISTS copied_positions "
                "(epoch TEXT PRIMARY KEY, ratio TEXT NOT NULL, quantity TEXT NOT NULL)"
            )
            db.execute("CREATE TABLE IF NOT EXISTS copied_signals (id TEXT PRIMARY KEY)")
            db.execute(
                "CREATE TABLE IF NOT EXISTS copy_plans "
                "(id TEXT PRIMARY KEY, ratio TEXT NOT NULL, before_qty TEXT NOT NULL, qty TEXT NOT NULL)"
            )
            db.execute(
                'CREATE TABLE IF NOT EXISTS copy_skips '
                '(id TEXT PRIMARY KEY, source_ms INTEGER NOT NULL, decided_ms INTEGER NOT NULL, '
                'reason TEXT NOT NULL, observation TEXT NOT NULL)'
            )
            db.execute('CREATE TABLE IF NOT EXISTS copy_close_attempts '
                       '(root_id TEXT,sequence INTEGER,signal_id TEXT UNIQUE,before_qty TEXT,qty TEXT,response TEXT,'
                       'PRIMARY KEY(root_id,sequence))')
            db.execute('CREATE TABLE IF NOT EXISTS copy_exposure_gaps '
                       '(signal_id TEXT PRIMARY KEY,epoch TEXT,source_after TEXT,actual_qty TEXT,ratio TEXT,reason TEXT)')
        self.cutover_ms = db.execute("SELECT ms FROM copy_cutover WHERE id=1").fetchone()[0]

    def arm_add_once(self, now_ms):
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO meta VALUES ('bingx_add_once_after', ?)",
                            (str(now_ms),))

    def can_seed_from_add(self, observation, source_before):
        if observation["action"] != "OPEN" or not source_before:
            return False
        state = dict(self.db.execute(
            "SELECT key,value FROM meta WHERE key IN ('bingx_add_once_after','bingx_add_once_signal')"
        ))
        return (
            "bingx_add_once_after" in state
            and "bingx_add_once_signal" not in state
            and observation["updatedAt"] > int(state["bingx_add_once_after"])
            and not self.db.execute("SELECT 1 FROM copied_positions LIMIT 1").fetchone()
        )

    def record_expired_entry(self, observation, reason):
        signal_id = observation['orderId']
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO copy_skips VALUES (?,?,?,?,?)',
                            (signal_id, observation['updatedAt'], time.time_ns() // 1_000_000,
                             reason, json.dumps(observation, sort_keys=True)))
            self.rebase_missed_add(observation, reason)
            # An unsent, expired seed must not consume the one-time permission.
            self.db.execute("DELETE FROM meta WHERE key='bingx_add_once_signal' AND value=? "
                            'AND NOT EXISTS (SELECT 1 FROM copied_positions)', (signal_id,))
        print(json.dumps({'copy_status': 'skipped', 'signal_id': signal_id, 'reason': reason}), flush=True)

    def rebase_missed_add(self, observation, reason, source_before=None):
        """Keep future reductions proportional after a definitely unfilled add.

        This never sends a catch-up order or changes an immutable order plan.
        A durable per-signal row makes a replay/restart a no-op.
        """
        if not getattr(self.execution, 'strict_sizing', False):
            return  # The legacy adapter already closes a fraction of actual size.
        signal, epoch = observation['orderId'], observation['positionId']
        if observation['action'] != 'OPEN' or self.db.execute(
                'SELECT 1 FROM copy_exposure_gaps WHERE signal_id=?', (signal,)).fetchone():
            return
        row = self.db.execute('SELECT quantity FROM copied_positions WHERE epoch=?', (epoch,)).fetchone()
        if not row:
            return
        after = observation.get('sourcePositionAfter')
        if after is None and source_before is not None:
            after = abs(source_before) + Decimal(str(observation['quantity']))
        if after is None:
            raise ReconciliationRequired('Skipped add lacks source position size for subsequent exits')
        after, actual = Decimal(str(after)), Decimal(row[0])
        if not after.is_finite() or after <= 0 or actual <= 0:
            raise ReconciliationRequired('Skipped add has invalid source/target exposure')
        ratio = actual / after
        self.db.execute('UPDATE copied_positions SET ratio=? WHERE epoch=?', (str(ratio), epoch))
        if hasattr(self.execution, 'commit_partial_ratio'):
            self.execution.commit_partial_ratio(self.db, epoch, ratio)
        self.db.execute('INSERT INTO copy_exposure_gaps VALUES (?,?,?,?,?,?)',
                        (signal,epoch,str(after),str(actual),str(ratio),reason))
        print(json.dumps({'copy_status':'exposure_diverged','signal_id':signal,'epoch':epoch,
                          'reason':reason,'source_after':str(after),'actual_qty':str(actual),
                          'effective_ratio':str(ratio)}),flush=True)

    def skip_stale_entry(self, observation):
        if observation['action'] != 'OPEN' or observation['updatedAt'] <= self.cutover_ms:
            return False
        signal_id = observation['orderId']
        if self.db.execute('SELECT 1 FROM copy_skips WHERE id=?', (signal_id,)).fetchone():
            return True
        # Already-dispatched orders must be reconciled even after the deadline.
        if self.execution.needs_reconciliation(signal_id):
            return False
        age = time.time_ns() // 1_000_000 - int(observation['updatedAt'])
        if age >= MAX_ENTRY_AGE_MS or age < -MAX_SOURCE_CLOCK_SKEW_MS:
            self.record_expired_entry(observation, 'stale_entry' if age >= 0 else 'future_source_timestamp')
            return True
        return False

    def continue_close(self, observation, plan, symbol):
        """Close only the remaining planned risk; never replay a partial attempt."""
        root, epoch = observation['orderId'], observation['positionId']
        ratio, original_before, original_quantity = map(Decimal, plan)
        target = original_before - original_quantity
        if target < 0:
            raise ReconciliationRequired('Close plan exceeds its original position')
        row = self.db.execute('SELECT quantity FROM copied_positions WHERE epoch=?', (epoch,)).fetchone()
        current = Decimal(row[0]) if row else Decimal(0)
        attempt = self.db.execute('SELECT sequence,signal_id,before_qty,qty,response FROM copy_close_attempts '
                                  'WHERE root_id=? ORDER BY sequence DESC LIMIT 1', (root,)).fetchone()
        direction = 'LONG' if observation['side'] == 'SELL' else 'SHORT'
        if attempt and attempt[4] is not None:
            if current <= target:
                self.execution.verify_position(symbol, direction, current, Decimal(0))
                with self.db:
                    self.db.execute('INSERT INTO copied_signals VALUES (?)', (root,))
                return current
            previous = json.loads(attempt[4])
            if Decimal(previous.get('filled', '0')) <= 0 and current >= Decimal(attempt[2]):
                raise ReconciliationRequired('Terminal close made no progress; inspect exchange before retrying')
            sequence = attempt[0] + 1
            signal, before, quantity = f'{root}:close-remainder:{sequence}', current, current - target
            self.execution.verify_position(symbol, direction, current, quantity)
            with self.db:
                self.db.execute('INSERT INTO copy_close_attempts VALUES (?,?,?,?,?,NULL)',
                                (root, sequence, signal, str(before), str(quantity)))
            attempt = (sequence, signal, str(before), str(quantity), None)
        if attempt is None:
            if not self.execution.has_submission(root):
                if current <= target:
                    raise ReconciliationRequired('Unsent close lacks a verified completed-exit proof')
                original_before, original_quantity = current, current - target
            with self.db:
                self.db.execute('INSERT INTO copy_close_attempts VALUES (?,?,?,?,?,NULL)',
                                (root, 0, root, str(original_before), str(original_quantity)))
            attempt = (0, root, str(original_before), str(original_quantity), None)
        sequence, signal, before, quantity, _ = attempt
        before, quantity = Decimal(before), Decimal(quantity)
        if not self.execution.has_submission(signal):
            if current < before:
                with self.db:
                    self.db.execute('UPDATE copy_close_attempts SET response=? WHERE root_id=? AND sequence=?',
                                    (json.dumps({'kind': 'unsent_superseded', 'filled': '0'}), root, sequence))
                raise ReconciliationRequired('Protection reduced an unsent close; recalculate remainder next cycle')
            self.execution.verify_position(symbol, direction, current, quantity)
        receipt = self.execution.reduction_rejection_receipt(signal, symbol, observation['side'], quantity)
        if receipt is not None:
            filled = Decimal(0)
        else:
            result = self.execution.submit(signal, symbol, observation['side'], quantity, reduce_only=True)
            order = result.get('order', result)
            filled = self.execution.confirmed_reduction_quantity(signal, symbol, observation['side'], quantity, order)
            receipt = {'kind': 'exchange_execution', 'order': order}
        remaining = current - filled
        if filled < 0 or filled > quantity or remaining < 0:
            raise ReconciliationRequired('Close execution conflicts with the managed position')
        receipt['filled'] = str(filled)
        with self.db:
            self.db.execute('UPDATE copy_close_attempts SET response=? WHERE root_id=? AND sequence=?',
                            (json.dumps(receipt, sort_keys=True), root, sequence))
            if remaining:
                self.db.execute('UPDATE copied_positions SET quantity=? WHERE epoch=?', (str(remaining), epoch))
            else:
                self.db.execute('DELETE FROM copied_positions WHERE epoch=?', (epoch,))
            if remaining <= target:
                self.db.execute('INSERT INTO copied_signals VALUES (?)', (root,))
        if remaining > target:
            raise ReconciliationRequired('Partial close committed; reconcile protection and close remaining risk next cycle')
        return remaining

    def apply(self, observation, source_before, copy_ratio, market):
        """Return the resulting quantity once a fill is confirmed, or None for a skipped signal."""
        signal_id = observation["orderId"]
        epoch = observation["positionId"]
        if observation["updatedAt"] <= self.cutover_ms:
            return None
        if self.db.execute("SELECT 1 FROM copied_signals WHERE id=?", (signal_id,)).fetchone():
            return None
        if self.skip_stale_entry(observation):
            return None
        row = self.db.execute(
            "SELECT ratio, quantity FROM copied_positions WHERE epoch=?", (epoch,)
        ).fetchone()
        action = observation["action"]
        source_quantity = Decimal(str(observation["quantity"]))
        price, step, min_qty, min_notional = market
        symbol = observation["symbol"][:-4] + "-USDT"
        plan = self.db.execute(
            "SELECT ratio,before_qty,qty FROM copy_plans WHERE id=?", (signal_id,)
        ).fetchone()
        seed = not row and not plan and self.can_seed_from_add(observation, source_before)
        if ":prebaseline:" in epoch and not (row or plan or seed):
            return None
        if plan:
            ratio, actual, quantity = map(Decimal, plan)
            if (action == 'CLOSE' and hasattr(self.execution, 'close_plan_satisfied_by_protection')
                    and self.execution.close_plan_satisfied_by_protection(signal_id, epoch, symbol)):
                with self.db:
                    self.db.execute('INSERT INTO copied_signals VALUES (?)', (signal_id,))
                print(json.dumps({'copy_status': 'close_satisfied_by_owned_protection',
                                  'signal_id': signal_id, 'symbol': symbol}), flush=True)
                return Decimal(0)
        else:
            if action == "CLOSE":
                if not row:
                    return None
                ratio, actual = map(Decimal, row)
                if getattr(self.execution, 'strict_sizing', False):
                    source_after = max(Decimal(0), source_before - source_quantity)
                    desired = increase_quantity(source_after, ratio, step) if source_after else Decimal(0)
                    quantity = max(Decimal(0), actual - min(actual, desired))
                    if not quantity:
                        # A confirmed local protective fill may already have
                        # reduced this amount. Do not close the same risk twice.
                        with self.db:
                            self.db.execute('INSERT INTO copied_signals VALUES (?)', (signal_id,))
                        return actual
                else:
                    quantity = reduction_quantity(min(source_quantity, source_before), source_before, actual, step)
            elif action == "OPEN":
                if row:
                    ratio, actual = map(Decimal, row)
                    if getattr(self.execution, 'strict_sizing', False):
                        from .full_copy_contract import scaled_quantity
                        quantity = scaled_quantity(source_quantity, ratio, step, min_qty, min_notional, price)
                    else:
                        quantity = increase_quantity(source_quantity, ratio, step)
                else:
                    if source_before and not seed:
                        return None
                    ratio, actual = copy_ratio, Decimal(0)
                    if getattr(self.execution, 'strict_sizing', False):
                        from .full_copy_contract import scaled_quantity
                        quantity = scaled_quantity(source_quantity, ratio, step, min_qty, min_notional, price)
                    else:
                        quantity = opening_quantity(source_quantity, ratio, price, step, min_qty, min_notional)
            else:
                raise ValueError("Unknown Hyperliquid observation action")

            if quantity <= 0:
                raise RuntimeError("Copied order is below the quantity step")
            long_position = (observation["side"] == "BUY") != (action == "CLOSE")
            self.execution.verify_position(
                symbol, "LONG" if long_position else "SHORT", actual,
                quantity if action == "CLOSE" else Decimal(0),
            )
            with self.db:
                if seed:
                    self.db.execute("INSERT INTO meta VALUES ('bingx_add_once_signal', ?)",
                                    (signal_id,))
                self.db.execute(
                    "INSERT INTO copy_plans VALUES (?,?,?,?)",
                    (signal_id, str(ratio), str(actual), str(quantity)),
                )
        options = {'reduce_only': action == 'CLOSE'}
        if action == 'CLOSE' and hasattr(self.execution, 'confirmed_reduction_quantity'):
            plan = self.db.execute('SELECT ratio,before_qty,qty FROM copy_plans WHERE id=?', (signal_id,)).fetchone()
            return self.continue_close(observation, plan, symbol)
        if action == 'OPEN':
            options['deadline_ms'] = int(observation['updatedAt']) + MAX_ENTRY_AGE_MS
        try:
            result = self.execution.submit(signal_id, symbol, observation['side'], quantity, **options)
        except EntryExpired:
            self.record_expired_entry(observation, 'expired_before_dispatch')
            return None
        except EntryUnfilled as error:
            self.record_expired_entry(observation, error.reason)
            return None
        order = result.get("order", result)
        partial_entry = False
        if order["status"] != "FILLED" or Decimal(str(order["executedQty"])) != quantity:
            if (action == 'OPEN' and order.get('status') in ('CANCELLED', 'CANCELED', 'EXPIRED', 'FAILED')
                    and hasattr(self.execution, 'confirmed_partial_quantity')):
                quantity = self.execution.confirmed_partial_quantity(signal_id, order, quantity)
                partial_entry = True
            else:
                raise RuntimeError("BingX order requires reconciliation before processing more signals")
        remaining = actual - quantity if action == "CLOSE" else actual + quantity
        if partial_entry:
            ratio = remaining / (source_before + source_quantity)
        with self.db:
            if remaining:
                self.db.execute(
                    "INSERT OR REPLACE INTO copied_positions VALUES (?,?,?)",
                    (epoch, str(ratio), str(remaining)),
                )
            else:
                self.db.execute("DELETE FROM copied_positions WHERE epoch=?", (epoch,))
            self.db.execute("INSERT INTO copied_signals VALUES (?)", (signal_id,))
            if partial_entry:
                self.execution.commit_partial_ratio(self.db, epoch, ratio)
        # A confirmed exchange fill must be owned in the durable position
        # journal BEFORE a separate collateral transfer can fail. Otherwise
        # the worker cannot process the source's subsequent risk reductions.
        if action == 'OPEN' and hasattr(self.execution, 'after_entry_commit'):
            self.execution.after_entry_commit(signal_id)
        return remaining

