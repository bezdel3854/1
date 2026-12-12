"""Public Hyperliquid fills -> existing paper engine; no signing/order API."""
import hashlib
import json
import math
import re
import time
import urllib.request
from decimal import Decimal
from .finmonster_feed import canonical

ADDRESS = re.compile(r'0x[0-9a-fA-F]{40}')
READ_TYPES = frozenset(('userFillsByTime', 'clearinghouseState', 'frontendOpenOrders', 'portfolio', 'meta', 'metaAndAssetCtxs', 'userFunding'))

class PublicInfo:
    def get(self, kind, *, _timeout=20, **params):
        if kind not in READ_TYPES:
            raise ValueError('Only public read operations are allowed')
        request = urllib.request.Request('https://api.hyperliquid.xyz/info',
            canonical(dict(type=kind, **params)).encode(),
            {'Content-Type': 'application/json'}, method='POST')
        with urllib.request.urlopen(request, timeout=_timeout) as response:
            return json.load(response)


def finite(value, positive=False):
    if isinstance(value, bool):
        raise ValueError('Invalid number')
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError('Invalid number') from None
    if not math.isfinite(result) or (positive and result <= 0):
        raise ValueError('Invalid number')
    return result


def exact_number(value, positive=False):
    finite(value, positive)
    return Decimal(str(value))


def position_after(fill):
    if fill['side'] not in ('B', 'A'):
        raise ValueError('Unknown fill side')
    return exact_number(fill['startPosition']) + (1 if fill['side'] == 'B' else -1) * exact_number(fill['sz'], True)


def exact_cursor_positions(db, saved):
    if not saved:
        return {}
    if 'exact_positions' in saved:
        return {coin: str(exact_number(value)) for coin, value in saved['exact_positions'].items()}
    # Reconstruct legacy floating-point totals from already committed raw
    # executions, without polling/replaying historical signals or moving cutover.
    legacy = saved.get('positions', {})
    restored = {}
    if legacy:
        for (payload,) in db.execute('SELECT payload FROM hl_fills ORDER BY rowid DESC'):
            fill = json.loads(payload)
            coin = fill['coin']
            if coin not in legacy or coin in restored:
                continue
            value = position_after(fill)
            if not math.isclose(float(value), finite(legacy[coin]), rel_tol=1e-8, abs_tol=1e-8):
                raise ValueError('Legacy source cursor differs from its committed executions')
            restored[coin] = str(value)
            if len(restored) == len(legacy):
                break
        if len(restored) != len(legacy):
            raise ValueError('Legacy source cursor lacks exact execution provenance')
    return restored


def normalize(fill, epochs, now):
    coin = fill['coin']
    if not re.fullmatch(r'[A-Z0-9]+', coin):
        return []  # HIP-3/spot are explicitly unsupported by this perpetuals-only feed.
    stamp = fill['time']
    if not isinstance(stamp, int) or isinstance(stamp, bool) or not 0 < stamp <= now+1000:
        raise ValueError('Invalid source time')
    side = {'B': 1, 'A': -1}.get(fill['side'])
    if side is None:
        raise ValueError('Unknown fill side')
    finite(fill['sz'], True)
    price = finite(fill['px'], True)
    finite(fill['startPosition'])
    qty, start = Decimal(str(fill['sz'])), Decimal(str(fill['startPosition']))
    fid = f"hl:{coin}:{stamp}:{fill['tid']}"
    before_side = 1 if start > 0 else -1 if start < 0 else 0
    output = []
    if before_side and before_side != side:
        close = min(abs(start), qty)
        epoch = epochs.get(coin, f'{coin}:prebaseline:{before_side}')
        output.append(dict(orderId=fid+':close', positionId=epoch, symbol=coin+'USDT',
            side='BUY' if side == 1 else 'SELL', action='CLOSE', status='Filled',
            updatedAt=stamp, quantity=float(close), price=price))
        qty -= close
        if close >= abs(start):
            epochs.pop(coin, None)
    if qty > 1e-12:
        if not before_side or before_side != side:
            epochs[coin] = fid+':position'
        else:
            epochs.setdefault(coin, f'{coin}:prebaseline:{side}')
        output.append(dict(orderId=fid+':open', positionId=epochs[coin], symbol=coin+'USDT',
            side='BUY' if side == 1 else 'SELL', action='OPEN', status='Filled',
            updatedAt=stamp, quantity=float(qty), price=price,
            sourcePositionAfter=float(abs(start + side * Decimal(str(fill['sz']))))))
    return output


def ordered_fills(fills):
    """Trade IDs are not chronological within a millisecond; follow position changes."""
    groups = {}
    for fill in fills:
        groups.setdefault((fill['time'], fill['coin']), []).append(fill)
    result = []
    for key in sorted(groups):
        pending = groups[key]
        if len(pending) == 1 or not re.fullmatch(r'[A-Z0-9]+', key[1]):
            result.extend(pending)
            continue
        def before(f): return exact_number(f['startPosition'])
        def after(f): return position_after(f)
        def same(a,b): return a == b
        starts = [f for f in pending if not any(g is not f and same(after(g),before(f)) for g in pending)]
        if len(starts) != 1:
            raise ValueError('Ambiguous simultaneous source fills')
        current = starts[0]
        pending = list(pending)
        while pending:
            result.append(current);pending.remove(current)
            if pending:
                choices = [f for f in pending if same(before(f),after(current))]
                if len(choices) != 1:
                    raise ValueError('Discontinuous simultaneous source fills')
                current = choices[0]
    return result


class FillObserver:
    """Atomic cursor + journal. Historical snapshot never becomes an entry."""
    def __init__(self, db, address, client=None):
        if not ADDRESS.fullmatch(address):
            raise ValueError('Invalid public trader address')
        self.db, self.address, self.client = db, address.lower(), client or PublicInfo()
        db.execute('CREATE TABLE IF NOT EXISTS hl_fills(id TEXT PRIMARY KEY,time INTEGER,payload TEXT)')
        old = db.execute("SELECT value FROM meta WHERE key='hl_address'").fetchone()
        if old and old[0] != self.address:
            raise ValueError('Separate database required for a different trader')
        with db:
            db.execute("INSERT OR IGNORE INTO meta VALUES('hl_address',?)", (self.address,))

    def poll(self, now=None):
        now = int(time.time()*1000) if now is None else now
        row = self.db.execute("SELECT value FROM meta WHERE key='hl_cursor'").fetchone()
        saved = json.loads(row[0]) if row else None
        start = max(0, saved['time']-1000) if saved else now-86400000
        fills = self.client.get('userFillsByTime', user=self.address, startTime=start, endTime=now)
        if not isinstance(fills, list) or len(fills) >= 2000:
            raise ValueError('Invalid or capped fill history; refusing cursor advance')
        # Validate before identity lookup/sorting. KeyError/TypeError escape
        # the worker's recoverable API-error boundary and would kill polling.
        for fill in fills:
            if (not isinstance(fill, dict)
                    or not {'coin', 'time', 'tid'}.issubset(fill)
                    or not isinstance(fill['coin'], str) or not fill['coin']
                    or type(fill['time']) is not int or not 0 < fill['time'] <= now + 1000
                    or isinstance(fill['tid'], bool)
                    or not isinstance(fill['tid'], (str, int))
                    or not re.fullmatch(r'[0-9]+', str(fill['tid']))):
                raise ValueError('Malformed source fill; refusing cursor advance')
            if re.fullmatch(r'[A-Z0-9]+', fill['coin']):
                if (not {'startPosition', 'sz', 'side', 'px'}.issubset(fill)
                        or fill['side'] not in ('B', 'A')):
                    raise ValueError('Malformed source execution; refusing cursor advance')
                exact_number(fill['startPosition'])
                exact_number(fill['sz'], True)
                exact_number(fill['px'], True)
        # An overlapping anchor proves continuity; never silently resume over a history gap.
        def identity(f):
            return f"{f['coin']}:{f['time']}:{f['tid']}"
        if saved and saved.get('anchor') and not any(identity(f) == saved['anchor'] for f in fills):
            raise ValueError('Source history gap; refusing cursor advance')
        epochs = dict(saved.get('epochs', {})) if saved else {}
        baseline_ms = saved.get('baseline_ms', now) if saved else now
        expected = exact_cursor_positions(self.db, saved)
        prepared = []
        for fill in ordered_fills(fills):
            fid = identity(fill)
            if self.db.execute('SELECT 1 FROM hl_fills WHERE id=?',(fid,)).fetchone():
                continue
            coin = fill['coin']
            if re.fullmatch(r'[A-Z0-9]+', coin):
                before = exact_number(fill['startPosition'])
                if coin in expected and before != exact_number(expected[coin]):
                    raise ValueError('Source position discontinuity; refusing cursor advance')
                expected[coin] = str(position_after(fill))
            orders = normalize(fill, epochs, now)
            prepared.append((fid, fill, orders))
        latest = max(fills, key=lambda f:(f['time'],int(f['tid']),f['coin'])) if fills else None
        cursor = dict(time=latest['time'] if latest else now,
                      anchor=identity(latest) if latest else None, epochs=epochs, baseline_ms=baseline_ms,
                      positions={coin: float(value) for coin, value in expected.items()}, exact_positions=expected)
        with self.db:
            for fid, fill, orders in prepared:
                self.db.execute('INSERT INTO hl_fills VALUES(?,?,?)',(fid,fill['time'],canonical(fill)))
                for order in orders:
                    body=canonical(order)
                    self.db.execute('INSERT OR IGNORE INTO observations VALUES(?,?,?,?,?,?)',
                        (order['orderId'],hashlib.sha256(body.encode()).hexdigest(),order['updatedAt'],now,
                         'observed' if saved and order['updatedAt'] > baseline_ms else 'baseline',body))
            self.db.execute("INSERT OR REPLACE INTO meta VALUES('hl_cursor',?)",(canonical(cursor),))
            self.db.execute('INSERT INTO polls VALUES(?,?,?)',(now,0,canonical({
                'source':'hyperliquid','fills':len(prepared),'baseline':saved is None})))
        return dict(observed_at_ms=now, baseline=saved is None, new_fills=len(prepared),
                    latest_source_ms=cursor['time'])
