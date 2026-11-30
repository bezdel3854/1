import sqlite3
import hashlib
import json
import time
import types
import unittest
from dataclasses import replace
from decimal import Decimal as D
from unittest.mock import Mock, patch

from research.trader_review.bingx_execution import HyperliquidBingXCopy, ReconciliationRequired
from research.trader_review.strict_bingx_copy import StrictBingXExecution
import tests.test_full_copy_contract as fixtures


class TerminalEntryTests(unittest.TestCase):
    def test_failed_poll_blocks_add_but_existing_close_still_executes_on_strict_adapter(self):
        from research.trader_review import bingx_copy_worker as worker
        self.status, self.execution, self.keep_attachments = 'FILLED', D('.850'), True
        self.apply()
        add = dict(self.event, orderId='add-during-outage', quantity=5)
        close = dict(self.event, orderId='close-during-outage', action='CLOSE', side='SELL', quantity=10)
        rows = [(n, json.dumps(event), '{"startPosition":"10"}')
                for n, event in enumerate((add, close), 1)]
        original = self.request
        def quote(method, path, **kwargs):
            if path == 'quote/price':
                return {'price': '100'}
            if path == 'quote/contracts':
                return [{'symbol': 'BTC-USDT', 'quantityPrecision': 3,
                         'tradeMinQuantity': '.001', 'tradeMinUSDT': '2'}]
            return original(method, path, **kwargs)
        self.x._request = quote
        source = types.SimpleNamespace(address='public-test-address', poll=Mock(side_effect=OSError('offline')))
        with patch.object(worker, 'pending_rows', return_value=rows), patch('builtins.print'):
            worker.cycle_sources([(source, self.copy, self.x)], min_equity=D(80), allowed_symbols=None)
        self.assertEqual(self.position, D(0))
        self.assertEqual(self.entry_posts(), 1)
        self.assertEqual(self.db.execute('SELECT reason FROM copy_skips').fetchone(), ('another_trader_sync_unavailable',))
        self.assertEqual(self.db.execute('SELECT count(*) FROM copied_positions').fetchone(), (0,))

    def setUp(self):
        self.case = fixtures.StrictExecutionTests()
        self.case.setUp()
        self.x = self.case.x
        self.db = sqlite3.connect(self.case.path)
        self.db.execute('CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT)')
        self.copy = HyperliquidBingXCopy(self.db, self.x, 1)
        self.rules = fixtures.fixture()[2]
        self.x._rules = lambda _: self.rules
        self.x._request = self.request
        self.base = self.case.contract
        self.x._contract = self.contract
        self.position = D(0)
        self.orders = {}
        self.parents = {}
        self.calls = []
        self.execution = D('.400')
        self.status = 'CANCELLED'
        self.close_results = []
        self.close_reply_lost = False
        self.close_tamper = {}
        self.keep_attachments = False
        self.attachments_use_filled = False
        self.timeout_once = False
        self.fill_next_exit = False
        self.next_exit_status = 'FILLED'
        self.next_exit_execution = None
        self.event = dict(orderId='entry', positionId='epoch', symbol='BTCUSDT',
                          action='OPEN', side='BUY', quantity=10, price=100,
                          updatedAt=time.time_ns() // 1_000_000)
        self.market = tuple(map(D, ('100', '.001', '.001', '2')))
        self.x.set_context(self.event, D(0), D('.085'))

    def tearDown(self):
        self.db.close()
        self.case.tearDown()

    def contract(self, symbol, ratio, quantity, **kwargs):
        return replace(self.base, target_quantity=str(quantity),
                       exits=tuple(replace(o, quantity=str(quantity) if o.full_position else o.quantity)
                                   for o in self.base.exits))

    def request(self, method, path, **kw):
        self.calls.append((method, path, kw))
        if path == 'user/positions':
            long = self.event['side'] == 'BUY'
            return ([dict(symbol='BTC-USDT', positionSide='LONG' if long else 'SHORT',
                          positionAmt=str(self.position if long else -self.position),
                          availableAmt=str(self.position))] if self.position else [])
        if path == 'trade/openOrders':
            return {'orders': [o for o in self.orders.values() if o['status'] == 'NEW']}
        if path == 'trade/order' and method == 'POST':
            if kw['type'] == 'MARKET' or (kw['type'] == 'LIMIT' and kw.get('timeInForce') == 'FOK'):
                reduction = kw.get('reduceOnly') == 'true'
                close_status, close_qty = self.close_results.pop(0) if reduction and self.close_results else ('FILLED', kw['quantity'])
                qty = D(close_qty) if reduction else self.execution
                self.position += -qty if reduction else qty
                order = dict(orderId=str(1000 + len(self.parents)), symbol='BTC-USDT',
                             side=kw['side'], type=kw['type'], positionSide=kw['positionSide'],
                             clientOrderId=kw['clientOrderId'], origQty=kw['quantity'],
                             executedQty=str(qty), status=close_status if reduction else self.status)
                if kw['type'] == 'LIMIT':
                    order['avgPrice'] = self.rules['price']
                if reduction:
                    order.update(self.close_tamper)
                self.parents[kw['clientOrderId']] = order
                if reduction and self.close_reply_lost:
                    self.close_reply_lost = False
                    raise TimeoutError('lost close response')
                if self.keep_attachments and not reduction:
                    for key in ('stopLoss', 'takeProfit'):
                        if key in kw:
                            spec = json.loads(kw[key])
                            oid = str(2000 + len(self.orders))
                            child_qty = str(qty) if self.attachments_use_filled else kw['quantity']
                            self.orders[oid] = dict(orderId=oid, symbol='BTC-USDT', side='SELL' if kw['side'] == 'BUY' else 'BUY',
                                positionSide='BOTH', type=spec['type'], origQty=child_qty,
                                quantity=child_qty, executedQty='0', status='NEW',
                                stopPrice=spec['stopPrice'], workingType=spec['workingType'], reduceOnly='true')
                return {'order': order}
            oid = str(2000 + len(self.orders))
            order = dict(kw, orderId=oid, origQty=kw['quantity'], executedQty='0', status='NEW')
            self.orders[oid] = order
            if self.fill_next_exit:
                self.fill_next_exit = False
                filled = self.next_exit_execution if self.next_exit_execution is not None else kw['quantity']
                order.update(status=self.next_exit_status, executedQty=filled)
                self.position -= D(filled)
            if self.timeout_once:
                self.timeout_once = False
                raise TimeoutError('simulated lost protection response')
            return {'order': order}
        if path == 'trade/order' and method == 'GET':
            if 'clientOrderId' in kw:
                if kw['clientOrderId'] in self.parents:
                    return {'order': self.parents[kw['clientOrderId']]}
                return {'order': next(o for o in self.orders.values()
                                      if o.get('clientOrderId') == kw['clientOrderId'])}
            return {'order': self.orders[kw['orderId']]}
        if path == 'trade/order' and method == 'DELETE':
            self.orders[kw['orderId']]['status'] = 'CANCELLED'
            return {}
        if path == 'trade/cancelReplace':
            old = self.orders[kw['cancelOrderId']]
            old['status'] = 'CANCELLED'
            oid = str(2000 + len(self.orders))
            self.orders[oid] = dict(kw, orderId=oid, origQty=kw['quantity'],
                                    executedQty='0', status='NEW')
            return {'cancelResult': 'SUCCESS', 'newOrderResult': 'SUCCESS', 'newOrderId': oid}
        return self.case.request(method, path, **kw)

    def apply(self):
        return self.copy.apply(self.event, D(0), D('.085'), self.market)

    def entry_posts(self):
        return sum(m == 'POST' and p == 'trade/order' and k['type'] == 'MARKET'
                   and k.get('reduceOnly') != 'true' for m, p, k in self.calls)

    def prepare_close(self, source_quantity=10):
        self.status, self.execution, self.keep_attachments = 'FILLED', D('.850'), True
        self.apply()
        close = dict(self.event, orderId='source-close', action='CLOSE', side='SELL', quantity=source_quantity)
        self.x.set_context(close, D(10), D('.085'))
        return close

    def apply_close(self, close):
        return self.copy.apply(close, D(10), D('.085'), self.market)

    def close_posts(self):
        return [kw for method, path, kw in self.calls if method == 'POST' and path == 'trade/order'
                and kw.get('reduceOnly') == 'true' and kw['type'] == 'MARKET']

    def test_cancelled_partial_close_finishes_only_remaining_risk(self):
        close = self.prepare_close()
        self.close_results = [('CANCELLED', '.300')]
        with self.assertRaisesRegex(ReconciliationRequired, 'Partial close committed'):
            self.apply_close(close)
        self.assertEqual(self.position, D('.550'))
        self.assertEqual(self.apply_close(close), D(0))
        self.assertEqual([D(o['quantity']) for o in self.close_posts()], [D('.850'), D('.550')])
        self.assertEqual(self.db.execute('SELECT count(*) FROM copy_close_attempts').fetchone(), (2,))
        self.assertIsNone(self.apply_close(close))
        self.assertEqual(len(self.close_posts()), 2)

    def test_partial_source_close_keeps_intended_remaining_position(self):
        close = self.prepare_close(source_quantity=5)
        self.close_results = [('CANCELLED', '.200')]
        with self.assertRaises(ReconciliationRequired):
            self.apply_close(close)
        self.assertEqual(self.apply_close(close), D('.425'))
        self.assertEqual([D(o['quantity']) for o in self.close_posts()], [D('.425'), D('.225')])
        self.assertEqual(self.position, D('.425'))

    def test_lost_remainder_close_reply_is_recovered_without_reposting(self):
        close = self.prepare_close()
        self.close_results = [('CANCELLED', '.300')]
        with self.assertRaises(ReconciliationRequired):
            self.apply_close(close)
        self.close_reply_lost = True
        with self.assertRaises(TimeoutError):
            self.apply_close(close)
        self.assertEqual(self.position, D(0))
        self.assertEqual(self.apply_close(close), D(0))
        self.assertEqual(len(self.close_posts()), 2)

    def test_crash_before_partial_close_commit_deducts_execution_once(self):
        close = self.prepare_close()
        self.close_results = [('CANCELLED', '.300')]
        with patch.object(self.x, 'confirmed_reduction_quantity', side_effect=RuntimeError('crash before commit')):
            with self.assertRaisesRegex(RuntimeError, 'crash before commit'):
                self.apply_close(close)
        self.assertEqual(D(self.db.execute('SELECT quantity FROM copied_positions').fetchone()[0]), D('.850'))
        with self.assertRaises(ReconciliationRequired):
            self.apply_close(close)
        self.assertEqual(D(self.db.execute('SELECT quantity FROM copied_positions').fetchone()[0]), D('.550'))
        self.assertEqual(self.apply_close(close), D(0))
        self.assertEqual(len(self.close_posts()), 2)

    def test_zero_fill_close_without_progress_does_not_loop_market_orders(self):
        close = self.prepare_close()
        self.close_results = [('CANCELLED', '0')]
        with self.assertRaises(ReconciliationRequired):
            self.apply_close(close)
        with self.assertRaisesRegex(ReconciliationRequired, 'no progress'):
            self.apply_close(close)
        self.assertEqual(len(self.close_posts()), 1)

    def test_partial_close_wrong_identity_never_commits_or_creates_remainder(self):
        close = self.prepare_close()
        self.close_results = [('CANCELLED', '.300')]
        self.close_tamper = {'side': 'BUY'}
        for _ in range(2):
            with self.assertRaisesRegex(ReconciliationRequired, 'not confirmed terminal'):
                self.apply_close(close)
        self.assertEqual(D(self.db.execute('SELECT quantity FROM copied_positions').fetchone()[0]), D('.850'))
        self.assertEqual(len(self.close_posts()), 1)

    def test_rejected_close_after_journaled_protection_progress_uses_only_remainder(self):
        close = self.prepare_close()
        root = close['orderId']
        client_id = self.x.client_id(root)
        params = dict(symbol='BTC-USDT', side='SELL', positionSide='BOTH', type='MARKET',
                      quantity='0.850', clientOrderId=client_id, reduceOnly='true')
        # Snapshot after a separately confirmed protective fill reduced managed risk.
        self.position = D('.650')
        with self.db:
            self.db.execute('INSERT INTO copy_plans VALUES (?,?,?,?)', (root, '.085', '.850', '.850'))
            self.db.execute('UPDATE copied_positions SET quantity=?', ('.650',))
            self.db.execute('INSERT INTO bingx_submissions VALUES (?,?)', (client_id, json.dumps(params)))
            self.db.execute('INSERT INTO bingx_submission_errors VALUES (?,?,?)', (client_id, 109400, 'rejected'))
        with self.assertRaises(ReconciliationRequired):
            self.apply_close(close)
        self.assertEqual(self.apply_close(close), D(0))
        self.assertEqual([D(o['quantity']) for o in self.close_posts()], [D('.650')])

    def test_filled_close_still_requires_matching_immutable_order_identity(self):
        close = self.prepare_close()
        self.close_tamper = {'clientOrderId': 'unrelated-order'}
        with self.assertRaisesRegex(ReconciliationRequired, 'not confirmed terminal'):
            self.apply_close(close)
        self.assertEqual(D(self.db.execute('SELECT quantity FROM copied_positions').fetchone()[0]), D('.850'))
        self.assertEqual(self.db.execute('SELECT count(*) FROM copied_signals WHERE id=?', (close['orderId'],)).fetchone(), (0,))

    def test_journaled_protection_between_partial_attempts_reduces_next_request(self):
        close = self.prepare_close()
        self.close_results = [('CANCELLED', '.300')]
        with self.assertRaises(ReconciliationRequired):
            self.apply_close(close)
        # Protection reconciliation has confirmed and committed another .200.
        self.position = D('.350')
        with self.db:
            self.db.execute('UPDATE copied_positions SET quantity=?', ('.350',))
        self.assertEqual(self.apply_close(close), D(0))
        self.assertEqual([D(o['quantity']) for o in self.close_posts()], [D('.850'), D('.350')])

    def test_protection_after_unsent_attempt_preparation_supersedes_stale_quantity(self):
        close = self.prepare_close()
        root = close['orderId']
        self.position = D('.650')
        with self.db:
            self.db.execute('INSERT INTO copy_plans VALUES (?,?,?,?)', (root, '.085', '.850', '.850'))
            self.db.execute('INSERT INTO copy_close_attempts VALUES (?,?,?,?,?,NULL)',
                            (root, 0, root, '.850', '.850'))
            self.db.execute('UPDATE copied_positions SET quantity=?', ('.650',))
        with self.assertRaisesRegex(ReconciliationRequired, 'Protection reduced an unsent close'):
            self.apply_close(close)
        self.assertEqual(self.close_posts(), [])
        self.assertEqual(self.apply_close(close), D(0))
        self.assertEqual([D(o['quantity']) for o in self.close_posts()], [D('.650')])

    def test_triggered_stop_new_execution_id_closes_journal_once_without_new_order(self):
        self.status, self.execution, self.keep_attachments = 'FILLED', D('.850'), True
        self.apply()
        stop_id, stop = next((i,o) for i,o in self.orders.items() if o['type'] == 'STOP_MARKET')
        stop.update(orderId='9000000000000000002', triggerOrderId=stop_id,
                    status='FILLED', executedQty='.850')
        self.position = D(0)
        self.x.synchronize_exits(self.db)
        self.assertEqual(self.db.execute('SELECT count(*) FROM copied_positions').fetchone(), (0,))
        self.assertEqual(self.db.execute('SELECT executed_qty FROM copy_exit_fills WHERE order_id=?', (stop_id,)).fetchone(), ('0.850',))
        self.x.synchronize_exits(self.db)
        self.assertEqual(self.close_posts(), [])
        self.assertEqual(self.entry_posts(), 1)

    def test_protection_identity_requires_exact_valid_trigger_link_and_conditional_type(self):
        for trigger, kind, status in [('123', 'STOP_MARKET', 'FILLED'),
                                      (None, 'STOP_MARKET', 'FILLED'),
                                      (1.0, 'STOP_MARKET', 'FILLED'),
                                      ('1', 'MARKET', 'FILLED'),
                                      ('1', 'STOP_MARKET', 'NEW')]:
            with self.subTest(trigger=trigger, kind=kind, status=status):
                self.assertFalse(self.x._protective_identity(dict(orderId='2', triggerOrderId=trigger,
                    type=kind, status=status), '1'))
        self.assertTrue(self.x._protective_identity(dict(orderId='2', triggerOrderId='1',
            type='STOP_MARKET', status='FILLED'), '1'))

    def test_triggered_partial_protection_is_not_counted_twice_and_later_finishes(self):
        from research.trader_review.full_copy_contract import CopyBlocked
        self.status, self.execution, self.keep_attachments = 'FILLED', D('.850'), True
        self.apply()
        stop_id, stop = next((i,o) for i,o in self.orders.items() if o['type'] == 'STOP_MARKET')
        stop.update(orderId='9000000000000000002', triggerOrderId=stop_id,
                    status='PARTIALLYFILLED', executedQty='.450')
        self.position = D('.400')
        self.x._contract = Mock(side_effect=CopyBlocked('source_snapshot_changed'))
        for _ in range(2):
            self.x.synchronize_exits(self.db)
            self.assertEqual(D(self.db.execute('SELECT quantity FROM copied_positions').fetchone()[0]), D('.400'))
        stop.update(status='FILLED', executedQty='.850')
        self.position = D(0)
        self.x.synchronize_exits(self.db)
        self.assertEqual(self.db.execute('SELECT count(*) FROM copied_positions').fetchone(), (0,))
        self.assertEqual(self.close_posts(), [])

    def test_two_sources_have_distinct_client_ids_and_legacy_orders_keep_their_id(self):
        peer = StrictBingXExecution('test-key', 'test-secret', self.case.tmp.name + '/peer.sqlite',
            source_client=None, source_address='another-public-source', expected_uid='123')
        signal = 'hl:BTC:1000:42:open'
        self.assertNotEqual(self.x.client_id(signal), peer.client_id(signal))
        legacy = hashlib.sha256(signal.encode()).hexdigest()[:40]
        with self.db:
            self.db.execute('INSERT INTO bingx_submissions VALUES (?,?)', (legacy, '{}'))
        self.assertEqual(self.x.client_id(signal), legacy)
        self.assertTrue(self.x.has_submission(signal))
        self.assertNotEqual(peer.client_id(signal), legacy)

    def test_terminal_partial_records_actual_size_protection_and_ratio_without_reposting(self):
        self.assertEqual(self.apply(), D('.400'))
        self.assertIsNone(self.apply())
        ratio, quantity = self.db.execute('SELECT ratio,quantity FROM copied_positions').fetchone()
        self.assertEqual((D(ratio), D(quantity)), (D('.04'), D('.4')))
        self.assertEqual(D(self.db.execute('SELECT ratio FROM copy_contracts').fetchone()[0]), D('.04'))
        self.assertEqual(self.entry_posts(), 1)
        self.assertEqual(len(self.orders), 2)
        self.assertTrue(all(D(o['quantity']) == D('.4') for o in self.orders.values()))
        close = dict(self.event, orderId='close', action='CLOSE', side='SELL', quantity=5)
        self.x.set_context(close, D(10), D('.04'))
        self.assertEqual(self.copy.apply(close, D(10), D(0), self.market), D('.2'))
        self.assertEqual(self.position, D('.2'))

    def test_crash_after_partial_adoption_recovers_without_second_market_order(self):
        with patch.object(self.x, 'commit_partial_ratio', side_effect=RuntimeError('simulated crash')):
            with self.assertRaisesRegex(RuntimeError, 'simulated crash'):
                self.apply()
        self.assertEqual(self.db.execute('SELECT count(*) FROM copied_positions').fetchone(), (0,))
        self.assertEqual(self.db.execute('SELECT count(*) FROM copy_partial_entries').fetchone(), (1,))
        self.x = StrictBingXExecution('test-key', 'test-secret', self.case.path,
            trading_enabled=True, source_client=None, source_address='public-test-address', expected_uid='123')
        self.x._request, self.x._contract = self.request, self.contract
        self.x._rules, self.x.equity, self.x.hedge_mode = lambda _: self.rules, lambda: D(85), lambda: False
        self.copy.execution = self.x
        next(iter(self.parents.values()))['optionalExchangeMetadata'] = 'added after restart'
        with self.assertRaisesRegex(ReconciliationRequired, 'journal not committed'):
            self.x.synchronize_exits(self.db)
        self.assertEqual(self.apply(), D('.400'))
        self.assertEqual(self.entry_posts(), 1)
        self.assertEqual(len(self.orders), 2)

    def test_live_partial_stop_and_limit_profit_preserve_exact_semantics(self):
        self.status, self.execution = 'FILLED', D('.850')
        stop, profit = self.base.exits
        self.base = replace(self.base, exits=(replace(stop, quantity='.400', full_position=False),
                           replace(profit, kind='LIMIT', quantity='.450', full_position=False,
                                   stop_price=None, price='110', working_type=None, time_in_force='GTC')))
        self.assertEqual(self.apply(), D('.850'))
        self.assertEqual(self.entry_posts(), 1)
        placed = list(self.orders.values())
        self.assertEqual([(o['type'], D(o['quantity'])) for o in placed],
                         [('STOP_MARKET', D('.400')), ('LIMIT', D('.450'))])
        self.assertEqual((placed[0]['stopPrice'], placed[1]['price'], placed[1]['timeInForce']),
                         ('90', '110', 'GTC'))
        self.assertIsNone(self.apply())
        self.assertEqual(len(self.orders), 2)

    def test_nonterminal_partial_does_not_commit_or_repost(self):
        self.status = 'PARTIALLY_FILLED'
        for _ in range(2):
            with self.assertRaises(ReconciliationRequired):
                self.apply()
        self.assertEqual(self.entry_posts(), 1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM copied_signals').fetchone(), (0,))

    def test_partial_add_updates_combined_ratio_and_total_exit_quantities(self):
        self.apply()
        self.execution = D('.100')
        add = dict(self.event, orderId='add', quantity=5)
        self.x.set_context(add, D(10), D('.04'))
        self.assertEqual(self.copy.apply(add, D(10), D('.04'), self.market), D('.500'))
        ratio, quantity = self.db.execute('SELECT ratio,quantity FROM copied_positions').fetchone()
        self.assertEqual(D(ratio), D('.500') / D(15))
        active = [o for o in self.orders.values() if o['status'] == 'NEW']
        self.assertEqual(len(active), 2)
        self.assertTrue(all(D(o['origQty']) == D('.500') for o in active))
        self.assertEqual(self.entry_posts(), 2)

    def test_terminal_short_partial_uses_short_exposure_and_buy_protection(self):
        stop, profit = self.base.exits
        self.base = replace(self.base, position_side='SHORT', exits=(
            replace(stop, side='BUY', stop_price='110'), replace(profit, side='BUY', stop_price='90')))
        self.event['side'] = 'SELL'
        self.x.set_context(self.event, D(0), D('.085'))
        self.assertEqual(self.apply(), D('.400'))
        self.assertTrue(all(o['side'] == 'BUY' for o in self.orders.values()))
        self.assertEqual(self.entry_posts(), 1)

    def test_initial_stop_limit_and_partial_take_profit_remain_limit_orders(self):
        self.status, self.execution = 'FILLED', D('.850')
        stop, profit = self.base.exits
        self.base = replace(self.base, exits=(
            replace(stop, kind='STOP', price='89', time_in_force='GTC'),
            replace(profit, kind='TAKE_PROFIT', quantity='.400', full_position=False,
                    price='111', time_in_force='GTC')))
        self.assertEqual(self.apply(), D('.850'))
        orders = list(self.orders.values())
        self.assertEqual([(o['type'], o['price'], o['stopPrice'], D(o['quantity'])) for o in orders],
                         [('STOP', '89', '90', D('.850')), ('TAKE_PROFIT', '111', '110', D('.400'))])

    def test_immediate_detached_stop_fill_is_reconciled_without_extra_exit_or_entry(self):
        self.status, self.execution = 'FILLED', D('.850')
        stop, profit = self.base.exits
        self.base = replace(self.base, exits=(stop, replace(profit, kind='LIMIT',
            full_position=False, quantity='.400', stop_price=None, price='110',
            working_type=None, time_in_force='GTC')))
        self.fill_next_exit = True
        self.assertEqual(self.apply(), D('.850'))
        self.assertEqual(self.position, D(0))
        self.x.synchronize_exits(self.db)
        self.x.synchronize_exits(self.db)
        self.assertEqual(self.db.execute('SELECT count(*) FROM copied_positions').fetchone(), (0,))
        self.assertEqual(self.db.execute('SELECT count(*) FROM copy_contracts').fetchone(), (0,))
        self.assertEqual(self.entry_posts(), 1)
        self.assertEqual(len(self.orders), 1)

    def test_initial_protection_partial_fill_then_cancel_is_not_left_pending(self):
        self.status, self.execution = 'FILLED', D('.850')
        stop, profit = self.base.exits
        self.base = replace(self.base, exits=(stop, replace(profit, kind='LIMIT',
            full_position=False, quantity='.400', stop_price=None, price='110',
            working_type=None, time_in_force='GTC')))
        self.fill_next_exit, self.next_exit_status, self.next_exit_execution = True, 'CANCELLED', '.200'
        self.assertEqual(self.apply(), D('.850'))
        self.x.synchronize_exits(self.db)
        self.assertEqual(D(self.db.execute('SELECT quantity FROM copied_positions').fetchone()[0]), D('.650'))
        self.assertEqual(self.db.execute('SELECT count(*) FROM copy_exit_dispatch WHERE result IS NULL').fetchone(), (0,))
        self.assertEqual(self.entry_posts(), 1)
        self.assertEqual(self.db.execute('SELECT count(*) FROM locally_exited_epochs').fetchone(), (0,))
        # A partial protection fill is not a fully closed epoch. A genuinely
        # new source add may still be copied after exposure/protection checks.
        self.execution = D('.425')
        add = dict(self.event, orderId='add-after-partial-exit', quantity=5)
        self.x.set_context(add, D(10), D('.085'))
        self.assertEqual(self.copy.apply(add, D(10), D('.085'), self.market), D('1.075'))

    def test_partial_with_surviving_attached_children_resizes_only_owned_exits(self):
        self.keep_attachments = True
        self.assertEqual(self.apply(), D('.400'))
        active = [o for o in self.orders.values() if o['status'] == 'NEW']
        self.assertEqual(len(active), 2)
        self.assertTrue(all(D(o['origQty']) == D('.400') for o in active))
        self.assertEqual(self.entry_posts(), 1)

    def test_partial_accepts_children_already_sized_to_actual_execution(self):
        self.keep_attachments = self.attachments_use_filled = True
        self.assertEqual(self.apply(), D('.400'))
        self.assertEqual(len(self.orders), 2)
        self.assertFalse(any(p == 'trade/cancelReplace' for _, p, _ in self.calls))

    def test_timeout_after_protection_creation_recovers_by_client_id_without_reposting(self):
        # Custom IDs are supported on plain LIMIT orders, not conditional SL/TP.
        profit = self.base.exits[1]
        self.base = replace(self.base, exits=(replace(profit, kind='LIMIT',
            full_position=False, quantity='.450', stop_price=None, price='110',
            working_type=None, time_in_force='GTC'),))
        self.timeout_once = True
        with self.assertRaises(TimeoutError):
            self.apply()
        self.assertEqual(len(self.orders), 1)
        # Reads recover the missing receipt, then retain the entry fence until
        # the entry consumer commits its actual partial execution.
        with self.assertRaisesRegex(ReconciliationRequired, 'Unadopted entry'):
            self.x.synchronize_exits(self.db)
        self.assertEqual(self.apply(), D('.400'))
        self.assertEqual(len(self.orders), 1)
        self.assertEqual(self.entry_posts(), 1)
        self.assertEqual(sum(m == 'POST' and p == 'trade/order' and k['type'] != 'MARKET'
                             for m, p, k in self.calls), 1)


if __name__ == '__main__':
    unittest.main()
