import json
import sqlite3
import types
import unittest
from decimal import Decimal as D, ROUND_DOWN
from unittest.mock import patch

from research.trader_review.bingx_execution import HyperliquidBingXCopy, ReconciliationRequired
from research.trader_review.strict_bingx_copy import StrictBingXExecution
from research.trader_review.bingx_copy_worker import cycle_sources
import tests.test_bingx_partial_entry as support


class SystemAuditTests(unittest.TestCase):
    def test_multiple_demo_sources_forward_the_shared_allocation_into_actual_sizing(self):
        databases = []
        workers = []
        for index in range(2):
            db = sqlite3.connect(':memory:')
            databases.append(db)
            db.executescript('CREATE TABLE copy_entry_children(adopted INTEGER);'
                            'CREATE TABLE copy_exit_dispatch(result TEXT);')
            workers.append((types.SimpleNamespace(address=str(index)), types.SimpleNamespace(db=db),
                types.SimpleNamespace(environment='demo',allocation=D(300),copy_executed_entries_only=False)))
        row = (1,json.dumps({'updatedAt':1}),None)
        try:
            with patch('research.trader_review.bingx_copy_worker.synchronize',return_value=True), \
                    patch('research.trader_review.bingx_copy_worker.pending_rows',return_value=[row]), \
                    patch('research.trader_review.bingx_copy_worker.cycle') as cycle:
                cycle_sources(workers,min_equity=D(10),allowed_symbols=None)
                self.assertEqual(cycle.call_count,2)
                self.assertEqual([c.kwargs['copy_allocation'] for c in cycle.call_args_list],[D(300),D(300)])
        finally:
            for db in databases:db.close()

    def test_partial_close_restart_matrix_long_short_and_partial_full_source_exits(self):
        scenarios = 0
        for short in (False, True):
            for source_qty in (2, 5, 10):
                for fraction in (D('.25'), D('.5'), D('.75')):
                    for crash_before_commit in (False, True):
                        with self.subTest(short=short, source_qty=source_qty, fraction=fraction,
                                          crash_before_commit=crash_before_commit):
                            case = support.TerminalEntryTests()
                            case.setUp()
                            try:
                                if short:
                                    from dataclasses import replace
                                    stop, profit = case.base.exits
                                    case.base = replace(case.base, position_side='SHORT', exits=(
                                        replace(stop, side='BUY', stop_price='110'),
                                        replace(profit, side='BUY', stop_price='90')))
                                    case.event['side'] = 'SELL'
                                close = case.prepare_close(source_qty)
                                if short:
                                    close['side'] = 'BUY'
                                target = (D(10-source_qty) * D('.085') / D('.001')).to_integral_value(rounding=ROUND_DOWN) * D('.001')
                                requested = D('.850') - target
                                first_fill = (requested * fraction / D('.001')).to_integral_value(rounding=ROUND_DOWN) * D('.001')
                                case.close_results = [('CANCELLED', str(first_fill))]
                                if crash_before_commit:
                                    with patch.object(case.x, 'confirmed_reduction_quantity', side_effect=RuntimeError('crash')):
                                        with self.assertRaises(RuntimeError):
                                            case.apply_close(close)
                                else:
                                    with self.assertRaises(ReconciliationRequired):
                                        case.apply_close(close)
                                restarted = StrictBingXExecution('test-key', 'test-secret', case.case.path,
                                    trading_enabled=True, source_client=None,
                                    source_address='public-test-address', expected_uid='123')
                                restarted._request, restarted._contract = case.request, case.contract
                                restarted._rules, restarted.equity, restarted.hedge_mode = (
                                    lambda _: case.rules, lambda: D(85), lambda: False)
                                case.x = restarted
                                case.copy = HyperliquidBingXCopy(case.db, restarted, 1)
                                if crash_before_commit:
                                    with self.assertRaises(ReconciliationRequired):
                                        case.apply_close(close)
                                self.assertEqual(case.apply_close(close), target)
                                posts = case.close_posts()
                                self.assertEqual(len(posts), 2)
                                self.assertEqual(D(posts[0]['quantity']), requested)
                                self.assertEqual(D(posts[1]['quantity']), requested - first_fill)
                                self.assertNotEqual(posts[0]['clientOrderId'], posts[1]['clientOrderId'])
                                self.assertEqual(case.position, target)
                                self.assertIsNone(case.apply_close(close))
                                self.assertEqual(len(case.close_posts()), 2)
                                scenarios += 1
                            finally:
                                case.tearDown()
        self.assertEqual(scenarios, 36)

    def test_pending_close_fences_peer_entries_before_event_timestamp_ordering(self):
        databases = []
        sources = []
        for index in range(2):
            db = sqlite3.connect(':memory:')
            databases.append(db)
            db.executescript('CREATE TABLE copied_signals(id TEXT);'
                            'CREATE TABLE copy_entry_children(adopted INTEGER);'
                            'CREATE TABLE copy_exit_dispatch(result TEXT);'
                            'CREATE TABLE copy_close_attempts(root_id TEXT,response TEXT);')
            if index == 0:
                db.execute('INSERT INTO copy_close_attempts VALUES (?,?)', ('unfinished-close', '{}'))
            sources.append((types.SimpleNamespace(address=str(index)), types.SimpleNamespace(db=db),
                            types.SimpleNamespace(copy_executed_entries_only=False, open_blocker=None)))
        row = (1, json.dumps({'updatedAt': 1}), None)
        dispatched = []
        def dispatch(source, copier, execution, **kwargs):
            dispatched.append(source.address)
            self.assertEqual(execution.open_blocker, 'another_copy_operation_requires_reconciliation')
        try:
            with patch('research.trader_review.bingx_copy_worker.synchronize', return_value=True), \
                    patch('research.trader_review.bingx_copy_worker.pending_rows',
                          side_effect=lambda db: [] if db is databases[0] else [row]), \
                    patch('research.trader_review.bingx_copy_worker.cycle', side_effect=dispatch):
                cycle_sources(sources, min_equity=D(80), allowed_symbols=None)
            self.assertEqual(dispatched, ['1'])
        finally:
            for db in databases:
                db.close()


if __name__ == '__main__':
    unittest.main()
