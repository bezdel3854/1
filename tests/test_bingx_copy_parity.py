"""Replay missed adds and recover bounded live entries without exchange writes."""
import json
import sqlite3
import tempfile
import time
import unittest
from decimal import Decimal as D
from unittest.mock import Mock

from research.trader_review.bingx_execution import HyperliquidBingXCopy, ReconciliationRequired
from research.trader_review.strict_bingx_copy import StrictBingXExecution
from tests.test_bingx_freshness import FakeExecution


class CopyParityTests(unittest.TestCase):
    def test_entry_snapshot_growth_keeps_order_changes_and_exit_sync_strict(self):
        import copy
        from research.trader_review.strict_bingx_copy import source_snapshot
        from research.trader_review.full_copy_contract import CopyBlocked
        a = dict(assetPositions=[dict(position=dict(coin='BTC',szi='10',leverage=dict(type='cross',value=2)))])
        b = copy.deepcopy(a);b['assetPositions'][0]['position']['szi']='11'
        class Source:
            def __init__(self, change_order=False):self.accounts=0;self.orders=0;self.change_order=change_order
            def get(self, kind, **kwargs):
                if kind=='clearinghouseState':
                    self.accounts+=1
                    return copy.deepcopy(a if self.accounts==1 else b)
                self.orders+=1
                return [{'oid':1}] if self.change_order and self.orders==2 else []
        self.assertEqual(source_snapshot(Source(),'test',allow_entry_growth=True)[0],b)
        with self.assertRaisesRegex(CopyBlocked,'source_changed'):
            source_snapshot(Source(),'test')
        with self.assertRaisesRegex(CopyBlocked,'source_changed'):
            source_snapshot(Source(True),'test',allow_entry_growth=True)

    def test_order_retry_blocks_position_changes_and_never_extends_source_deadline(self):
        from unittest.mock import patch
        from research.trader_review.bingx_execution import EntryExpired
        from research.trader_review.strict_bingx_copy import source_snapshot
        from research.trader_review.full_copy_contract import CopyBlocked

        class Source:
            def __init__(self, *, later_size='-10', expiry=False):
                self.reads = {'clearinghouseState': 0, 'frontendOpenOrders': 0}
                self.later_size, self.expiry, self.ms = later_size, expiry, 100000

            def get(self, kind, **opts):
                self.reads[kind] += 1
                n = self.reads[kind]
                if n >= 3:
                    assert 0 < opts['_timeout'] <= 4
                if kind == 'clearinghouseState':
                    size = '-10' if n < 3 else self.later_size
                    return dict(assetPositions=[dict(position=dict(coin='BTC', szi=size,
                        entryPx='100', leverage=dict(type='cross', value=2)))])
                if self.expiry and n == 4:
                    self.ms = 103000
                return [] if n == 1 else [dict(oid=1)]

        for size in ('-5', '5', '-11'):
            with self.subTest(size=size):
                client = Source(later_size=size)
                with patch('research.trader_review.strict_bingx_copy.time.time_ns',
                           lambda: client.ms * 1_000_000):
                    with self.assertRaisesRegex(CopyBlocked, 'source_changed_during_snapshot'):
                        source_snapshot(client, 'test', allow_entry_growth=True,
                            order_retry_deadline_ms=103000, entry_stage='preflight')
                self.assertEqual(client.reads, {'clearinghouseState': 3, 'frontendOpenOrders': 3})
        client = Source(expiry=True)
        with patch('research.trader_review.strict_bingx_copy.time.time_ns',
                   lambda: client.ms * 1_000_000):
            with self.assertRaises(EntryExpired):
                source_snapshot(client, 'test', order_retry_deadline_ms=103000,
                                entry_stage='preflight')
        self.assertEqual(client.reads, {'clearinghouseState': 4, 'frontendOpenOrders': 4})

    def test_snapshot_growth_exception_never_accepts_reduction_reversal_or_settings_change(self):
        import copy
        from research.trader_review.strict_bingx_copy import source_only_grew
        a = dict(assetPositions=[dict(position=dict(coin='XPL',szi='-141763',
            leverage=dict(type='isolated',value=1,rawUsd='200000')))])
        b = copy.deepcopy(a)
        b['assetPositions'][0]['position'].update(szi='-1560592',
            leverage=dict(type='isolated',value=1,rawUsd='300000'))
        self.assertTrue(source_only_grew(a,b))
        for change in (dict(szi='-1'),dict(szi='1560592'),dict(szi='0'),
                       dict(leverage=dict(type='isolated',value=2,rawUsd='300000')),
                       dict(leverage=dict(type='cross',value=1))):
            c=copy.deepcopy(b);c['assetPositions'][0]['position'].update(change)
            self.assertFalse(source_only_grew(a,c))
        self.assertFalse(source_only_grew(a,dict(assetPositions=[])))
        c=copy.deepcopy(a);c['assetPositions'][0]['position']['leverage']['rawUsd']='300000'
        self.assertFalse(source_only_grew(a,c))

    def test_xpl_short_grows_between_checks_without_increasing_planned_entry(self):
        from research.trader_review.full_copy_contract import compile_contract
        from tests.test_bingx_partial_entry import TerminalEntryTests
        case = TerminalEntryTests()
        case.setUp()
        try:
            rules = dict(price='.045781', price_tick='.000001', quantity_step='1',
                         minimum_quantity='1', minimum_notional='2')
            def contract(size):
                # Replay the morning XPL sequence's first/final source sizes;
                # collateral is held fixed to isolate the concurrent-add race.
                collateral = D('114892')
                account = dict(marginSummary=dict(accountValue='150000'), assetPositions=[
                    dict(position=dict(coin='XPL', szi=str(-size), entryPx='.045781',
                        marginUsed=str(collateral), unrealizedPnl='0',
                        leverage=dict(type='isolated', value=1,
                            rawUsd=str(collateral+size*D('.045781')))))])
                return compile_contract(account, [], 'XPL', 300, rules, observed_ms=1000,
                    now_ms=1000, ratio=D('.001'), target_quantity=141,
                    require_protection=False, allow_isolated_collateral=True)
            first, latest = contract(D(141763)), contract(D(1560592))
            case.x.adverse_entry_limit = D('.002')
            case.x._rules = lambda _: rules
            case.x._contract = Mock(side_effect=[first, latest])
            case.x.verify_refreshed_entry_budget = Mock()
            event = dict(case.event, symbol='XPLUSDT', side='SELL', quantity='141763', price='.045781')
            case.x.set_context(event,D(0),D('.001'))
            params = case.x.opening_parameters('entry','XPL-USDT','SELL',D(141),None)
            self.assertEqual(params['timeInForce'],'FOK')
            saved = json.loads(case.db.execute('SELECT payload FROM copy_contracts').fetchone()[0])
            self.assertEqual((saved['source_quantity'], saved['target_quantity']),('1560592','141'))
            self.assertEqual(saved['position_side'],'SHORT')
            self.assertEqual(case.entry_posts(),0)
            case.x.verify_refreshed_entry_budget.assert_called_once()
        finally:
            case.tearDown()

    def test_source_growth_during_settings_keeps_original_entry_and_latest_margin(self):
        from dataclasses import replace
        from tests.test_bingx_partial_entry import TerminalEntryTests
        case = TerminalEntryTests()
        case.setUp()
        try:
            case.status, case.execution, case.keep_attachments = 'FILLED', D('.850'), True
            original, calls = case.contract, []
            def growing(symbol, ratio, quantity, **kwargs):
                c = original(symbol, ratio, quantity, **kwargs)
                if not kwargs.get('for_exit_sync'):
                    calls.append(c)
                    if len(calls) > 1:
                        c = replace(c, source_quantity='110', target_margin='60')
                return c
            case.x._contract = growing
            case.x.verify_refreshed_entry_budget = Mock()
            self.assertEqual(case.apply(), D('.850'))
            self.assertEqual(case.entry_posts(), 1)
            saved = json.loads(case.db.execute('SELECT payload FROM copy_contracts').fetchone()[0])
            self.assertEqual((saved['source_quantity'], saved['target_margin']), ('110', '60'))
            self.assertEqual(D(saved['target_quantity']), D('.850'))
            case.x.verify_refreshed_entry_budget.assert_called_once()
            self.assertIsNone(case.apply())
            self.assertEqual(case.entry_posts(), 1)
        finally:
            case.tearDown()

    def test_reduction_settings_or_protection_change_still_blocks_before_post(self):
        from dataclasses import replace
        from tests.test_bingx_partial_entry import TerminalEntryTests
        from research.trader_review.full_copy_contract import CopyBlocked
        for change in ({'source_quantity': '1'}, {'leverage': 10},
                       {'margin_type': 'ISOLATED'}, {'position_side': 'SHORT'}, {'exits': ()}):
            with self.subTest(change=change):
                case = TerminalEntryTests()
                case.setUp()
                try:
                    original, calls = case.contract, []
                    def changed(symbol, ratio, quantity, **kwargs):
                        c = original(symbol, ratio, quantity, **kwargs)
                        calls.append(c)
                        return replace(c, **change) if len(calls) > 1 else c
                    case.x._contract = changed
                    with self.assertRaisesRegex(CopyBlocked, 'source_contract_changed_before_dispatch'):
                        case.x.opening_parameters('entry', 'BTC-USDT', 'BUY', D('.850'), None)
                    self.assertEqual(case.entry_posts(), 0)
                finally:
                    case.tearDown()

    def test_refreshed_demo_budget_counts_peer_and_existing_position_once(self):
        from dataclasses import replace
        from research.trader_review.bingx_demo_worker import BingXDemoExecution
        from research.trader_review.full_copy_contract import CopyBlocked, compile_contract
        from tests.test_full_copy_contract import fixture
        with tempfile.TemporaryDirectory() as root:
            x = BingXDemoExecution('key', 'secret', root+'/demo.sqlite', allocation=300,
                source_client=None, source_address='test')
            x.contract_capital = Mock(return_value=D(300))
            x._request = Mock(return_value=[
                dict(symbol='ETH-USDT', positionAmt='1', markPrice='100', leverage='1'),
                dict(symbol='BTC-USDT', positionAmt='1', markPrice='100', leverage='1',
                     isolated=True, initialMargin='120')])
            a,o,r = fixture()
            c = compile_contract(a,o,'BTC',300,r,observed_ms=1000,now_ms=1000)
            x.verify_refreshed_entry_budget(replace(c,target_margin='190'),D(1),D(100))
            with self.assertRaisesRegex(CopyBlocked,'aggregate_demo_margin'):
                x.verify_refreshed_entry_budget(replace(c,target_margin='201'),D(1),D(100))

    def test_zero_fill_live_add_rebases_partial_exit_without_reposting_or_dropping_owned_stops(self):
        from tests.test_bingx_partial_entry import TerminalEntryTests
        case = TerminalEntryTests()
        case.setUp()
        try:
            case.x.adverse_entry_limit = D('.002')
            case.status,case.execution,case.keep_attachments = 'FILLED',D('.850'),True
            case.apply()
            case.status,case.execution,case.keep_attachments = 'CANCELLED',D(0),False
            add = dict(case.event,orderId='unfilled-add',quantity=5,sourcePositionAfter='15')
            case.x.set_context(add,D(10),D('.085'))
            self.assertIsNone(case.copy.apply(add,D(10),D('.085'),case.market))
            self.assertEqual(case.position,D('.850'))
            self.assertEqual(case.db.execute('SELECT count(*) FROM copy_exposure_gaps').fetchone()[0],1)
            self.assertEqual(case.db.execute('SELECT count(*) FROM copy_exit_orders').fetchone()[0],2)
            posted = len([1 for m,p,k in case.calls if m=='POST' and p=='trade/order'])
            self.assertIsNone(case.copy.apply(add,D(10),D('.085'),case.market))
            self.assertEqual(len([1 for m,p,k in case.calls if m=='POST' and p=='trade/order']),posted)
            close = dict(case.event,orderId='source-half-after-gap',action='CLOSE',side='SELL',quantity='7.5')
            self.assertEqual(case.copy.apply(close,D(15),D('.085'),case.market),D('.425'))
            self.assertEqual(case.position,D('.425'))
        finally:
            case.tearDown()

    def test_new_live_policy_attaches_owned_protection_and_copies_partial_then_full_close(self):
        from tests.test_bingx_partial_entry import TerminalEntryTests
        case = TerminalEntryTests()
        case.setUp()
        try:
            case.x.adverse_entry_limit = D('.002')
            case.status,case.execution,case.keep_attachments = 'FILLED',D('.850'),True
            self.assertEqual(case.apply(),D('.850'))
            entries = [kw for m,p,kw in case.calls if m=='POST' and p=='trade/order' and kw['type']=='LIMIT']
            self.assertEqual(len(entries),1)
            self.assertEqual((entries[0]['timeInForce'],entries[0]['price']),('FOK','100.2'))
            self.assertIn('stopLoss',entries[0])
            self.assertIn('takeProfit',entries[0])
            self.assertEqual(case.db.execute('SELECT count(*) FROM copy_exit_orders').fetchone()[0],2)
            close = dict(case.event,orderId='half',action='CLOSE',side='SELL',quantity=5)
            self.assertEqual(case.copy.apply(close,D(10),D('.085'),case.market),D('.425'))
            close.update(orderId='rest')
            self.assertEqual(case.copy.apply(close,D(5),D('.085'),case.market),D(0))
            self.assertEqual(case.position,D(0))
            self.assertEqual([D(x['quantity']) for x in case.close_posts()],[D('.425'),D('.425')])
        finally:
            case.tearDown()

    def test_actual_source_cycle_with_two_missed_adds_closes_every_partial_exit_and_restarts_safely(self):
        with tempfile.TemporaryDirectory() as root:
            db = sqlite3.connect(root+'/copy.sqlite')
            db.execute('CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT)')
            execution = FakeExecution()
            execution.strict_sizing = True
            copy = HyperliquidBingXCopy(db,execution,1)
            before = D(0)
            market = tuple(map(D,('60000','.0001','.0001','2')))
            steps = [('OPEN','.1452',False),('OPEN','.1',False),
                     ('OPEN','.1452',True),('OPEN','.1',False),('OPEN','.1',False),
                     ('OPEN','.2',True),('CLOSE','.09484',False),
                     ('CLOSE','.16693',False),('CLOSE','.52863',False)]
            closes = []
            for index,(action,quantity,skip) in enumerate(steps):
                q = D(quantity)
                event = dict(orderId=str(index),positionId='epoch',symbol='BTCUSDT',action=action,
                             side='SELL' if action=='OPEN' else 'BUY',quantity=quantity,price='60000',
                             updatedAt=time.time_ns()//1_000_000,
                             sourcePositionAfter=str(before+q if action=='OPEN' else before-q))
                if skip:
                    copy.record_expired_entry(event,'confirmed_zero_fill')
                    state = db.execute('SELECT ratio,quantity FROM copied_positions').fetchone()
                    # Re-reading a skipped source event must never rebase twice.
                    copy.record_expired_entry(event,'confirmed_zero_fill')
                    self.assertEqual(db.execute('SELECT ratio,quantity FROM copied_positions').fetchone(),state)
                else:
                    n = len(execution.orders)
                    copy.apply(event,before,D('.026'),market)
                    if action=='CLOSE':
                        self.assertGreater(len(execution.orders),n)
                        closes.append(execution.orders[-1][2])
                before += q if action=='OPEN' else -q
                copy = HyperliquidBingXCopy(db,execution,1)  # restart between every event
            self.assertEqual(before,D(0))
            self.assertEqual(len(closes),3)
            self.assertTrue(all(q>0 for q in closes))
            self.assertEqual(db.execute('SELECT count(*) FROM copied_positions').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT count(*) FROM copy_exposure_gaps').fetchone()[0],2)
            count = len(execution.orders)
            copy.apply(event,D('.52863'),D('.026'),market)
            self.assertEqual(len(execution.orders),count)
            db.close()

    def test_live_limit_bound_is_adverse_only_and_rounds_without_early_mark_rejection(self):
        with tempfile.TemporaryDirectory() as root:
            x = StrictBingXExecution('test-key','test-secret',root+'/copy.sqlite',
                source_client=None,source_address='test',adverse_entry_limit=D('.002'))
            self.assertEqual(x.entry_price_parameters('SELL',D('60400'),
                {'price':'60290','price_tick':'.1'}),dict(type='LIMIT',timeInForce='FOK',price='60279.2'))
            self.assertEqual(x.entry_price_parameters('BUY',D('100.003'),
                {'price':'90','price_tick':'.01'})['price'],'100.20')
            self.assertEqual(x.entry_price_parameters('SELL',D('100.003'),
                {'price':'110','price_tick':'.01'})['price'],'99.81')

    def test_live_fok_recovery_uses_original_request_without_new_settings_or_second_post(self):
        with tempfile.TemporaryDirectory() as root:
            x = StrictBingXExecution('test-key','test-secret',root+'/copy.sqlite',
                source_client=None,source_address='test',adverse_entry_limit=D('.002'),trading_enabled=True)
            x.verify_account_identity = Mock()
            x.adopt_entry_children = Mock()
            x.opening_parameters = Mock(side_effect=AssertionError('cannot rebuild accepted entry'))
            cid = x.client_id('live-fok')
            params = dict(symbol='BTC-USDT',side='SELL',positionSide='SHORT',type='LIMIT',
                          timeInForce='FOK',price='60279.2',quantity='.0037',clientOrderId=cid)
            with sqlite3.connect(x.journal_path) as db:
                db.execute('INSERT INTO bingx_submissions VALUES (?,?)',(cid,json.dumps(params)))
            x._request = Mock(return_value={'order':dict(status='FILLED',executedQty='.0037',avgPrice='60300')})
            x.submit('live-fok','BTC-USDT','SELL',D('.0037'),deadline_ms=1)
            x._request.assert_called_once_with('GET','trade/order',symbol='BTC-USDT',clientOrderId=cid)
            x._request.return_value = {'order':dict(status='FILLED',executedQty='.0037',avgPrice='60200')}
            with self.assertRaisesRegex(ReconciliationRequired,'price limit'):
                x.submit('live-fok','BTC-USDT','SELL',D('.0037'),deadline_ms=1)


if __name__=='__main__':
    unittest.main()
