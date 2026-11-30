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
