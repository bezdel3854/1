import hashlib
import io
import json
import sqlite3
import tempfile
import unittest
import time
import types
from pathlib import Path
from dataclasses import asdict
from decimal import Decimal as D
from unittest.mock import patch, Mock
from urllib.parse import urlsplit

from research.trader_review.bingx_demo_worker import BingXDemoExecution, confirm_demo_funding, demo_journal_paths, audit_closed_margin_history
from research.trader_review.full_copy_contract import compile_contract, CopyBlocked
from tests.test_full_copy_contract import fixture
from tests.test_bingx_freshness import FakeExecution
from research.trader_review.bingx_execution import BingXAPIError, EntryUnfilled, HyperliquidBingXCopy, ReconciliationRequired
from research.trader_review.bingx_copy_worker import batch_executed_entries


class DemoTests(unittest.TestCase):
    def test_closed_margin_history_audit_is_read_only_and_scoped(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            x = BingXDemoExecution('demo', 'secret', path, allocation=300,
                                   source_client=None, source_address='source',
                                   trading_enabled=True, expected_uid='123')
            requested = time.time_ns() // 1_000_000 - 60000
            result = json.dumps({'flat': True, 'verified': None})
            with sqlite3.connect(path) as db:
                db.execute("INSERT INTO copy_margin_dispatch VALUES (27,'epoch','12345','BTC-USDT','598.1184','599.4','.0264',?)", (result,))
                db.execute("INSERT INTO copy_margin_receipts VALUES (27,?,'acknowledged',NULL,NULL)", (requested,))
            x.verify_account_identity = Mock()
            x._request = Mock(return_value={'total':1,'list':[{'amount':'1.2816',
                'time':requested, 'type':1, 'secret':'must-not-log'}]})
            previous = Path(path).read_bytes()
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                audit_closed_margin_history(x)
            x.verify_account_identity.assert_called_once()
            x._request.assert_called_once()
            args, kwargs = x._request.call_args
            self.assertEqual(args, ('GET', 'positionMargin/history'))
            self.assertEqual(kwargs['version'], 1)
            self.assertEqual(kwargs['positionId'], '12345')
            self.assertEqual(kwargs['symbol'], 'BTC-USDT')
            self.assertEqual(kwargs['startTime'], requested-60000)
            self.assertEqual(Path(path).read_bytes(), previous)
            item = json.loads(out.getvalue().splitlines()[-1])
            self.assertEqual(item['copy_status'], 'demo_margin_history_audit')
            self.assertEqual(item['records'][0]['amount'], '1.2816')
            self.assertNotIn('secret', out.getvalue())
            # No access at all for a non-demo adapter.
            x._environment = 'live'
            x._request.reset_mock()
            audit_closed_margin_history(x)
            x._request.assert_not_called()

    def test_closed_margin_history_audit_selects_previous_unverified_transfer(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            x = BingXDemoExecution('demo', 'secret', path, allocation=300,
                                   source_client=None, source_address='source')
            now = time.time_ns() // 1_000_000 - 60000
            result = json.dumps({'flat':True, 'verified':None})
            with sqlite3.connect(path) as db:
                for i in (28,29):
                    db.execute("INSERT INTO copy_margin_dispatch VALUES (?,'epoch',?,'BTC-USDT','10','11','1',?)", (i,str(i),result))
                    db.execute("INSERT INTO copy_margin_receipts VALUES (?,?,'acknowledged',NULL,NULL)", (i,now))
            x.verify_account_identity = Mock()
            x._request = Mock(return_value={'total':0,'records':[]})
            previous = Path(path).read_bytes()
            with patch('sys.stdout', new_callable=io.StringIO):
                audit_closed_margin_history(x)
                audit_closed_margin_history(x, offset=1)
                audit_closed_margin_history(x, offset=2)
            self.assertEqual([c.kwargs['positionId'] for c in x._request.call_args_list], ['29','28'])
            self.assertEqual(Path(path).read_bytes(),previous)

    def test_margin_history_missing_data_is_explicitly_diagnosed(self):
        with tempfile.TemporaryDirectory() as root:
            x = BingXDemoExecution('demo','secret',root+'/vst.sqlite',allocation=300,
                                  source_client=None,source_address='source')
            response = io.BytesIO(b'{"code":0,"msg":""}')
            response.status = 200
            with patch('research.trader_review.bingx_execution.urlopen',return_value=response) as req:
                with patch('sys.stdout', new_callable=io.StringIO) as out:
                    with self.assertRaises(ValueError):
                        x._request('GET','positionMargin/history',version=1,
                                   symbol='BTC-USDT',positionId='12')
            self.assertEqual(req.call_args.args[0].get_method(),'GET')
            self.assertEqual(json.loads(out.getvalue()),{
                'copy_status':'demo_margin_history_reply_unreadable',
                'reply_issue':'success_data_missing'})

    def test_closed_margin_history_empty_is_not_a_verification_or_retry(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            x = BingXDemoExecution('demo','secret',path,allocation=300,
                                  source_client=None,source_address='source')
            requested = time.time_ns() // 1_000_000 - 60000
            result = json.dumps({'flat':True,'verified':None})
            with sqlite3.connect(path) as db:
                db.execute("INSERT INTO copy_margin_dispatch VALUES (1,'epoch','12','BTC-USDT','10','11','1',?)", (result,))
                db.execute("INSERT INTO copy_margin_receipts VALUES (1,?,'acknowledged',NULL,NULL)", (requested,))
            x.verify_account_identity = Mock()
            x._request = Mock(return_value={'total':0,'list':[]})
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                audit_closed_margin_history(x)
            self.assertEqual(json.loads(out.getvalue().splitlines()[-1])['total'],0)
            x._request.assert_called_once()
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute('SELECT result FROM copy_margin_dispatch').fetchone()[0],result)
            # Even an unavailable endpoint must not affect trading or journal state.
            x._request = Mock(side_effect=BingXAPIError(100400,'unsupported'))
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                audit_closed_margin_history(x)
            self.assertEqual(json.loads(out.getvalue().splitlines()[-1])['copy_status'],'demo_margin_history_unavailable')
            x._request.assert_called_once()
            x._request = Mock(return_value={'total':'0','list':[]})
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                audit_closed_margin_history(x)
            self.assertEqual(json.loads(out.getvalue().splitlines()[-1])['total'],0)
            x._request = Mock(return_value={})
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                audit_closed_margin_history(x)
            self.assertEqual(json.loads(out.getvalue().splitlines()[-1])['copy_status'],
                             'demo_margin_history_schema_unexpected')
            x._request = Mock(return_value={'total':0,'list':None})
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                audit_closed_margin_history(x)
            report = json.loads(out.getvalue().splitlines()[-1])
            self.assertEqual(report['total'],0)
            self.assertIsNone(report['record_field'])
            x._request.assert_called_once()
            x._request = Mock(return_value={'total':1,'records':[{'changeMargin':'1','operationType':'ADD_MARGIN','secret':'1234','memo':'user private text'}]})
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                audit_closed_margin_history(x)
            report = json.loads(out.getvalue().splitlines()[-1])
            self.assertEqual(report['record_field'],'records')
            self.assertEqual(report['records'][0]['changeMargin'],'1')
            self.assertEqual(report['records'][0]['operationType'],'ADD_MARGIN')
            self.assertNotIn('secret',report['records'][0])
            self.assertNotIn('memo',report['records'][0])

    def test_vst_history_verified_addition_prevents_duplicate_and_counts_shared_margin(self):
        with tempfile.TemporaryDirectory() as root:
            path=root+'/vst.sqlite'
            peer_path=root+'/peer.sqlite'
            position=dict(positionId='2135395036485914626',symbol='BTC-USDT',
                          positionAmt='0.0264',positionSide='SHORT',isolated=True,
                          initialMargin='598.1184',avgPrice='45312.0',leverage=2)
            contract=dict(symbol='BTC-USDT',position_side='SHORT',margin_type='ISOLATED',
                          target_quantity='0.0264',target_margin='599.2831',
                          isolated_collateral_adjusted=True,isolated_extra_margin='1.1647')
            posts=[]
            def request(method, endpoint, **params):
                if method=='POST':
                    posts.append(params)
                    return {}  # the actual demo endpoint returns an empty success acknowledgement
                if endpoint=='user/positions':
                    return [dict(position)]
                self.assertEqual(endpoint,'positionMargin/history')
                self.assertEqual(params['positionId'],position['positionId'])
                with sqlite3.connect(path) as db:
                    requested=db.execute('SELECT requested_ms FROM copy_margin_receipts ORDER BY dispatch_id DESC LIMIT 1').fetchone()[0]
                return {'total':1,'records':[dict(positionId=position['positionId'],
                         symbol='BTC-USDT',time=requested//1000*1000,
                         changeReason='ManualMarginAddition',marginChange='1.16470000',
                         marginAfterChange='599.28310000')]}
            def make():
                x=BingXDemoExecution('demo','secret',path,allocation=None,source_client=None,
                                     source_address='source',trading_enabled=True)
                x.verify_account_identity=Mock()
                x.equity=Mock(return_value=D('607.7847'))
                x._positions=Mock(return_value=[dict(position)])
                x._request=request
                return x
            x=make()
            x._sync_collateral('epoch',contract)
            x._sync_collateral('epoch',contract)
            make()._sync_collateral('epoch',contract)
            self.assertEqual(len(posts),1)
            self.assertEqual(posts[0]['amount'],'1.1647')
            self.assertEqual(x._effective_isolated_margin(position),D('599.2831'))
            with sqlite3.connect(path) as db:
                result=json.loads(db.execute('SELECT result FROM copy_margin_dispatch').fetchone()[0])
            self.assertEqual(result['history_verified']['margin_after_change'],'599.28310000')
            # The other source counts the verified adjustment too.
            peer=BingXDemoExecution('demo','secret',peer_path,allocation=None,
                                    source_client=None,source_address='peer')
            peer.peer_journals=(path,)
            self.assertEqual(peer._effective_isolated_margin(position),D('599.2831'))
            with self.assertRaises(ReconciliationRequired):
                peer._effective_isolated_margin(dict(position,positionAmt='0.0265'))
            self.assertEqual(peer._effective_isolated_margin(dict(position,initialMargin='599.2831')),D('599.2831'))

    def test_margin_history_requires_unique_exact_matching_addition(self):
        with tempfile.TemporaryDirectory() as root:
            x=BingXDemoExecution('demo','secret',root+'/vst.sqlite',allocation=300,
                                 source_client=None,source_address='source')
            now=time.time_ns()//1000000-2000
            row=dict(positionId='12',symbol='BTC-USDT',time=now//1000*1000,
                     changeReason='ManualMarginAddition',marginChange='1.1647',
                     marginAfterChange='599.2831')
            good={'total':1,'records':[row]}
            for bad in [{'total':0,'records':[]},
                        {'total':2,'records':[row,row]},
                        {'total':1,'records':[dict(row,positionId='13')]},
                        {'total':1,'records':[dict(row,marginChange='1.1646')]},
                        {'total':1,'records':[dict(row,changeReason='FundingFeeSettlement')]},
                        {'total':1,'records':[dict(row,marginAfterChange='600')]},
                        {'total':1,'records':[dict(row,time=now-60000)]}]:
                x._request=Mock(return_value=bad)
                self.assertIsNone(x._verify_margin_history('12','BTC-USDT',D('598.1184'),D('599.2831'),now))
            x._request=Mock(return_value=good)
            self.assertIsNotNone(x._verify_margin_history('12','BTC-USDT',D('598.1184'),D('599.2831'),now))
            self.assertIsNone(x._verify_margin_history('12','BTC-USDT',D('599.2831'),D('598.1184'),now))

    def test_margin_history_uses_observed_vst_position_and_ledger_precision(self):
        with tempfile.TemporaryDirectory() as root:
            x=BingXDemoExecution('demo','secret',root+'/vst.sqlite',allocation=300,
                                 source_client=None,source_address='source')
            now=time.time_ns()//1000000-2000
            for before,target,change,after in [
                ('601.2528','601.3684','0.11559999','601.36838500'),
                ('601.4576','601.5154','0.05780000','601.51537000'),
                ('598.1184','599.2831','1.16470000','599.28310000')]:
                row=dict(positionId='12',symbol='BTC-USDT',time=now//1000*1000,
                         changeReason='ManualMarginAddition',marginChange=change,
                         marginAfterChange=after)
                x._request=Mock(return_value={'total':1,'records':[row]})
                result=x._verify_margin_history('12','BTC-USDT',D(before),D(target),now)
                self.assertIsNotNone(result)
                self.assertEqual(D(result['margin_after_change']),D(after))
                for wrong in [dict(row,marginChange=str(D(change)+D('.00000003'))),
                              dict(row,marginAfterChange=str(D(after)+D('.0001'))),
                              dict(row,marginChange=str(-D(change)))]:
                    x._request=Mock(return_value={'total':1,'records':[wrong]})
                    self.assertIsNone(x._verify_margin_history('12','BTC-USDT',D(before),D(target),now))

    def test_source_fill_fees_and_funding_are_not_margin_transfers(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            address = '0x' + '1' * 40
            x = BingXDemoExecution('demo', 'secret', path, allocation=300, source_client=None,
                                   source_address=address, trading_enabled=True)
            stamp = 1797253368182
            with sqlite3.connect(path) as journal:
                journal.execute('CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)')
                journal.execute('CREATE TABLE hl_fills (id TEXT PRIMARY KEY, time INTEGER, payload TEXT)')
                journal.executemany('INSERT INTO meta VALUES (?,?)', [
                    ('hl_address', address),
                    ('hl_cursor', json.dumps(dict(exact_positions={'BTC': '-5'},
                                                 epochs={'BTC': f'hl:BTC:{stamp}:999:position'}))),
                ])
                # Trade IDs need not be chronological; require the full size chain.
                for tid, before, size, fee in [(999,'0','2','37.4008'), (111,'-2','3','56.101198')]:
                    fill = dict(coin='BTC', time=stamp, tid=tid, oid=634298607245,
                                side='A', dir='Open Short', startPosition=before,
                                sz=size, px='46751', fee=fee, feeToken='USDC', closedPnl='0')
                    journal.execute('INSERT INTO hl_fills VALUES (?,?,?)',
                                    (f'BTC:{stamp}:{tid}', stamp, json.dumps(fill)))

            # The first refusal precisely matched the source's opening fee.
            # At 15:00 UTC the second funding credit took the difference past
            # BingX VST's 0.01 tolerance. No source size/entry change occurred.
            base_raw = D('350632.5')
            p = dict(coin='BTC', szi='-5', entryPx='46751', positionValue='235305',
                     unrealizedPnl='-1550')
            account = dict(assetPositions=[dict(position=p)],
                           marginSummary=dict(accountValue='115000'))
            rules = dict(price='46723', price_tick='0.1', quantity_step='.0001',
                         minimum_quantity='.0001', minimum_notional='2')
            target = dict(positionId='12345', positionAmt='-0.0127', positionSide='SHORT',
                          symbol='BTC-USDT', isolated=True, initialMargin='296.6911',
                          avgPrice='46723', leverage=2)
            x._rules = Mock(return_value=rules)
            x.contract_capital = Mock(return_value=D('300'))
            x.verify_account_identity = Mock()
            x._positions = Mock(return_value=[target])
            x._request = Mock(side_effect=AssertionError('No margin write should be dispatched'))

            def update(funding, deliberate='0'):
                raw = base_raw - D('93.501998') - D(funding) + D(deliberate)
                p.update(leverage=dict(type='isolated', value=2, rawUsd=str(raw)),
                         cumFunding=dict(sinceOpen=funding, sinceChange=funding),
                         marginUsed=str(raw-D(p['positionValue'])))
                with patch('research.trader_review.strict_bingx_copy.source_snapshot',
                           return_value=(account, [], time.time_ns() // 1_000_000)):
                    return x._contract('BTC-USDT', D('.00254'), D('.0127'), for_exit_sync=True)

            for funding, legacy_target in [('0', '296.4535'), ('-5.846748', '296.4684'),
                                           ('-7.915342', '296.4736'), ('1.25', '296.4503')]:
                contract = update(funding)
                legacy = compile_contract(account, [], 'BTC', D('300'), rules,
                    observed_ms=time.time_ns() // 1_000_000, now_ms=time.time_ns() // 1_000_000,
                    ratio=D('.00254'), target_quantity=D('.0127'), require_protection=False,
                    for_exit_sync=True, allow_isolated_collateral=True)
                self.assertEqual(D(legacy.target_margin).quantize(D('.0001'), rounding='ROUND_FLOOR'),
                                 D(legacy_target))
                self.assertFalse(contract.isolated_collateral_adjusted)
                self.assertEqual(D(contract.isolated_extra_margin), 0)
                x._sync_collateral('position', asdict(contract))
            x._request.assert_not_called()
            self.assertEqual(D(update('-7.915342', '80').isolated_extra_margin), D('.2032'))
            self.assertEqual(D(update('-7.915342', '-80').isolated_extra_margin), D('-.2032'))
            with sqlite3.connect(path) as journal:
                journal.execute('DELETE FROM hl_fills WHERE id=?', (f'BTC:{stamp}:111',))
                self.assertEqual(journal.execute('SELECT count(*) FROM copy_margin_dispatch').fetchone()[0], 0)
            self.assertTrue(update('-7.915342').isolated_collateral_adjusted)

    def test_definitive_margin_refusal_is_not_pending_or_reposted_after_restart(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            position = dict(positionId='12345', positionAmt='0.0126', positionSide='SHORT',
                            symbol='BTC-USDT', isolated=True, initialMargin='296.0483',
                            avgPrice='46991.8', leverage=2)
            contract = dict(symbol='BTC-USDT', position_side='SHORT', margin_type='ISOLATED',
                            target_quantity='0.0126', target_margin='295.55',
                            isolated_collateral_adjusted=True, isolated_extra_margin='-0.50')
            posts = []

            def request(method, endpoint, **params):
                if method == 'GET':
                    return [dict(position)]
                posts.append((endpoint, params))
                raise BingXAPIError(101253, 'Insufficient adjustable margin')

            def execution():
                x = BingXDemoExecution('key', 'secret', path, allocation=300, source_client=None,
                                       source_address='test', trading_enabled=True)
                x.verify_account_identity = Mock()
                x.equity = Mock(return_value=D('578.7014'))
                x._positions = Mock(side_effect=lambda _: [dict(position)])
                x._request = request
                return x

            with patch('sys.stdout', new_callable=io.StringIO) as out:
                execution()._sync_collateral('epoch', contract)
                execution()._sync_collateral('epoch', contract)
            self.assertEqual(len(posts), 1)
            self.assertEqual(json.loads(out.getvalue())['api_code'], 101253)
            with sqlite3.connect(path) as db:
                result, = db.execute('SELECT result FROM copy_margin_dispatch').fetchone()
                self.assertEqual(json.loads(result), {'rejected': True, 'api_code': 101253})

    def test_unclassified_api_error_does_not_clear_non_idempotent_margin_fence(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            x = BingXDemoExecution('key', 'secret', path, allocation=300, source_client=None,
                                   source_address='test', trading_enabled=True)
            x.verify_account_identity = Mock()
            x.equity = Mock(return_value=D('500'))
            position = dict(positionId='12345', positionAmt='3', positionSide='LONG',
                            isolated=True, initialMargin='150')
            x._positions = Mock(return_value=[position])
            posts = []

            def request(method, endpoint, **params):
                if method == 'GET':
                    return [dict(position)]
                posts.append(params)
                raise BingXAPIError(109500, 'Internal server error')

            x._request = request
            contract = dict(symbol='BTC-USDT', position_side='LONG', margin_type='ISOLATED',
                            target_quantity='3', target_margin='165')
            with patch('sys.stdout', new_callable=io.StringIO) as out:
                with self.assertRaises(BingXAPIError):
                    x._sync_collateral('epoch', contract)
            self.assertEqual(json.loads(out.getvalue())['copy_status'], 'isolated_collateral_outcome_unknown')
            with self.assertRaises(ReconciliationRequired):
                x._sync_collateral('epoch', contract)
            self.assertEqual(len(posts), 1)
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute('SELECT result FROM copy_margin_dispatch').fetchone(), (None,))

    def test_normal_isolated_slippage_never_dispatches_margin_transfer(self):
        # Replay the production BTC base margin at its actual BingX fill.
        with tempfile.TemporaryDirectory() as root:
            x = BingXDemoExecution('key','secret',root+'/vst.sqlite',allocation=300,
                source_client=None,source_address='test',trading_enabled=True)
            x.verify_account_identity = Mock()
            position = dict(positionId='12345',positionAmt='0.0127',positionSide='SHORT',
                            isolated=True,initialMargin='295.3830',avgPrice='46517',leverage=2)
            x._positions = Mock(return_value=[position])
            x._request = Mock(side_effect=AssertionError('No collateral POST or extra account read expected'))
            contract = dict(symbol='BTC-USDT',position_side='SHORT',margin_type='ISOLATED',
                target_quantity='.0127',target_margin='295.55',isolated_collateral_adjusted=False,
                isolated_extra_margin='0')
            x._sync_collateral('epoch',contract)
            # Deployed legacy contracts also carry the explicit normal flag.
            contract.pop('isolated_extra_margin');x._sync_collateral('epoch',contract)
            x._request.assert_not_called()

    def test_extra_collateral_uses_own_fill_price_and_removes_source_slippage(self):
        with tempfile.TemporaryDirectory() as root:
            x = BingXDemoExecution('key','secret',root+'/vst.sqlite',allocation=300,
                source_client=None,source_address='test',trading_enabled=True)
            x.verify_account_identity=Mock();x.equity=Mock(return_value=D('500'))
            position=dict(positionId='12345',positionAmt='3',positionSide='LONG',isolated=True,
                          initialMargin='151.5',avgPrice='101',leverage=2)
            x._positions=Mock(side_effect=lambda _: [dict(position)])
            transfers=[]
            def request(method,path,**kw):
                if method=='GET':return [dict(position)]
                transfers.append(kw);position['initialMargin']=str(D(position['initialMargin'])+D(kw['amount']))
                return dict(symbol='BTC-USDT',amount=kw['amount'],type=1)
            x._request=request
            c=dict(symbol='BTC-USDT',position_side='LONG',margin_type='ISOLATED',
                target_quantity='3',target_margin='165',isolated_collateral_adjusted=True,
                isolated_extra_margin='15')
            x._sync_collateral('epoch',c);x._sync_collateral('epoch',c)
            self.assertEqual(len(transfers),1)
            self.assertEqual(D(transfers[0]['amount']),D('15'))
            self.assertEqual(D(position['initialMargin']),D('166.5'))

    def test_removed_source_collateral_uses_target_basis_and_reconciles_once(self):
        with tempfile.TemporaryDirectory() as root:
            x=BingXDemoExecution('key','secret',root+'/vst.sqlite',allocation=300,
                source_client=None,source_address='test',trading_enabled=True)
            x.verify_account_identity=Mock();x.equity=Mock(return_value=D('500'))
            p=dict(positionId='12345',positionAmt='3',positionSide='SHORT',isolated=True,
                   initialMargin='151.5',avgPrice='101',leverage=2)
            x._positions=Mock(side_effect=lambda _: [dict(p)])
            posts=[]
            def request(method,path,**kw):
                if method=='GET':return [dict(p)]
                posts.append(kw);p['initialMargin']=str(D(p['initialMargin'])-D(kw['amount']))
                raise TimeoutError('accepted reduction, response lost')
            x._request=request
            c=dict(symbol='BTC-USDT',position_side='SHORT',margin_type='ISOLATED',
                   target_quantity='3',target_margin='135',isolated_collateral_adjusted=True,
                   isolated_extra_margin='-15')
            with self.assertRaises(TimeoutError):x._sync_collateral('epoch',c)
            x._sync_collateral('epoch',c)
            self.assertEqual(len(posts),1)
            self.assertEqual(posts[0]['type'],2)
            self.assertEqual(D(posts[0]['amount']),D('15'))
            self.assertEqual(D(p['initialMargin']),D('136.5'))

    def test_verified_added_isolated_collateral_is_preserved_in_demo_contract_only(self):
        account, orders, rules = fixture()
        account['assetPositions'][0]['position'].update(entryPx='100', marginUsed='565',
            unrealizedPnl='15', leverage={'type': 'isolated', 'value': 2, 'rawUsd': '-450'})
        contract = compile_contract(account, orders, 'BTC', 300, rules,
            observed_ms=1000, now_ms=1000, allow_isolated_collateral=True)
        self.assertTrue(contract.isolated_collateral_adjusted)
        self.assertEqual(D(contract.target_margin), D('165'))
        with self.assertRaisesRegex(CopyBlocked, 'isolated_collateral'):
            compile_contract(account, orders, 'BTC', 300, rules, observed_ms=1000, now_ms=1000)
        account['assetPositions'][0]['position']['leverage']['rawUsd'] = '-400'
        with self.assertRaisesRegex(CopyBlocked, 'isolated_collateral'):
            compile_contract(account, orders, 'BTC', 300, rules, observed_ms=1000, now_ms=1000,
                             allow_isolated_collateral=True)

    def test_isolated_margin_timeout_recovers_by_read_without_duplicate_transfer(self):
        with tempfile.TemporaryDirectory() as root:
            x = BingXDemoExecution('key', 'secret', root+'/vst.sqlite', allocation=300,
                source_client=None, source_address='test', trading_enabled=True)
            x.verify_account_identity = Mock()
            x.equity = Mock(return_value=D('489.8475'))
            position = dict(symbol='BTC-USDT', positionSide='LONG', positionId='12345',
                            positionAmt='3', initialMargin='150', isolated=True)
            x._positions = Mock(side_effect=lambda _: [dict(position)])
            posts = []
            def request(method, path, **kwargs):
                if path == 'user/positions':
                    return [dict(position)]
                self.assertEqual((method,path), ('POST','trade/positionMargin'))
                posts.append(kwargs)
                position['initialMargin'] = '165'
                raise TimeoutError('response lost after applied transfer')
            x._request = request
            contract = dict(symbol='BTC-USDT', position_side='LONG', margin_type='ISOLATED',
                            target_quantity='3', target_margin='165')
            with self.assertRaises(TimeoutError):
                x._sync_collateral('epoch', contract)
            self.assertEqual(posts[0]['amount'], '15.0000')
            self.assertEqual(posts[0]['positionId'], '12345')
            self.assertNotIn('positionSide', posts[0])
            # The next cycle reads actual margin; it cannot issue another POST.
            x._sync_collateral('epoch', contract)
            self.assertEqual(len(posts), 1)
            with sqlite3.connect(x.journal_path) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM copy_margin_dispatch WHERE result IS NULL').fetchone()[0], 0)

    def test_ambiguous_unapplied_margin_transfer_stays_fenced_and_budget_is_not_bypassed(self):
        with tempfile.TemporaryDirectory() as root:
            x = BingXDemoExecution('key','secret',root+'/vst.sqlite',allocation=300,
                source_client=None,source_address='test',trading_enabled=True)
            x.verify_account_identity = Mock()
            x.equity = Mock(return_value=D('489.8475'))
            position = dict(positionId='12345',positionAmt='3',positionSide='LONG',
                            isolated=True,initialMargin='150')
            x._positions = Mock(return_value=[position])
            x._request = Mock(return_value=[position])
            c = dict(symbol='BTC-USDT',position_side='LONG',margin_type='ISOLATED',
                     target_quantity='3',target_margin='301')
            with self.assertRaisesRegex(CopyBlocked,'aggregate_demo_margin'):
                x._sync_collateral('epoch',c)
            self.assertTrue(all(call.args[0] == 'GET' for call in x._request.call_args_list))
            c['target_margin'] = '165'
            def request(method,path,**kw):
                if method == 'GET':return [position]
                raise TimeoutError('unknown outcome')
            x._request = Mock(side_effect=request)
            with self.assertRaises(TimeoutError):x._sync_collateral('epoch',c)
            with self.assertRaisesRegex(ReconciliationRequired,'never repeat blindly'):
                x._sync_collateral('epoch',c)
            self.assertEqual(sum(call.args[0]=='POST' for call in x._request.call_args_list),1)
    def test_additional_demo_source_keeps_primary_journal_and_has_distinct_peer_path(self):
        primary = Path('/data/bingx-vst-97e/hyperliquid-bingx-demo.sqlite')
        paths = demo_journal_paths(primary, ['0x'+'1'*40, '0x'+'2'*40])
        self.assertEqual(paths[0], primary)
        self.assertNotEqual(paths[1], primary)
        self.assertEqual(paths[1].parent, primary.parent)
        self.assertIn('2'*40, paths[1].name)

    def test_shared_demo_allocation_counts_other_symbols_before_new_entry(self):
        x = self.make(trading_enabled=True)
        x.has_submission = Mock(return_value=False)
        x.equity = Mock(return_value=D('489.8475'))
        def request(method, path, **kwargs):
            if path == 'user/positions':
                return [dict(symbol='XPL-USDT', positionAmt='100', markPrice='5', leverage='2')]
            raise AssertionError((method,path,kwargs))
        x._request = request
        x._rules = Mock(return_value={'price': '100'})
        x.source_client = types.SimpleNamespace(get=Mock(return_value={
            'assetPositions': [{'position': {'coin': 'BTC', 'leverage': {'value': 2}}}]}))
        # Existing peer uses 250 margin. Another 100 cannot use its own 300.
        with self.assertRaisesRegex(CopyBlocked, 'aggregate_demo_margin'):
            x.opening_parameters('peer-entry', 'BTC-USDT', 'BUY', D(2), None)

    def funding_fixture(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript('CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT);'
                         'CREATE TABLE copy_cutover(id INTEGER PRIMARY KEY,ms INTEGER);'
                         'INSERT INTO copy_cutover VALUES(1,1);')
        for table in ('bingx_submissions','copied_positions','copy_exit_dispatch','copy_exit_orders','copy_plans'):
            db.execute('CREATE TABLE '+table+'(id TEXT)')
        source = types.SimpleNamespace(address='new-source', poll=Mock())
        copier = types.SimpleNamespace(db=db, cutover_ms=1)
        execution = Mock()
        execution.equity.return_value = D('489.8475')
        execution._request.return_value = []
        execution._orders.return_value = []
        return source, copier, execution

    def test_adopt_actual_flat_vst_balance_without_requiring_reset_to_allocation(self):
        source, copier, x = self.funding_fixture()
        self.assertTrue(confirm_demo_funding(source, copier, x, D(300), adopt_funded=True))
        record = json.loads(copier.db.execute("SELECT value FROM meta WHERE key='demo_funding_verified'").fetchone()[0])
        self.assertEqual(record['actual_equity'], '489.8475')
        self.assertEqual(record['allocation'], '300')
        self.assertGreater(copier.cutover_ms, 1)
        source.poll.assert_called_once()
        x._request.assert_called_once_with('GET', 'user/positions')

    def test_full_balance_adoption_needs_explicit_adoption_and_minimum(self):
        source, copier, x = self.funding_fixture()
        self.assertFalse(confirm_demo_funding(source, copier, x, None))
        x.equity.return_value = D('9.99')
        self.assertFalse(confirm_demo_funding(source, copier, x, None, adopt_funded=True))
        x.equity.return_value = D('594.3133')
        self.assertTrue(confirm_demo_funding(source, copier, x, None, adopt_funded=True))
        record = json.loads(copier.db.execute("SELECT value FROM meta WHERE key='demo_funding_verified'").fetchone()[0])
        self.assertEqual((record['allocation_policy'], record['allocation']), ('full_balance', '594.3133'))
        source.poll.assert_called_once()

    def test_existing_funds_need_explicit_adoption_and_sufficient_actual_balance(self):
        source, copier, x = self.funding_fixture()
        self.assertFalse(confirm_demo_funding(source, copier, x, D(300)))
        x.equity.return_value = D('299.99')
        self.assertFalse(confirm_demo_funding(source, copier, x, D(300), adopt_funded=True))
        source.poll.assert_not_called()
        self.assertEqual(copier.cutover_ms, 1)

    def test_funded_demo_adoption_rejects_exposure_or_old_trade_claims(self):
        source, copier, x = self.funding_fixture()
        x._request.return_value = [{'positionAmt': '1'}]
        with self.assertRaises(CopyBlocked):
            confirm_demo_funding(source, copier, x, D(300), adopt_funded=True)
        x._request.return_value = []
        copier.db.execute("INSERT INTO bingx_submissions VALUES ('unknown-old-order')")
        with self.assertRaises(ReconciliationRequired):
            confirm_demo_funding(source, copier, x, D(300), adopt_funded=True)
        source.poll.assert_not_called()

    def test_wrong_uid_cannot_adopt_funds_or_baseline_new_source(self):
        source, copier, x = self.funding_fixture()
        x.verify_account_identity.side_effect = CopyBlocked('account_uid_mismatch_no_mutations_allowed')
        with self.assertRaises(CopyBlocked):
            confirm_demo_funding(source, copier, x, D(300), adopt_funded=True)
        x.equity.assert_not_called()
        source.poll.assert_not_called()

    def test_fok_submission_recovers_immutable_limit_request_without_second_post(self):
        with tempfile.TemporaryDirectory() as root:
            x = BingXDemoExecution('key', 'secret', root+'/vst.sqlite', allocation=300,
                source_client=None, source_address='test', trading_enabled=True)
            x.verify_account_identity = Mock()
            x.hedge_mode = Mock(return_value=False)
            x.opening_parameters = Mock(return_value=dict(type='LIMIT', timeInForce='FOK', price='100.2'))
            with patch.object(x, '_request', side_effect=[{}, TimeoutError('lost read')]) as requests:
                with self.assertRaises(TimeoutError):
                    x.submit('fok-recovery', 'BTC-USDT', 'BUY', D('.001'))
                self.assertEqual(requests.call_args_list[0].args, ('POST', 'trade/order'))
            x.opening_parameters.side_effect = AssertionError('must recover original request')
            x.hedge_mode.side_effect = AssertionError('no new mode read during recovery')
            with patch.object(x, '_request', return_value={'order': {'status': 'FILLED', 'avgPrice': '100.1'}}) as requests:
                x.submit('fok-recovery', 'BTC-USDT', 'BUY', D('.001'))
                requests.assert_called_once_with('GET', 'trade/order', symbol='BTC-USDT',
                                                 clientOrderId=x.client_id('fok-recovery'))

    def make(self,**kwargs):
        return BingXDemoExecution('key','secret',':memory:',allocation=D('300'),
            source_client=None,source_address='test',expected_uid='123',**kwargs)

    def test_entry_cap_rounds_toward_the_trader_on_both_sides(self):
        execution = self.make()
        for side, price in [('BUY', '100.20'), ('SELL', '99.81')]:
            with self.subTest(side=side):
                self.assertEqual(execution.entry_price_parameters(side, D('100.003'), {'price_tick': '.01'}),
                                 dict(type='LIMIT', timeInForce='FOK', price=price))

    def test_fok_zero_execution_clears_pending_protection_but_partial_fill_does_not(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            x = BingXDemoExecution('key', 'secret', path, allocation=300, source_client=None, source_address='test')
            cid = hashlib.sha256(b'replay').hexdigest()[:40]
            with sqlite3.connect(path) as db:
                db.execute('insert into bingx_submissions values (?,?)',
                           (cid, json.dumps(dict(timeInForce='FOK', side='BUY', price='100.2'))))
                db.execute('insert into copy_entry_children values (?,?,?,?,?,?,?)',
                           ('replay', 'epoch', 'SOL-USDT', '1', '["existing"]', '{}', 0))
            x._orders = lambda _: [{'orderId': 'existing'}]
            x.check_entry_result('replay', 'SOL-USDT', dict(status='CANCELLED', executedQty='.1'))
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute('select adopted from copy_entry_children').fetchone()[0], 0)
            with self.assertRaises(ReconciliationRequired):
                x.check_entry_result('replay', 'SOL-USDT', dict(status='FILLED', avgPrice='100.21'))
            for _ in range(2):
                with self.assertRaises(EntryUnfilled):
                    x.check_entry_result('replay', 'SOL-USDT', dict(status='CANCELLED', executedQty='0'))
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute('select adopted from copy_entry_children').fetchone()[0], 1)

    def test_demo_orders_settings_and_reads_never_use_real_exchange_host(self):
        x=self.make(trading_enabled=True)
        for method,path in [('GET','user/positions'),('POST','trade/order'),
                            ('POST','trade/leverage'),('DELETE','trade/order')]:
            response=io.BytesIO(json.dumps({'code':0,'data':[] if method == 'GET' else {}}).encode())
            with patch('research.trader_review.bingx_execution.urlopen',return_value=response) as request:
                x._request(method,path,symbol='HYPE-USDT')
                self.assertEqual(urlsplit(request.call_args.args[0].full_url).hostname,'open-api-vst.bingx.com')
        with self.assertRaises(ValueError):self.make(environment='live')

    def test_exchange_balance_is_actual_vst_not_allocated_budget(self):
        x=self.make()
        x._request=lambda *a,**kw:[{'asset':'VST','equity':'100000'}]
        self.assertEqual(x.equity(),D('100000'))
        self.assertEqual(x.contract_capital(),D('300'))

    def test_underwater_source_is_scaled_down_to_allocated_margin(self):
        x=self.make()
        x.equity=lambda:D('100000')
        x._request=Mock(return_value=[])
        account={'marginSummary':{'accountValue':'1648','totalMarginUsed':'1860'}}
        ratio=x.copy_ratio(account,D('300'))
        self.assertEqual((ratio*D('1860')).quantize(D('.000001')),D('297'))
        self.assertLess(ratio,D('300')/D('1648'))

    def test_new_peer_uses_remaining_shared_budget_and_counts_isolated_collateral_without_pnl(self):
        x = self.make()
        x.equity = Mock(return_value=D('489.8475'))
        x._request = Mock(return_value=[{'positionAmt':'1','initialMargin':'200'}])
        account = {'marginSummary':{'accountValue':'1000','totalMarginUsed':'800'},
                   'assetPositions':[{'position':{'marginUsed':'800','unrealizedPnl':'-400',
                                                  'leverage':{'type':'isolated'}}}]}
        self.assertEqual(x.copy_ratio(account,D(300))*D(1200),D(99))

    def test_demo_copies_absence_of_stop_without_inventing_one(self):
        a,o,r=fixture();o=[]
        contract=compile_contract(a,o,'BTC',300,r,observed_ms=1000,now_ms=1000,require_protection=False)
        self.assertFalse(contract.exits)
        self.assertEqual(self.make().entry_brackets(contract),{})
        with self.assertRaisesRegex(CopyBlocked,'no_stop_loss'):
            compile_contract(a,o,'BTC',300,r,observed_ms=1000,now_ms=1000)

    def test_exit_size_never_exceeds_position_after_entry_rounding(self):
        account, orders, rules = fixture()
        take = {**orders[1], 'orderType': 'Limit', 'isTrigger': False, 'isPositionTpsl': False,
                'sz': '10', 'tif': 'Gtc'}
        contract = compile_contract(account, [take], 'BTC', 300, rules, observed_ms=1000, now_ms=1000,
                                    ratio=D('.3'), target_quantity=D('2.999'),
                                    require_protection=False, copy_executed_entries_only=True)
        self.assertEqual(D(contract.exits[0].quantity), D('2.999'))

    def test_immediate_exit_recovers_by_receipt_without_second_post(self):
        with tempfile.TemporaryDirectory() as root:
            path = root + '/vst.sqlite'
            x = BingXDemoExecution('key', 'secret', path, allocation=300, trading_enabled=True,
                                   source_client=None, source_address='test')
            symbol, epoch, oid = 'BTC-USDT', 'test-epoch', '2124038979964637184'
            params = dict(symbol=symbol, positionSide='SHORT', side='BUY', type='LIMIT',
                          quantity='0.2027', price='57920.0', timeInForce='GTC')
            order = dict(symbol=symbol, positionSide='SHORT', side='BUY', type='LIMIT',
                         origQty='0.2027', executedQty='0.2027', price='57920.0',
                         timeInForce='GTC', orderId=int(oid), status='FILLED')
            copy_db = sqlite3.connect(path)
            copier = HyperliquidBingXCopy(copy_db, x, 1)
            with copy_db:
                copy_db.execute('INSERT INTO copied_positions VALUES (?,?,?)', (epoch, '.1', '.2027'))
                copy_db.execute('INSERT INTO copy_contracts VALUES (?,?,?,?)', (epoch, symbol, '.1', '{}'))
            x.verify_account_identity = lambda: None
            x._positions = lambda _: []
            with sqlite3.connect(path) as db, patch.object(x, '_request', return_value={'order': order}) as req:
                x._orders = lambda _: (_ for _ in ()).throw(TimeoutError())
                with self.assertRaises(TimeoutError):
                    x._dispatch_exit(db, epoch, dict(action='create', source_id='1', parameters=params), symbol)
                self.assertEqual(db.execute('SELECT order_id FROM copy_exit_receipts').fetchone(), (oid,))
                x._orders = lambda _: []
                x.synchronize_exits(copier.db)
                self.assertEqual(db.execute('SELECT count(*) FROM copied_positions').fetchone(), (0,))
                self.assertEqual(db.execute('SELECT executed_qty FROM copy_exit_fills').fetchone(), ('0.2027',))
                self.assertEqual(db.execute('SELECT count(*) FROM copy_exit_dispatch WHERE result IS NULL').fetchone(), (0,))
                self.assertEqual([call.args[0] for call in req.call_args_list], ['POST', 'GET', 'GET'])
            copy_db.close()

    def test_partial_limit_exit_is_preserved_in_demo(self):
        a,o,r=fixture();o=[{**o[1],'orderType':'Limit','isTrigger':False,
                           'isPositionTpsl':False,'sz':'5','tif':'Gtc'}]
        contract=compile_contract(a,o,'BTC',300,r,observed_ms=1000,now_ms=1000,require_protection=False)
        self.assertEqual(contract.exits[0].kind,'LIMIT')
        self.assertEqual(D(contract.exits[0].quantity),D('1.5'))
        self.assertEqual(self.make().entry_brackets(contract),{})

    def test_demo_account_mismatch_still_blocks_before_any_order(self):
        x=self.make(trading_enabled=True)
        x._request=lambda *a,**kw:{'uid':'456'}
        with self.assertRaisesRegex(CopyBlocked,'account_uid_mismatch'):
            x.submit('x','BTC-USDT','BUY',D('.01'))

    def test_vst_replacement_requires_both_success_and_matching_open_orders(self):
        a, o, r = fixture()
        contract = compile_contract(a, o, 'BTC', 300, r, observed_ms=1000, now_ms=1000)
        params = contract.exits[0].bingx('BTC-USDT', hedge=True)
        old_id, new_id = '2123992837242052608', '2123992888198651904'
        order = {**params, 'orderId': int(new_id), 'origQty': params['quantity']}
        reply = dict(cancelResult='true', replaceResult='true',
                     cancelResponse={'cancelOrderId': int(old_id)},
                     newOrderResponse={'orderId': int(new_id)})
        cases = [
            ('verified', reply, [order], None),
            ('rejected', {**reply, 'replaceResult': 'false'}, [order], 'cancel/replace failed'),
            ('wrong old ID', {**reply, 'cancelResponse': {'cancelOrderId': 1}}, [order], 'unverified order identities'),
            ('old still open', reply, [order, {'orderId': old_id}], 'Old protection still open'),
            ('wrong size', reply, [{**order, 'origQty': '.5'}], 'replacement unconfirmed'),
        ]
        for label, result, orders, error in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as root:
                path = root + '/vst.sqlite'
                x = BingXDemoExecution('key', 'secret', path, allocation=300, trading_enabled=True,
                                       source_client=None, source_address='test')
                x._request = lambda *a, **kw: result
                x._orders = lambda _: orders
                change = dict(action='replace', source_id='100', order_id=old_id, parameters=params)
                with sqlite3.connect(path) as db:
                    db.execute('INSERT INTO copy_exit_orders VALUES (?,?,?,?)',
                               ('epoch', '100', old_id, json.dumps(params)))
                    if error:
                        with self.assertRaisesRegex(ReconciliationRequired, error):
                            x._dispatch_exit(db, 'epoch', change, 'BTC-USDT')
                    else:
                        x._dispatch_exit(db, 'epoch', change, 'BTC-USDT')
                    saved_id = db.execute('SELECT order_id FROM copy_exit_orders').fetchone()[0]
                    pending = db.execute('SELECT count(*) FROM copy_exit_dispatch WHERE result IS NULL').fetchone()[0]
                    self.assertEqual((saved_id, pending), (old_id, 1) if error else (new_id, 0))

    def test_partial_limit_entry_copies_only_executed_quantity_with_exits(self):
        a,o,r=fixture()
        pending=dict(coin='BTC',oid=500,side='B',sz='20',limitPx='100',
                     reduceOnly=False,isTrigger=False,orderType='Limit',tif='Gtc')
        contract=compile_contract(a,o+[pending],'BTC',300,r,observed_ms=1000,now_ms=1000,
            ratio=D('.3'),target_quantity=D('.105'),copy_executed_entries_only=True)
        self.assertEqual(D(contract.target_quantity),D('.105'))
        self.assertEqual([e.source_id for e in contract.exits],['100','101'])
        # Remaining entry changes do not replace exits or trigger extra entry.
        changed=compile_contract(a,o+[{**pending,'sz':'19'}],'BTC',300,r,
            observed_ms=1000,now_ms=1000,ratio=D('.3'),target_quantity=D('.105'),
            copy_executed_entries_only=True)
        self.assertEqual(contract.fingerprint(),changed.fingerprint())
        with self.assertRaisesRegex(CopyBlocked,'pending_source_entry'):
            compile_contract(a,o+[pending],'BTC',300,r,observed_ms=1000,now_ms=1000)

    def test_unknown_or_trigger_pending_order_remains_blocked(self):
        a,o,r=fixture()
        pending=dict(coin='BTC',oid=500,side='B',sz='20',limitPx='100',
                     reduceOnly=False,isTrigger=False,orderType='Limit',tif='Gtc')
        for change in (dict(side='unknown'),dict(orderType='Stop Market'),dict(isTrigger=True)):
            with self.subTest(change=change),self.assertRaisesRegex(CopyBlocked,'pending_source_entry'):
                compile_contract(a,o+[{**pending,**change}],'BTC',300,r,
                    observed_ms=1000,now_ms=1000,copy_executed_entries_only=True)

    def test_replay_two_partial_fills_never_copies_unfilled_remainder(self):
        a,o,r=fixture(); seen=[]
        pending=dict(coin='BTC',oid=500,side='B',sz='20',limitPx='100',
                     reduceOnly=False,isTrigger=False,orderType='Limit',tif='Gtc')
        class Execution(FakeExecution):
            strict_sizing=True
            def submit(self,signal,symbol,side,quantity,**kw):
                c=compile_contract(a,o+[pending],'BTC',300,r,observed_ms=1000,now_ms=1000,
                    ratio=D('.3'),target_quantity=quantity,copy_executed_entries_only=True)
                seen.append(c)
                return super().submit(signal,symbol,side,quantity,**kw)
        db=sqlite3.connect(':memory:');db.execute('create table meta(key text primary key,value text)')
        x=Execution(); copier=HyperliquidBingXCopy(db,x,1)
        event=dict(positionId='new-epoch',symbol='BTCUSDT',action='OPEN',side='BUY',
                   updatedAt=time.time_ns()//1000000,price=100)
        market=tuple(map(D,('100','.001','.001','2')))
        copier.apply(dict(event,orderId='first',quantity='.35'),D('0'),D('.3'),market)
        copier.apply(dict(event,orderId='second',quantity='.25'),D('.35'),D('.3'),market)
        self.assertEqual([r[2] for r in x.orders],[D('.105'),D('.075')])
        self.assertEqual(D(db.execute('select quantity from copied_positions').fetchone()[0]),D('.180'))
        self.assertEqual(len(seen),2)
        db.close()

    def test_demo_add_resizes_owned_exit_instead_of_creating_duplicate(self):
        with tempfile.TemporaryDirectory() as root:
            path=root+'/demo.sqlite'
            x=BingXDemoExecution('key','secret',path,allocation=D('300'),trading_enabled=True,
                source_client=None,source_address='test',expected_uid='123')
            a,o,r=fixture();o=[{**o[1],'orderType':'Limit','isTrigger':False,
                'isPositionTpsl':False,'sz':'5','tif':'Gtc'}]
            c=compile_contract(a,o,'BTC',300,r,observed_ms=1000,now_ms=1000,require_protection=False)
            prior={**c.exits[0].bingx(c.symbol),'quantity':'1.2'}
            with sqlite3.connect(path) as db:
                db.execute('insert into copy_exit_orders values (?,?,?,?)',('epoch','101','old',json.dumps(prior)))
                payload={**asdict(c),'entry_brackets_attached':False}
                db.execute('insert into copy_entry_children values (?,?,?,?,?,?,0)',
                    ('add','epoch',c.symbol,'.3',json.dumps(['old']),json.dumps(payload)))
            x.order=lambda *a:{'status':'FILLED','executedQty':'.3'}
            x._orders=lambda *a:[{'orderId':'old'}]
            x.hedge_mode=lambda:False
            changes=[];x._dispatch_exit=lambda db,epoch,change,symbol:changes.append(change)
            x.adopt_entry_children('add')
            self.assertEqual(len(changes),1)
            self.assertEqual(changes[0]['action'],'replace')
            self.assertEqual(changes[0]['order_id'],'old')
            self.assertEqual(D(changes[0]['parameters']['quantity']),D('1.5'))

    def test_fill_batch_is_immutable_after_restart_and_never_crosses_source_orders(self):
        db=sqlite3.connect(':memory:');db.execute('create table copy_plans(id text)')
        def row(i,before,qty,oid=42):
            e=dict(orderId='fill'+str(i),positionId='epoch',symbol='ZECUSDT',side='BUY',
                   action='OPEN',quantity=str(qty),price='748.5',updatedAt=1000)
            return (i,json.dumps(e),json.dumps(dict(oid=oid,startPosition=str(before))))
        rows=[row(1,0,'.35'),row(2,'.35','.05')]
        first=batch_executed_entries(db,rows)
        self.assertEqual(len(first),1)
        self.assertEqual(D(json.loads(first[0][1])['quantity']),D('.40'))
        extended=batch_executed_entries(db,rows+[row(3,'.4','3.27')])
        self.assertEqual(extended[0],first[0])
        self.assertEqual(len(extended),2)
        other=sqlite3.connect(':memory:');other.execute('create table copy_plans(id text)')
        self.assertEqual(len(batch_executed_entries(other,[row(1,0,'.35'),row(2,'.35','.05',43)])),2)
        db.close();other.close()

    def test_already_planned_partial_fill_is_not_rebatched(self):
        db=sqlite3.connect(':memory:');db.execute('create table copy_plans(id text)')
        db.execute('insert into copy_plans values (?)',('first',));db.commit()
        base=dict(positionId='epoch',side='BUY',action='OPEN',quantity='.35',price='748.5',updatedAt=1000)
        rows=[(1,json.dumps(dict(base,orderId='first')),json.dumps(dict(oid=42,startPosition='0'))),
              (2,json.dumps(dict(base,orderId='second')),json.dumps(dict(oid=42,startPosition='.35')))]
        self.assertEqual(batch_executed_entries(db,rows),rows)
        db.close()

    def test_live_batch_keeps_cross_trader_timestamp_order(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('create table copy_plans(id text)')
            def row(i, stamp, start, qty):
                event = dict(orderId=str(i), positionId='short', side='SELL', action='OPEN',
                             quantity=qty, price='61715', updatedAt=stamp)
                return i, json.dumps(event), json.dumps(dict(oid=42, startPosition=start))

            rows = [row(1, 1000, '.01707', '.13866'), row(2, 1000, '-.13866', '.00672'),
                    row(3, 1001, '-.14538', '.01')]
            first, later = batch_executed_entries(db, rows, same_timestamp=True)
            self.assertEqual((first[0], D(json.loads(first[1])['quantity'])), (2, D('.14538')))
            self.assertEqual(later, rows[2])

    def test_only_demo_exact_simultaneous_full_closes_are_grouped(self):
        def part(i, before, qty, *, stamp=1000, oid=42, raw_qty=None, epoch='btc'):
            event = dict(orderId='fill'+str(i),positionId=epoch,symbol='BTCUSDT',side='BUY',
                         action='CLOSE',quantity=qty,price='47850',updatedAt=stamp)
            fill = dict(oid=oid,startPosition=before,coin='BTC',side='B',sz=raw_qty or qty,time=stamp)
            return i,json.dumps(event),json.dumps(fill)
        first = part(1,'-5','2')
        last = part(2,'-3','3')
        rows = [first,last]
        with sqlite3.connect(':memory:') as db:
            db.execute('create table copy_plans(id text)')
            self.assertEqual(batch_executed_entries(db,rows),rows)
            for other in (part(2,'-3','1'),             # still open
                          part(2,'-3','3',stamp=1001),  # different time
                          part(2,'-3','3',oid=43),      # different order
                          part(2,'-2','2'),             # discontinuous chain
                          part(2,'-3','3',raw_qty='4'), # reversal
                          part(2,'-3','3',epoch='other')):
                self.assertEqual(batch_executed_entries(db,[first,other],demo_full_closes=True),
                                 [first,other])
            db.execute('insert into copy_plans values (?)',('fill2',));db.commit()
            self.assertEqual(batch_executed_entries(db,rows,demo_full_closes=True),rows)
            db.execute('delete from copy_plans');db.commit()
            (merged,) = batch_executed_entries(db,rows,demo_full_closes=True)
            self.assertEqual((merged[0],json.loads(merged[1])['quantity']), (2,'5'))
            self.assertEqual(batch_executed_entries(db,rows,demo_full_closes=True),[merged])


if __name__=='__main__':unittest.main()
