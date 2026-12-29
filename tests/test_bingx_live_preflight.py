import copy
import tempfile
import unittest
from decimal import Decimal as D
from pathlib import Path
from unittest.mock import Mock, patch

from research.trader_review.bingx_demo_worker import BingXDemoExecution
from research.trader_review.bingx_live_preflight import BingXLiveParityExecution, snapshot_live_preflight
from research.trader_review.bingx_execution import BingXExecution
from research.trader_review.full_copy_contract import CopyBlocked
from tests.test_full_copy_contract import fixture

class LiveParityPreflightTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        self.live = BingXLiveParityExecution('key', 'secret', Path(self.root.name)/'live.sqlite',
            source_client=None, source_address='source', expected_uid='123')
        self.demo = BingXDemoExecution('key', 'secret', Path(self.root.name)/'demo.sqlite',
            allocation=None, source_client=None, source_address='source', expected_uid='123')

    def test_real_transport_is_read_only_even_if_flag_changes(self):
        self.assertEqual(self.live.api_origin, 'https://open-api.bingx.com')
        self.assertEqual(self.demo.api_origin, 'https://open-api-vst.bingx.com')
        self.live.trading_enabled = True
        with patch.object(BingXExecution, '_request') as transport:
            for method in ('POST', 'DELETE', 'PUT', 'PATCH'):
                with self.assertRaisesRegex(CopyBlocked, 'read_only'):
                    self.live._request(method, 'trade/order')
            transport.assert_not_called()
        with self.assertRaisesRegex(CopyBlocked, 'read_only'):
            BingXLiveParityExecution('key','secret',Path(self.root.name)/'unsafe.sqlite',
                source_client=None, source_address='source', trading_enabled=True)

    def test_shared_ratio_caps_source_collateral_and_preserves_fee_reserve(self):
        account = dict(marginSummary=dict(accountValue='1000',totalMarginUsed='800'),
                       assetPositions=[dict(position=dict(marginUsed='800',unrealizedPnl='-400',
                       leverage=dict(type='isolated')))])
        for adapter in (self.live, self.demo):
            adapter.equity = Mock(return_value=D('621.0149'))
            adapter._request = Mock(return_value=[dict(positionAmt='1',initialMargin='617.8636')])
        self.assertEqual(self.live.copy_ratio(account,D('621.0149')), self.demo.copy_ratio(account,D('621.0149')))
        self.assertEqual(self.live.copy_ratio(account,D('621.0149'))*D(1200), D('3.119787'))

    def test_actual_contract_compiler_uses_same_isolated_and_native_tp_policy(self):
        account, orders, rules = fixture()
        account['assetPositions'][0]['position'].update(entryPx='100',marginUsed='565',
            unrealizedPnl='15',leverage=dict(type='isolated',value=2,rawUsd='-450'))
        orders[1].update(orderType='Take Profit Limit',tif=None,limitPx='109')
        contracts=[]
        for adapter in (self.live,self.demo):
            adapter.equity=Mock(return_value=D(300))
            adapter._rules=Mock(return_value=rules)
            adapter.isolated_accounting=Mock(return_value=None)
            with patch('research.trader_review.strict_bingx_copy.source_snapshot',
                       return_value=(copy.deepcopy(account),copy.deepcopy(orders),1000)), \
                 patch('research.trader_review.full_copy_contract.time.time_ns',return_value=1000000000):
                contracts.append(adapter._contract('BTC-USDT',D('.3'),D('3')))
                increased=adapter._contract('BTC-USDT',D('.3'),D('3.1'))
                self.assertEqual(D(increased.exits[1].quantity),D('3.1'))
        self.assertEqual(contracts[0],contracts[1])
        self.assertEqual(contracts[0].exits[1].time_in_force,'GTC')
        self.assertTrue(contracts[0].isolated_collateral_adjusted)

    def test_actual_btc_fok_boundary_matches_demo(self):
        rules=dict(price_tick='0.1')
        expected=dict(type='LIMIT',timeInForce='FOK',price='48171.5')
        self.assertEqual(self.demo.entry_price_parameters('SELL', D('48268'),rules),expected)
        self.assertEqual(self.live.entry_price_parameters('SELL', D('48268'),rules),expected)

    def test_live_history_accepts_documented_list_but_rejects_conflict(self):
        rows=[dict(positionId='123')]
        with patch.object(BingXExecution,'_request',return_value={'total':1,'list':rows}):
            self.assertEqual(self.live._margin_history_page()['records'],rows)
        with patch.object(BingXExecution,'_request',return_value={'total':1,'list':rows,'records':[]}):
            self.assertIsNone(self.live._margin_history_page())

    def test_preflight_signed_reads_and_sources_never_copy_current_positions(self):
        account, orders, _=fixture()
        account['marginSummary']['totalMarginUsed']='500'
        self.live.verify_account_identity=Mock()
        self.live.equity=Mock(return_value=D(300))
        self.live._orders=Mock(return_value=[])
        self.live.hedge_mode=Mock(return_value=False)
        self.live._request=Mock(return_value=[])
        with patch('research.trader_review.bingx_live_preflight.source_snapshot',
                   return_value=(account,orders,1000)):
            report=snapshot_live_preflight([self.live])
        self.live.verify_account_identity.assert_called_once()
        self.assertTrue(report['account_uid_verified'])
        self.assertFalse(report['real_orders_enabled'])
        self.assertFalse(report['execution_parity_proven'])
        self.assertEqual(report['sources'][0]['source_positions'],1)
        self.assertTrue(all(call.args[0]=='GET' for call in self.live._request.call_args_list))

if __name__=='__main__':
    unittest.main()
