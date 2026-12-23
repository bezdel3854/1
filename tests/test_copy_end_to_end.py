"""Whole worker/SQLite/signed HTTP replay against an independent local exchange.

No production endpoint or credential is used. Only network routing is replaced;
normalization, batching, sizing, contracts, dispatch and recovery are real code.
"""
import copy
import hashlib
import hmac
import json
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
import urllib.request
from decimal import Decimal as D, ROUND_DOWN
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qsl, urlsplit

from research.trader_review.bingx_copy_worker import cycle_sources
from research.trader_review.bingx_demo_worker import BingXDemoExecution
from research.trader_review.bingx_execution import HyperliquidBingXCopy
from research.trader_review.finmonster_feed import Observer
from research.trader_review.hyperliquid_feed import FillObserver, PublicInfo


class ExchangeModel:
    def __init__(self):
        self.wallets = {}
        self.positions, self.orders, self.settings, self.collateral = {}, {}, {}, {}
        self.calls, self.failures = [], []
        self.next_id = 1000
        self.zero_next = self.drop_next = False
        self.source_reads = 0
        self.grow_at_read = None
        self.source_order_reads, self.order_changes = {}, {}
        self.fail_source_once = False
        self.uid = '39793606'
        self.drop_margin_once = False
        self.unapplied_margin_once = False
        self.margin_refusal_code = None
        self.break_refusal_readback = False
        self.break_position_read_once = False
        self.empty_margin_ack_once = False
        self.apply_empty_margin_ack = False
        self.history_only_margin_ack = False
        self.margin_history = []
        self.equity = '489.8475'
        self.execution_price = D('100')

    def source(self, address):
        return self.wallets.setdefault(address, dict(fills=[], positions={}, exits=[], isolated={}, position_overrides={}))

    def fill(self, address, coin, side, quantity, *, price='100', oid=None, stamp=None):
        w = self.source(address)
        prior = w['positions'].get(coin, D(0))
        q = D(quantity)
        stamp = stamp or time.time_ns()//1000000
        f = dict(coin=coin, side=side, sz=str(q), px=price, time=stamp,
                 tid=len(w['fills'])+1, oid=oid or len(w['fills'])+1, startPosition=str(prior))
        w['fills'].append(f)
        w['positions'][coin] = prior + (q if side == 'B' else -q)
        return f

    def position_rows(self):
        rows = []
        for symbol, qty in self.positions.items():
            if not qty:
                continue
            lev, margin = self.settings.get(symbol, (2, 'CROSSED'))
            rows.append(dict(symbol=symbol, positionId='12345', positionAmt=str(qty),
                availableAmt=str(abs(qty)), positionSide='LONG' if qty > 0 else 'SHORT',
                markPrice='100', leverage=lev, isolated=margin=='ISOLATED',
                avgPrice=str(self.execution_price),
                initialMargin=str(self.collateral.get(symbol,abs(qty)*self.execution_price/D(lev)))))
        return rows

    def new_order(self, p, *, execution=False):
        self.next_id += 1
        row = dict(p, orderId=str(self.next_id), origQty=p['quantity'], executedQty='0', status='NEW')
        if execution:
            qty = D(p['quantity'])
            zero = ((self.zero_next or (p.get('timeInForce')=='FOK' and
                    (D(p['price']) < 100 if p['side']=='BUY' else D(p['price']) > 100)))
                    and p.get('reduceOnly') != 'true')
            self.zero_next = False
            row.update(status='CANCELLED' if zero else 'FILLED', executedQty='0' if zero else str(qty), avgPrice=str(self.execution_price))
            if not zero:
                symbol = p['symbol']
                before = self.positions.get(symbol,D(0))
                self.positions[symbol] = before + (qty if p['side']=='BUY' else -qty)
                if symbol in self.collateral:
                    self.collateral[symbol] = (self.collateral[symbol]*abs(self.positions[symbol])/abs(before)
                                               if before and p.get('reduceOnly')=='true'
                                               else self.collateral[symbol]+qty*self.execution_price/D(self.settings[symbol][0]))
                for key in ('stopLoss', 'takeProfit'):
                    if key in p:
                        child = json.loads(p[key])
                        self.new_order(dict(symbol=p['symbol'], side='SELL' if p['side']=='BUY' else 'BUY',
                            positionSide=p['positionSide'], quantity=p['quantity'], reduceOnly='true', **child))
        self.orders[row['orderId']] = row
        return row

    def request(self, method, path, p, body):
        self.calls.append((method, path, copy.deepcopy(p)))
        if path == '/info':
            w = self.source(body['user'])
            if body['type'] == 'userFillsByTime':
                return [f for f in w['fills'] if body['startTime'] <= f['time'] <= body['endTime']]
            if body['type'] == 'frontendOpenOrders':
                address = body['user']
                count = self.source_order_reads.get(address, 0) + 1
                self.source_order_reads[address] = count
                change = self.order_changes.get((address, count))
                if change is not None:
                    w['exits'] = copy.deepcopy(change)
                return w['exits']
            if body['type'] == 'clearinghouseState':
                self.source_reads += 1
                if self.source_reads == self.grow_at_read:
                    self.fill(body['user'],'BTC','B','1')
                positions=[]
                for c,q in w['positions'].items():
                    if not q: continue
                    lev=dict(type='cross',value=2)
                    margin=abs(q)*50
                    if c in w['isolated']:
                        margin=D(w['isolated'][c]);lev=dict(type='isolated',value=1,rawUsd=str(margin-q*100))
                    pos=dict(coin=c,szi=str(q),marginUsed=str(margin),
                        entryPx='100',unrealizedPnl='0',leverage=lev)
                    pos.update(w['position_overrides'].get(c, {}))
                    positions.append(dict(position=pos))
                return dict(marginSummary=dict(accountValue='1000', totalMarginUsed='500'),assetPositions=positions)
            raise AssertionError(body)
        path = path.split('/', 4)[-1]
        symbol = p.get('symbol')
        lev, margin = self.settings.get(symbol, (20, 'ISOLATED'))
        if path == 'uid': return dict(uid=self.uid)
        if path == 'user/balance': return [dict(asset='VST', equity=self.equity)]
        if path == 'user/positions':
            if self.break_position_read_once:
                self.break_position_read_once = False
                return dict(unexpected=True)
            return [r for r in self.position_rows() if not symbol or r['symbol']==symbol]
        if path == 'quote/contracts':
            return [dict(symbol=symbol, quantityPrecision=3, pricePrecision=1, tradeMinQuantity='.001', tradeMinUSDT='2')]
        if path == 'quote/price': return dict(symbol=symbol, price='100')
        if path == 'quote/premiumIndex': return dict(symbol=symbol, markPrice='100')
        if path == 'positionSide/dual': return dict(dualSidePosition=False)
        if path == 'trade/leverage':
            if method == 'POST': self.settings[symbol] = (int(p['leverage']), margin)
            lev = self.settings.get(symbol, (lev, margin))[0]
            return dict(longLeverage=lev, shortLeverage=lev, maxLongLeverage=100, maxShortLeverage=100)
        if path == 'trade/marginType':
            if method == 'POST': self.settings[symbol] = (lev, p['marginType'])
            return dict(marginType=self.settings.get(symbol, (lev, margin))[1])
        if path == 'trade/openOrders':
            return dict(orders=[r for r in self.orders.values() if r['status']=='NEW' and (not symbol or r['symbol']==symbol)])
        if path == 'positionMargin/history':
            assert method == 'GET' and p['positionId'] == '12345'
            records=[r for r in self.margin_history if r['symbol']==symbol and
                     int(p['startTime'])<=r['time']<=int(p['endTime'])]
            return dict(total=len(records),records=records)
        if path == 'trade/positionMargin':
            assert p['positionId'] == '12345' and 'positionSide' not in p
            if self.margin_refusal_code is not None:
                if self.break_refusal_readback:
                    self.break_position_read_once = True
                return {}
            if self.empty_margin_ack_once and self.history_only_margin_ack:
                before = self.collateral.get(symbol,abs(self.positions[symbol])*100/D(self.settings[symbol][0]))
                delta=D(p['amount'])
                assert p['type']=='1'
                self.margin_history.append(dict(symbol=symbol,positionId=p['positionId'],
                    time=int(p['timestamp'])//1000*1000,changeReason='ManualMarginAddition',
                    marginChange=str(delta),marginAfterChange=str(before+delta)))
                # VST initialMargin remains the opening value; independent history is authoritative.
                return {}
            if self.empty_margin_ack_once and not self.apply_empty_margin_ack:
                return {}
            if self.unapplied_margin_once:
                self.unapplied_margin_once=False
                return dict(success=False)
            before = self.collateral.get(symbol,abs(self.positions[symbol])*100/D(self.settings[symbol][0]))
            self.collateral[symbol]=before+(D(p['amount']) if p['type']=='1' else -D(p['amount']))
            if self.drop_margin_once:
                self.drop_margin_once=False
                return None
            return dict(success=True)
        if path == 'trade/cancelReplace':
            self.orders[p['cancelOrderId']]['status'] = 'CANCELLED'
            new = self.new_order({k:v for k,v in p.items() if k not in ('cancelOrderId','cancelReplaceMode')})
            return dict(cancelResult='SUCCESS', newOrderResult='SUCCESS', newOrderId=new['orderId'])
        if path == 'trade/order':
            if method == 'POST':
                cid = p.get('clientOrderId')
                if cid and any(o.get('clientOrderId')==cid for o in self.orders.values()):
                    raise AssertionError('duplicate order POST')
                row = self.new_order(p, execution=p['type']=='MARKET' or p.get('timeInForce')=='FOK')
                if self.drop_next:
                    self.drop_next=False
                    return None
                return dict(order=row)
            row = next(o for o in self.orders.values() if (o['orderId']==p.get('orderId')
                       or (p.get('clientOrderId') and o.get('clientOrderId')==p['clientOrderId'])))
            if method == 'DELETE': row['status']='CANCELLED'
            return dict(order=row)
        raise AssertionError((method,path,p))


class WorkerHTTPTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.model = model = ExchangeModel()
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args): pass
            def do_GET(self): self.respond()
            def do_POST(self): self.respond()
            def do_DELETE(self): self.respond()
            def respond(self):
                try:
                    url = urlsplit(self.path)
                    p = dict(parse_qsl(url.query))
                    body = json.loads(self.rfile.read(int(self.headers['Content-Length']))) if int(self.headers.get('Content-Length',0)) else {}
                    if url.path != '/info':
                        signature = p.pop('signature')
                        canonical = '&'.join(f'{k}={v}' for k,v in sorted(p.items()))
                        assert signature == hmac.new(b'test-secret', canonical.encode(), hashlib.sha256).hexdigest()
                        assert self.headers['X-BX-APIKEY']=='test-key'
                    data = model.request(self.command,url.path,p,body)
                    if data is None:
                        self.connection.shutdown(socket.SHUT_RDWR)
                        self.connection.close()
                        return
                    if url.path.endswith('/trade/positionMargin') and model.margin_refusal_code is not None:
                        response = dict(code=model.margin_refusal_code, msg='Insufficient adjustable margin')
                    elif url.path.endswith('/trade/positionMargin') and model.empty_margin_ack_once:
                        model.empty_margin_ack_once = False
                        response = dict(code=0)
                    else:
                        response = data if url.path=='/info' else dict(code=0,data=data)
                    raw = json.dumps(response).encode()
                    self.send_response(200);self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
                except Exception as e:
                    model.failures.append(repr(e))
                    self.send_error(500)
        self.server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
        self.thread = threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()
        original = urllib.request.urlopen
        def route(req, **kw):
            url = urlsplit(req.full_url)
            assert url.hostname in ('api.hyperliquid.xyz','open-api-vst.bingx.com'), url.hostname
            if url.hostname == 'api.hyperliquid.xyz' and model.fail_source_once:
                body=json.loads(req.data)
                if body.get('type')=='userFillsByTime':
                    model.fail_source_once=False
                    raise OSError('injected source outage')
            local = urllib.request.Request(f'http://127.0.0.1:{self.server.server_port}'+url.path+('?' + url.query if url.query else ''),
                data=req.data,headers=dict(req.header_items()),method=req.method)
            return original(local,**kw)
        self.patches = [patch('urllib.request.urlopen',route),patch('research.trader_review.bingx_execution.urlopen',route)]
        for p in self.patches:p.start()
        self.addresses = ['0x'+'1'*40,'0x'+'2'*40]
        self.paths = [Path(self.tmp.name)/f'{i}.sqlite' for i in range(2)]
        self.observers = [Observer(str(p),a,'HTTP integration') for p,a in zip(self.paths,self.addresses)]
        self.restart()
        self.cycle()  # Fresh baseline: no historical execution may become an entry.

    def restart(self, allocation=300):
        self.workers=[]
        for i,(p,a,o) in enumerate(zip(self.paths,self.addresses,self.observers)):
            x=BingXDemoExecution('test-key','test-secret',str(p),allocation=allocation,trading_enabled=True,
                source_client=PublicInfo(),source_address=a,expected_uid='39793606')
            x.peer_journals=[q for q in self.paths if q!=p]
            self.workers.append((FillObserver(o.db,a),HyperliquidBingXCopy(o.db,x,1),x))

    def cycle(self):
        cycle_sources(self.workers,min_equity=D(10),allowed_symbols=None)
        self.assertEqual(self.model.failures,[])

    def tearDown(self):
        for p in self.patches:p.stop()
        for o in self.observers:o.db.close()
        self.server.shutdown();self.server.server_close();self.thread.join()
        self.tmp.cleanup()

    def add(self, coin, side, q, *, source=0, **kwargs):
        return self.model.fill(self.addresses[source],coin,side,q,**kwargs)

    def entries(self):
        return [r for r in self.model.orders.values() if r.get('timeInForce')=='FOK']

    def test_third_source_full_vst_sizes_from_latest_shared_equity(self):
        self.addresses.append('0x'+'3'*40)
        path = Path(self.tmp.name)/'2.sqlite'
        self.paths.append(path)
        self.observers.append(Observer(str(path),self.addresses[-1],'HTTP integration'))
        self.restart(allocation=None)
        self.cycle()
        self.assertEqual(self.entries(), [])
        self.model.equity = '600'
        self.add('BTC','B','10',source=2)
        self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'], D('5.940'))
        self.model.equity = '650'
        self.add('ETH','B','10',source=0)
        self.cycle()
        # BTC used 297 margin. Peer gets 99% of only 353 remaining.
        self.assertEqual(self.model.positions['ETH-USDT'], D('3.494'))
        self.assertEqual(len(self.entries()), 2)
        self.assertEqual(self.workers[2][2].contract_capital(), D('650'))

    def test_raw_fill_to_exchange_add_partial_full_exit_and_restart(self):
        self.add('BTC','B','10')
        self.cycle()
        initial = self.model.positions['BTC-USDT']
        self.assertGreater(initial,0)
        self.restart();self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.add('BTC','B','5')
        self.cycle()
        total = self.model.positions['BTC-USDT']
        self.assertGreater(total,initial)
        self.add('BTC','A','7.5')
        self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],(total/2).quantize(D('.001'),rounding=ROUND_DOWN))
        self.restart();self.add('BTC','A','7.5');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copied_positions').fetchone()[0],0)
        self.assertEqual(len(self.entries()),2)

    def test_demo_add_runs_independent_settings_reads_in_parallel(self):
        self.add('BTC', 'B', '10')
        self.cycle()
        initial = self.model.positions['BTC-USDT']
        self.add('BTC', 'B', '5')
        execution = self.workers[0][2]
        request = execution._request
        main_thread = threading.get_ident()
        group = threading.Barrier(3)
        paths = ('trade/leverage', 'trade/marginType', 'positionSide/dual')
        reads = []

        def observed(method, path, **parameters):
            if threading.get_ident() != main_thread:
                self.assertEqual(method, 'GET')
                if path in paths:
                    reads.append(path)
                    group.wait(timeout=3)
            return request(method, path, **parameters)

        with patch.object(execution, '_request', side_effect=observed):
            self.cycle()
        self.assertCountEqual(reads, paths)
        self.assertGreater(self.model.positions['BTC-USDT'], initial)
        self.assertEqual(len(self.entries()), 2)

    def test_add_arriving_between_source_snapshot_reads_is_not_a_contract_amendment(self):
        self.add('BTC','B','10')
        self.model.grow_at_read=4
        self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.assertEqual(D(self.entries()[0]['quantity']),D('2.970'))
        self.cycle()
        self.assertEqual(len(self.entries()),2)
        self.assertEqual(self.model.positions['BTC-USDT'],D('3.267'))

    def source_short_take(self, price='90'):
        return dict(oid=100, coin='BTC', side='B', sz='0', isPositionTpsl=True,
            reduceOnly=True, isTrigger=True, orderType='Take Profit Market',
            triggerPx=price, limitPx=price, children=[], tif=None)

    def test_take_added_inside_source_snapshot_is_rechecked_before_one_demo_entry(self):
        address = self.addresses[0]
        next_read = self.model.source_order_reads.get(address, 0) + 1
        self.model.order_changes[(address, next_read+1)] = [self.source_short_take()]
        self.add('BTC', 'A', '10')
        self.cycle()
        self.assertEqual(len(self.entries()), 1)
        self.assertEqual(self.entries()[0]['price'], '99.8')
        protection = [o for o in self.model.orders.values() if o['status']=='NEW']
        self.assertEqual(len(protection), 1)
        take = protection[0]
        self.assertEqual((take['type'], D(str(take['stopPrice'])), take['reduceOnly']),
                         ('TAKE_PROFIT_MARKET', D(90), 'true'))
        self.restart(); self.cycle()
        self.assertEqual(len(self.entries()), 1)
        self.model.source(address)['exits'] = []
        self.add('BTC', 'B', '10'); self.cycle(); self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'], 0)
        self.assertFalse(any(o['status']=='NEW' for o in self.model.orders.values()))

    def test_source_take_that_keeps_changing_is_not_copied(self):
        address = self.addresses[0]
        next_read = self.model.source_order_reads.get(address, 0) + 1
        self.model.order_changes[(address, next_read+1)] = [self.source_short_take()]
        self.model.order_changes[(address, next_read+3)] = [self.source_short_take('89')]
        self.add('BTC', 'A', '10')
        self.cycle(); self.cycle()
        self.assertEqual(self.entries(), [])
        self.assertEqual(self.model.source_order_reads[address], next_read+3)
        self.assertEqual(self.observers[0].db.execute(
            'SELECT reason FROM copy_skips').fetchall(), [('source_changed_during_snapshot',)])

    def test_new_stable_take_after_target_settings_rebuilds_entry_only_once(self):
        address = self.addresses[0]
        next_read = self.model.source_order_reads.get(address, 0) + 1
        self.model.order_changes[(address, next_read+3)] = [self.source_short_take()]
        self.add('BTC', 'A', '10')
        self.cycle()
        self.assertEqual(len(self.entries()), 1)
        self.assertEqual((self.entries()[0]['price'], self.entries()[0]['timeInForce']), ('99.8', 'FOK'))
        protection = [o for o in self.model.orders.values() if o['status'] == 'NEW']
        self.assertEqual([(o['type'], D(str(o['stopPrice'])), o['reduceOnly']) for o in protection],
                         [('TAKE_PROFIT_MARKET', D(90), 'true')])
        self.assertEqual(self.observers[0].db.execute('SELECT reason FROM copy_skips').fetchall(), [])
        self.restart(); self.cycle()
        self.assertEqual(len(self.entries()), 1)

    def test_new_take_changing_again_during_final_refresh_still_blocks_entry(self):
        address = self.addresses[0]
        next_read = self.model.source_order_reads.get(address, 0) + 1
        self.model.order_changes[(address, next_read+3)] = [self.source_short_take()]
        self.model.order_changes[(address, next_read+6)] = [self.source_short_take('89')]
        self.add('BTC', 'A', '10')
        self.cycle()
        self.assertEqual(self.entries(), [])
        self.assertEqual(self.observers[0].db.execute(
            'SELECT reason FROM copy_skips').fetchall(), [('source_contract_changed_before_dispatch',)])

    def test_existing_take_amended_after_target_settings_still_blocks_entry(self):
        address = self.addresses[0]
        self.model.source(address)['exits'] = [self.source_short_take()]
        next_read = self.model.source_order_reads.get(address, 0) + 1
        self.model.order_changes[(address, next_read+3)] = [self.source_short_take('89')]
        self.add('BTC', 'A', '10')
        self.cycle()
        self.assertEqual(self.entries(), [])
        self.assertEqual(self.observers[0].db.execute(
            'SELECT reason FROM copy_skips').fetchall(), [('source_contract_changed_before_dispatch',)])

    def test_fragmented_same_order_out_of_order_trade_ids_produces_one_entry(self):
        stamp=time.time_ns()//1000000
        for q in ('2','3','5'):self.add('BTC','B',q,stamp=stamp,oid=99)
        rows=self.model.source(self.addresses[0])['fills']
        rows[0]['tid'],rows[1]['tid'],rows[2]['tid']=9,7,2
        rows.reverse()
        self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.assertEqual(self.model.positions['BTC-USDT'],D('2.970'))
        self.restart();self.cycle();self.assertEqual(len(self.entries()),1)

    def test_tiny_parts_across_milliseconds_and_polls_grow_only_unsent_batch(self):
        stamp=time.time_ns()//1000000
        self.add('BTC','B','.001',stamp=stamp,oid=99)
        self.add('BTC','B','.001',stamp=stamp+1,oid=99)
        time.sleep(.005)
        self.cycle()
        self.assertEqual(len(self.entries()),0)
        db=self.observers[0].db
        self.assertEqual(db.execute('SELECT count(*) FROM copy_skips').fetchone()[0],0)
        self.assertEqual(db.execute('SELECT count(*) FROM copy_buffered_entries').fetchone()[0],1)
        self.restart();self.add('BTC','B','9.998',oid=99);self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.assertEqual(self.model.positions['BTC-USDT'],D('2.970'))
        self.assertEqual(db.execute('SELECT count(*) FROM copy_buffered_entries').fetchone()[0],0)
        self.restart();self.cycle();self.assertEqual(len(self.entries()),1)

    def test_claimed_demo_batch_is_frozen_when_more_fills_arrive_before_recovery(self):
        stamp=time.time_ns()//1000000
        self.add('BTC','B','5',stamp=stamp,oid=99)
        self.add('BTC','B','5',stamp=stamp+1,oid=99)
        time.sleep(.005)
        self.model.drop_next=True;self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.assertEqual(D(self.entries()[0]['quantity']),D('2.970'))
        self.add('BTC','B','1',oid=99);self.restart();self.cycle();self.cycle()
        self.assertEqual(len(self.entries()),2)
        self.assertEqual(self.model.positions['BTC-USDT'],D('3.267'))

    def test_minimum_buffer_cannot_starve_other_position_close_or_advance_past_it(self):
        self.add('ETH','B','10');self.cycle()
        self.add('BTC','B','.001',oid=99)
        self.add('ETH','A','10');self.cycle()
        self.assertEqual(self.model.positions['ETH-USDT'],0)
        self.assertNotIn('BTC-USDT',self.model.positions)
        self.restart();self.add('BTC','B','9.999',oid=99);self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],D('2.970'))
        reductions=[o for o in self.model.orders.values() if o.get('reduceOnly')=='true']
        self.assertEqual(len(reductions),1)

    def test_tiny_add_before_partial_close_rebases_before_reduction_not_after_it(self):
        self.add('BTC','B','10');self.cycle()
        stamp=time.time_ns()//1000000
        self.add('BTC','B','.001',stamp=stamp,oid=99)
        self.add('BTC','A','5.0005',stamp=stamp+1,oid=100)
        time.sleep(.005);self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],D('1.485'))
        db=self.observers[0].db
        self.assertEqual(db.execute('SELECT reason FROM copy_skips').fetchone()[0],
                         'source_reduced_before_minimum')
        self.restart();self.add('BTC','A','5.0005');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)

    def test_minimum_buffer_expires_without_late_entry(self):
        self.add('BTC','B','.001');self.cycle()
        self.assertEqual(len(self.entries()),0)
        current=time.time_ns()
        with patch('research.trader_review.bingx_execution.time.time_ns',return_value=current+31000000000):
            self.restart();self.cycle()
        self.assertEqual(len(self.entries()),0)
        db=self.observers[0].db
        self.assertEqual(db.execute('SELECT reason FROM copy_skips').fetchone()[0],'stale_entry')
        self.assertEqual(db.execute('SELECT count(*) FROM copy_buffered_entries').fetchone()[0],0)

    def test_tiny_closed_epoch_is_not_reopened_or_allowed_to_block_next_epoch(self):
        stamp=time.time_ns()//1000000
        self.add('BTC','B','.001',oid=99,stamp=stamp)
        self.add('BTC','A','.001',oid=100,stamp=stamp+1)
        self.add('BTC','B','10',oid=101,stamp=stamp+2)
        time.sleep(.005);self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.assertEqual(self.model.positions['BTC-USDT'],D('2.970'))
        self.assertEqual(self.observers[0].db.execute('SELECT reason FROM copy_skips').fetchone()[0],
                         'source_closed_before_minimum')

    def test_oversized_reduce_only_exit_tracks_current_size_without_blocking_entry(self):
        source=self.model.source(self.addresses[0])
        source['exits']=[dict(oid=100,coin='BTC',side='A',sz='1000',isPositionTpsl=False,
            reduceOnly=True,isTrigger=False,orderType='Limit',limitPx='110',children=[],tif='Gtc')]
        self.add('BTC','B','10');self.cycle()
        self.assertEqual(len(self.entries()),1)
        active=[o for o in self.model.orders.values() if o['status']=='NEW']
        self.assertEqual(len(active),1)
        self.assertEqual(D(active[0]['origQty']),self.model.positions['BTC-USDT'])
        self.assertEqual((active[0]['type'],active[0]['price'],active[0]['reduceOnly']),('LIMIT','110','true'))
        self.add('BTC','B','2');self.cycle();self.cycle()
        active=[o for o in self.model.orders.values() if o['status']=='NEW']
        self.assertEqual(len(active),1)
        self.assertEqual(D(active[0]['origQty']),self.model.positions['BTC-USDT'])
        self.add('BTC','A','12');source['exits']=[];self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)

    def test_source_poll_outage_does_not_consume_new_fill(self):
        self.add('BTC','B','10')
        before=self.observers[0].db.execute("SELECT value FROM meta WHERE key='hl_cursor'").fetchone()[0]
        self.model.fail_source_once=True
        self.cycle()
        self.assertEqual(len(self.entries()),0)
        self.assertEqual(self.observers[0].db.execute("SELECT value FROM meta WHERE key='hl_cursor'").fetchone()[0],before)
        self.restart();self.cycle()
        self.assertEqual(len(self.entries()),1)

    def test_wrong_account_identity_blocks_every_exchange_mutation(self):
        self.model.uid='999'
        self.add('BTC','B','10');self.cycle()
        self.assertFalse(any(m!='GET' and path!='/info' for m,path,p in self.model.calls))
        self.assertEqual(len(self.entries()),0)

    def test_triggered_stop_and_later_source_close_cannot_close_twice(self):
        source=self.model.source(self.addresses[0])
        source['exits']=[dict(oid=100,coin='BTC',side='A',sz='0',isPositionTpsl=True,
            reduceOnly=True,isTrigger=True,orderType='Stop Market',triggerPx='90',limitPx='90',children=[],tif=None)]
        self.add('BTC','B','10');self.cycle()
        stop=next(o for o in self.model.orders.values() if o['status']=='NEW')
        stop.update(status='FILLED',executedQty=stop['origQty'])
        self.model.positions['BTC-USDT']=D(0)
        self.restart();self.cycle();self.cycle()
        self.add('BTC','A','10');source['exits']=[];self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.assertFalse(any(o['type']=='MARKET' for o in self.model.orders.values()))

    def test_accepted_close_lost_response_restarts_without_duplicate_reduction(self):
        self.add('BTC','A','10');self.cycle()
        self.add('BTC','B','10');self.model.drop_next=True;self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.restart();self.cycle();self.cycle()
        reductions=[o for o in self.model.orders.values() if o.get('reduceOnly')=='true']
        self.assertEqual(len(reductions),1)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copied_positions').fetchone()[0],0)

    def test_simultaneous_fragments_of_one_full_source_exit_reduce_demo_once(self):
        source = self.model.source(self.addresses[0])
        source['exits'] = [dict(oid=100,coin='BTC',side='B',sz='0',isPositionTpsl=True,
            reduceOnly=True,isTrigger=True,orderType='Take Profit Market',triggerPx='90',
            limitPx='90',children=[],tif=None)]
        self.add('BTC','A','10');self.cycle()
        initial = self.model.positions['BTC-USDT']
        self.assertLess(initial,0)
        stamp = time.time_ns()//1000000
        for _ in range(20):
            self.add('BTC','B','.5',oid=42,stamp=stamp)
        source['exits'] = []
        self.cycle()
        self.restart();self.cycle();self.cycle()
        reductions = [o for o in self.model.orders.values()
                      if o['type']=='MARKET' and o.get('reduceOnly')=='true']
        self.assertEqual([D(o['quantity']) for o in reductions],[-initial])
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.assertFalse(any(o['status']=='NEW' for o in self.model.orders.values()))

    def test_fragmented_full_exit_lost_response_recovers_one_order(self):
        self.add('BTC','A','10');self.cycle()
        initial = self.model.positions['BTC-USDT']
        stamp = time.time_ns()//1000000
        self.add('BTC','B','4',oid=42,stamp=stamp)
        self.add('BTC','B','6',oid=42,stamp=stamp)
        self.model.drop_next = True
        self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.restart();self.cycle();self.cycle()
        reductions = [o for o in self.model.orders.values() if o.get('reduceOnly')=='true']
        self.assertEqual([D(o['quantity']) for o in reductions],[-initial])
        db = self.observers[0].db
        self.assertEqual(db.execute('SELECT count(*) FROM copied_positions').fetchone()[0],0)
        self.assertEqual(db.execute('SELECT count(*) FROM copy_close_attempts WHERE response IS NULL').fetchone()[0],0)

    def test_short_attached_protection_amendment_add_and_cleanup(self):
        source=self.model.source(self.addresses[0])
        source['exits']=[dict(oid=100+i,coin='BTC',side='B',sz='0',isPositionTpsl=True,
            reduceOnly=True,isTrigger=True,orderType=kind,triggerPx=price,limitPx=price,
            children=[],tif=None) for i,(kind,price) in enumerate([
                ('Stop Market','110'),('Take Profit Market','90')])]
        self.add('BTC','A','10');self.cycle()
        self.assertEqual(len([o for o in self.model.orders.values() if o['status']=='NEW']),2)
        self.assertEqual(self.model.settings['BTC-USDT'],(2,'CROSSED'))
        self.assertIn('stopLoss',self.entries()[0]);self.assertIn('takeProfit',self.entries()[0])
        source['exits'][0]['triggerPx']=source['exits'][0]['limitPx']='111'
        self.restart();self.cycle()
        self.assertTrue(any(o.get('stopPrice')== '111.0' or o.get('stopPrice')==111
                            or o.get('stopPrice')=='111' for o in self.model.orders.values() if o['status']=='NEW'))
        self.add('BTC','A','2');self.cycle();self.cycle()
        self.assertEqual(len(self.entries()),2)
        self.add('BTC','B','6');self.cycle();self.cycle()
        self.add('BTC','B','6');source['exits']=[];self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.assertFalse(any(o['status']=='NEW' for o in self.model.orders.values()))
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copy_exit_dispatch WHERE result IS NULL').fetchone()[0],0)

    def test_two_sources_share_budget_and_cannot_own_same_symbol(self):
        self.add('BTC','B','10');self.cycle()
        self.add('ETH','A','10',source=1);self.cycle()
        self.assertGreater(self.model.positions['BTC-USDT'],0)
        self.assertLess(self.model.positions['ETH-USDT'],0)
        self.assertLessEqual(sum(D(p['initialMargin']) for p in self.model.position_rows()),300)
        self.add('BTC','A','10',source=1);self.cycle()
        self.assertEqual(len([o for o in self.entries() if o['symbol']=='BTC-USDT']),1)
        reasons=[r[0] for r in self.observers[1].db.execute('SELECT reason FROM copy_skips')]
        self.assertIn('symbol_reserved_by_another_trader',reasons)

    def test_rounded_source_entry_price_does_not_skip_isolated_short(self):
        source = self.model.source(self.addresses[0])
        source['position_overrides']['BTC'] = dict(
            entryPx='100.0', positionValue='1000', unrealizedPnl='.9',
            marginUsed='501.35', leverage=dict(type='isolated', value=2, rawUsd='1501.35'))
        stamp = time.time_ns()//1000000
        self.add('BTC', 'A', '4', stamp=stamp, oid=91)
        self.add('BTC', 'A', '6', stamp=stamp, oid=91)
        self.cycle()
        self.assertEqual(len(self.entries()), 1)
        self.assertEqual(D(self.entries()[0]['quantity']), D('2.970'))
        self.assertEqual(self.entries()[0]['side'], 'SELL')
        self.assertEqual(self.model.settings['BTC-USDT'], (2, 'ISOLATED'))
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copy_skips').fetchone()[0], 0)
        self.assertFalse(any(m=='POST' and p.endswith('trade/positionMargin') for m,p,_ in self.model.calls))
        self.restart()
        self.add('BTC', 'B', '10')
        self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'], 0)
        self.assertEqual(len(self.entries()), 1)

    def test_unverified_source_collateral_cannot_trigger_a_transfer_on_exit_sync(self):
        source = self.model.source(self.addresses[0])
        source['position_overrides']['BTC'] = dict(
            entryPx='100.0', positionValue='1000', unrealizedPnl='0',
            marginUsed='500', leverage=dict(type='isolated', value=2, rawUsd='1500'))
        self.model.execution_price = D('99.9')
        self.add('BTC', 'A', '10')
        self.cycle()
        self.assertEqual(len(self.entries()), 1)
        source['position_overrides']['BTC']['positionValue'] = '999'
        self.cycle()
        self.assertFalse(any(m=='POST' and p.endswith('trade/positionMargin') for m,p,_ in self.model.calls))
        self.add('XPL', 'B', '1', source=1)
        self.add('BTC', 'B', '10')
        self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'], 0)
        self.assertEqual(len(self.entries()), 2)

    def test_isolated_extra_collateral_transfer_recovers_after_restart(self):
        self.model.source(self.addresses[0])['isolated']['BTC']='1500'
        self.add('BTC','A','10');self.cycle()
        self.assertLess(self.model.positions.get('BTC-USDT',0),0)
        transfers=[c for c in self.model.calls if c[1].endswith('trade/positionMargin')]
        self.assertEqual(len(transfers),1)
        self.assertLessEqual(sum(D(p['initialMargin']) for p in self.model.position_rows()),300)
        self.restart();self.cycle()
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]),1)
        self.add('BTC','B','10');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)

    def test_normal_isolated_different_fill_price_completes_without_margin_dispatch(self):
        self.model.execution_price=D('100.1')
        self.model.source(self.addresses[0])['isolated']['BTC']='1000'
        self.add('BTC','B','10');self.cycle()
        self.assertGreater(self.model.positions['BTC-USDT'],0)
        self.restart();self.cycle()
        self.assertFalse(any(c[1].endswith('trade/positionMargin') for c in self.model.calls))
        self.assertEqual(self.observers[0].db.execute(
            'SELECT count(*) FROM copy_margin_dispatch').fetchone()[0],0)
        self.add('BTC','A','10');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)

    def test_isolated_margin_accepted_but_response_lost_is_not_transferred_twice(self):
        self.model.source(self.addresses[0])['isolated']['BTC']='1500'
        self.model.drop_margin_once=True
        self.add('BTC','A','10');self.cycle()
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]),1)
        self.restart();self.cycle();self.cycle()
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]),1)
        self.assertEqual(len(self.entries()),1)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copy_margin_dispatch WHERE result IS NULL').fetchone()[0],0)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copied_positions').fetchone()[0],1)

    def test_unconfirmed_margin_cannot_hide_accepted_position_or_starve_source_exit(self):
        self.model.source(self.addresses[0])['isolated']['BTC']='1500'
        self.model.unapplied_margin_once=True
        self.add('BTC','A','10');self.cycle()
        self.assertLess(self.model.positions.get('BTC-USDT',0),0)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copied_positions').fetchone()[0],1)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copied_signals').fetchone()[0],1)
        self.restart();self.add('BTC','B','10');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]),1)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copy_margin_dispatch WHERE result IS NULL').fetchone()[0],0)

    def test_definitive_margin_refusal_does_not_block_peer_entry_or_source_exit(self):
        source = self.model.source(self.addresses[0])
        source['isolated']['BTC'] = '1500'
        self.model.margin_refusal_code = 101253
        self.add('BTC', 'A', '10')
        self.cycle()
        self.assertLess(self.model.positions['BTC-USDT'], 0)
        db = self.observers[0].db
        self.assertEqual(db.execute('SELECT count(*) FROM copy_margin_dispatch WHERE result IS NULL').fetchone()[0], 0)
        self.restart()
        self.add('ETH', 'B', '10', source=1)
        self.cycle()
        self.assertGreater(self.model.positions['ETH-USDT'], 0)
        self.assertLessEqual(sum(D(p['initialMargin']) for p in self.model.position_rows()), 300)
        self.add('BTC', 'B', '10')
        self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'], 0)
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]), 1)

    def test_known_margin_refusal_recovers_after_bad_position_read_and_restart(self):
        self.model.source(self.addresses[0])['isolated']['BTC'] = '1500'
        self.model.margin_refusal_code = 101253
        self.model.break_refusal_readback = True
        self.add('BTC', 'A', '10')
        self.cycle()
        db = self.observers[0].db
        self.assertLess(self.model.positions['BTC-USDT'], 0)
        self.assertEqual(db.execute('SELECT result FROM copy_margin_dispatch').fetchone(), (None,))
        self.restart()
        self.add('ETH', 'B', '10', source=1)
        self.cycle()
        self.assertGreater(self.model.positions.get('ETH-USDT', 0), 0)
        self.assertLessEqual(sum(D(p['initialMargin']) for p in self.model.position_rows()), 300)
        receipt = db.execute('SELECT status,api_code FROM copy_margin_receipts').fetchone()
        self.assertEqual(receipt, ('definitive_refusal', 101253))
        result = db.execute('SELECT result FROM copy_margin_dispatch').fetchone()[0]
        self.assertEqual(json.loads(result), {'rejected': True, 'api_code': 101253})
        self.add('BTC', 'B', '10')
        self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'], 0)
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]), 1)

    def test_empty_margin_ack_stays_pending_when_readback_does_not_match(self):
        self.model.source(self.addresses[0])['isolated']['BTC'] = '1500'
        self.model.empty_margin_ack_once = True
        self.add('BTC', 'A', '10')
        from contextlib import redirect_stdout
        from io import StringIO
        capture = StringIO()
        with redirect_stdout(capture):
            self.cycle()
        rows = [json.loads(line) for line in capture.getvalue().splitlines()]
        self.assertIn({'copy_status': 'demo_margin_empty_ack'}, rows)
        self.assertIn('isolated_collateral_ack_readback_pending', {row['copy_status'] for row in rows})
        self.assertNotIn('isolated_collateral_verified', {row['copy_status'] for row in rows})
        db = self.observers[0].db
        self.assertEqual(db.execute('SELECT status,error_type FROM copy_margin_receipts').fetchone(),
                         ('acknowledged', None))
        self.restart()
        self.cycle()
        self.assertEqual(db.execute('SELECT result FROM copy_margin_dispatch').fetchone(), (None,))
        self.add('BTC', 'B', '10')
        self.cycle(); self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'], 0)
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]), 1)

    def test_empty_margin_ack_with_exact_history_and_stale_initial_margin(self):
        self.model.source(self.addresses[0])['isolated']['BTC']='1500'
        self.model.empty_margin_ack_once=True
        self.model.history_only_margin_ack=True
        self.add('BTC','A','10');self.cycle()
        db=self.observers[0].db
        result=json.loads(db.execute('SELECT result FROM copy_margin_dispatch').fetchone()[0])
        self.assertEqual(D(result['history_verified']['margin_after_change']),D('297'))
        self.assertEqual(D(result['verified']['initialMargin']),D('198'))
        self.restart();self.cycle()
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]),1)
        self.add('BTC','B','10');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]),1)

    def test_empty_margin_ack_is_verified_only_with_matching_readback(self):
        self.model.source(self.addresses[0])['isolated']['BTC'] = '1500'
        self.model.empty_margin_ack_once = True
        self.model.apply_empty_margin_ack = True
        self.add('BTC', 'A', '10')
        self.cycle()
        db = self.observers[0].db
        self.assertEqual(db.execute('SELECT status FROM copy_margin_receipts').fetchone(),
                         ('acknowledged',))
        result = json.loads(db.execute('SELECT result FROM copy_margin_dispatch').fetchone()[0])
        self.assertEqual(D(result['verified']['initialMargin']), D('297'))
        self.restart()
        self.cycle()
        self.assertEqual(len([c for c in self.model.calls if c[1].endswith('trade/positionMargin')]), 1)

    def test_legacy_uncommitted_entry_with_pending_margin_recovers_then_closes_once(self):
        self.model.source(self.addresses[0])['isolated']['BTC']='1500'
        self.model.unapplied_margin_once=True
        self.add('BTC','A','10');self.cycle()
        # Reconstruct the PRE-FIX crash state in this temporary test journal:
        # parent and children confirmed, margin pending, fill not yet committed.
        db=self.observers[0].db
        with db:
            db.execute('DELETE FROM copied_positions')
            db.execute('DELETE FROM copied_signals')
            db.execute("DELETE FROM meta WHERE key='bingx_copy_row'")
        self.restart();self.add('BTC','B','10')
        self.cycle();self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)
        self.assertEqual(len(self.entries()),1)
        self.assertEqual(len([o for o in self.model.orders.values() if o.get('reduceOnly')=='true']),1)
        self.assertEqual(db.execute('SELECT count(*) FROM copy_margin_dispatch WHERE result IS NULL').fetchone()[0],0)

    def test_adverse_price_fok_zero_and_better_price_fills_without_late_replay(self):
        self.add('BTC','B','10',price='99');self.cycle()
        self.assertEqual(self.entries()[0]['executedQty'],'0')
        self.restart();self.cycle();self.assertEqual(len(self.entries()),1)
        self.add('ETH','B','10',price='101',source=1);self.cycle()
        self.assertGreater(self.model.positions['ETH-USDT'],0)
        self.assertEqual(self.observers[0].db.execute('SELECT count(*) FROM copied_positions').fetchone()[0],0)
        self.assertEqual(len(self.entries()),2)

    def test_accepted_entry_lost_response_restarts_without_duplicate_post(self):
        self.add('BTC','A','10')
        self.model.drop_next=True
        self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.restart();self.cycle()
        self.assertEqual(len(self.entries()),1)
        self.assertLess(self.model.positions['BTC-USDT'],0)
        self.add('BTC','B','10');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)

    def test_zero_fok_add_leaves_no_late_order_and_partial_exit_uses_actual_size(self):
        self.add('BTC','A','10');self.cycle()
        initial=abs(self.model.positions['BTC-USDT'])
        self.model.zero_next=True
        self.add('BTC','A','10');self.cycle()
        self.assertEqual(abs(self.model.positions['BTC-USDT']),initial)
        self.restart();self.cycle();self.assertEqual(len(self.entries()),2)
        self.add('BTC','B','10');self.cycle()
        self.assertEqual(abs(self.model.positions['BTC-USDT']),(initial/2).quantize(D('.001')))
        self.add('BTC','B','10');self.cycle();self.cycle()
        self.assertEqual(self.model.positions['BTC-USDT'],0)

