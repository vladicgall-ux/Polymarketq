"""Independent PAPER-only proxy from official finalized 1s Binance spot candles.

No carry, no interpolated closes. Late official REST recovery is usable only
from its actual receipt time, never alters previously journaled snapshots.
"""
from collections import Counter
import math

ASSETS = {'BTC': 'BTCUSDT', 'ETH': 'ETHUSDT'}
VERSION = 2
SOURCE = 'Binance USDT closed kline 1s proxy60'
KEEP = 200


class Kline60:
    def __init__(self):
        self.rows = {a: {} for a in ASSETS}  # second -> (received, close, origin, event time)
        self.counts = {a: Counter() for a in ASSETS}
        self.parse_errors = 0

    def reject(self, asset, reason):
        if asset in self.counts:
            self.counts[asset][reason] += 1

    def _record(self, asset, sec, received, price, origin, event):
        if (type(sec) is not int or sec < 0 or not math.isfinite(received) or
                not math.isfinite(price) or price <= 0 or sec+1 > received):
            self.reject(asset, 'invalid'); return
        rows = self.rows[asset]; previous = rows.get(sec)
        if previous is not None:
            if previous[1] != price:
                # Conflicting finalized prices invalidate this second, rather than silently overwrite.
                rows[sec] = (received, None, 'conflict', None)
                self.reject(asset, 'conflict')
            else:
                self.reject(asset, 'duplicate')
            return
        if sec < int(received)-KEEP:
            self.reject(asset, 'too_old'); return
        rows[sec] = (received,price,origin,event)
        self.reject(asset, origin)
        for old in tuple(rows):
            if old < int(received)-KEEP:
                rows.pop(old,None)

    def ingest_ws(self, message, received):
        try:
            event = message['data']; k = event['k']
            asset = next(a for a,s in ASSETS.items() if s == event['s'])
            if event['e'] != 'kline' or k['s'] != event['s'] or k['i'] != '1s':
                raise ValueError('unexpected kline')
            if k['x'] is not True:
                self.reject(asset, 'unclosed'); return
            if any(type(x) is not int for x in (k['t'], k['T'], event['E'])) or k['t']%1000 or k['T'] != k['t']+999:
                raise ValueError('invalid timestamps')
            if not k['T'] <= event['E'] <= received*1000 or received-event['E']/1000 > 2:
                self.reject(asset, 'stale_ws'); return
            self._record(asset,k['t']//1000,received,float(k['c']),'ws',event['E']/1000)
        except (KeyError,ValueError,TypeError,OverflowError,StopIteration,AttributeError):
            self.parse_errors += 1

    def ingest_rest(self, asset, rows, received, start, end):
        # REST request is bounded to already closed seconds; validate complete row schema
        # before accepting any of its prices. Missing rows remain missing.
        try:
            verified=[]; seen=set()
            if not isinstance(rows,list) or len(rows)>KEEP: raise ValueError('bad response')
            for k in rows:
                if (not isinstance(k,list) or len(k)<12 or type(k[0]) is not int or
                        type(k[6]) is not int or k[0]%1000 or k[6]!=k[0]+999):
                    raise ValueError('bad kline')
                sec=k[0]//1000; price=float(k[4]);
                if not start<=sec<end or sec in seen or sec+1>received or not math.isfinite(price) or price<=0:
                    raise ValueError('bad second')
                seen.add(sec);verified.append((sec,price))
        except (TypeError,ValueError,OverflowError,IndexError):
            self.reject(asset,'rest_invalid');return
        for sec,price in verified:
            self._record(asset,sec,received,price,'rest',None)

    def _window(self,asset,end,observed):
        good=[self.rows[asset][sec] for sec in range(end-60,end)
              if sec in self.rows[asset] and self.rows[asset][sec][0]<=observed and self.rows[asset][sec][1] is not None]
        return {'coverage':len(good),'actual':len(good),'price':math.fsum(r[1] for r in good)/60 if len(good)==60 else None,
                'rest_seconds':sum(r[2]=='rest' for r in good)}

    def health(self,asset,now):
        usable=[(sec,r) for sec,r in self.rows[asset].items() if r[0]<=now and r[1] is not None]
        sec,last=max(usable,default=(None,None),key=lambda p:p[0])
        current=self._window(asset,int(now)-1,now)
        return {'counts':dict(self.counts[asset]),'age_ms':round((now-sec-1)*1000) if last else None,
                'receive_age_ms':round((now-last[0])*1000) if last else None,
                'transport_ms':round((last[0]-last[3])*1000) if last and last[3] is not None else None,
                **current}

    def snapshot(self,asset,epoch,observed):
        opening=self._window(asset,epoch,observed);decision=self._window(asset,int(observed)-1,observed)
        h=self.health(asset,observed);status='ok'
        if h['age_ms'] is None or h['receive_age_ms'] is None or h['age_ms']>2000 or h['receive_age_ms']>3000:
            status='stale'
        elif opening['price'] is None:status='opening_gap'
        elif decision['price'] is None:status='decision_gap'
        elif opening['price']==decision['price']:status='neutral'
        direction=('up' if decision['price']>opening['price'] else 'down') if status=='ok' else None
        return {'v':VERSION,'source':SOURCE,'observed_ms':int(observed*1000),'epoch':epoch,
                'decision_end':int(observed)-1,'status':status,'direction':direction,'opening':opening,
                'decision':decision,'age_ms':h['age_ms'],'transport_ms':h['transport_ms']}
