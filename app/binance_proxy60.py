"""Read-only Binance BTC/ETH USDT 60-second proxy, from already-consumed aggTrades.
Not Chainlink USD, not an outcome oracle. No new sockets or requests. Bounded
per-second state; no fabricated price across stale/discontinuous data.
"""
from collections import Counter
import math

ASSETS = ('BTC', 'ETH')
WINDOW = 60
MAX_AGE = 3.0
KEEP = 200
VERSION = 1


class Proxy60:
    def __init__(self):
        self.rows = {a:{} for a in ASSETS}  # source second -> (source, recv, price)
        self.last = {}
        self.ids = {}
        self.counts = {a:Counter() for a in ASSETS}
        self.parse_errors = 0

    def reject(self,asset,reason):
        if asset in self.counts:
            self.counts[asset][reason] += 1

    def reset(self,asset=None,reason='reset'):
        for a in (ASSETS if asset is None else (asset,)):
            self.rows[a].clear(); self.last.pop(a,None); self.ids.pop(a,None)
            self.counts[a][reason] += 1

    def ingest(self,asset,stamp,received,price,index):
        if asset not in self.rows:return
        if not (all(math.isfinite(x) for x in (stamp,received,price)) and price>0 and
                0<=received-stamp<=2 and isinstance(index,int) and index>=0):
            self.reject(asset,'invalid');return
        prev=self.last.get(asset); old_id=self.ids.get(asset)
        if prev and (stamp<prev[0] or received<prev[1] or index<=old_id):
            self.reject(asset,'unordered');return
        if old_id is not None and index!=old_id+1:
            # Missing venue IDs make intervening close values unknowable.
            self.reset(asset,'sequence_gap')
        row=(stamp,received,price);sec=int(stamp);rows=self.rows[asset]
        if sec not in rows:
            for k in tuple(rows):
                if k<sec-KEEP:del rows[k]
        rows[sec]=row; self.last[asset]=row; self.ids[asset]=index
        self.counts[asset]['accepted']+=1

    def _window(self,asset,end,observed):
        rows=self.rows[asset];last=None;prices=[];actual=0
        for sec in range(end-WINDOW-3,end):
            r=rows.get(sec)
            if r is not None and r[1]<=observed and r[0]<sec+1:
                last=r
            if sec<end-WINDOW:continue
            if last is None or not 0<=sec+1-last[0]<=MAX_AGE:continue
            if int(last[0])==sec: actual+=1
            prices.append(last[2])
        return {'coverage':len(prices),'actual':actual,
                'price':math.fsum(prices)/WINDOW if len(prices)==WINDOW else None}

    def health(self,asset,now):
        last=self.last.get(asset)
        current=self._window(asset,int(now)-1,now)
        return {'counts':dict(self.counts[asset]),'age_ms':round((now-last[0])*1000) if last and last[0]<=now else None,
                'receive_age_ms':round((now-last[1])*1000) if last and last[1]<=now else None,
                'transport_ms':round((last[1]-last[0])*1000) if last and last[1]<=now else None,
                **current}

    def snapshot(self,asset,epoch,observed):
        # Completed source seconds end one full second before decision, matching
        # the conservative historical proxy. Opening uses only pre-boundary
        # source events received by this decision. Never consult future data.
        opening=self._window(asset,epoch,observed);decision=self._window(asset,int(observed)-1,observed)
        h=self.health(asset,observed)
        status='ok'
        if h['age_ms'] is None or h['receive_age_ms'] is None or h['age_ms']>2000 or h['receive_age_ms']>3000:
            status='stale'
        elif opening['price'] is None:status='opening_gap'
        elif decision['price'] is None:status='decision_gap'
        elif opening['price']==decision['price']:status='neutral'
        direction=('up' if decision['price']>opening['price'] else 'down') if status=='ok' else None
        return {'v':VERSION,'source':'Binance USDT aggTrade proxy60','observed_ms':int(observed*1000),
                'epoch':epoch,'decision_end':int(observed)-1,'status':status,'direction':direction,
                'opening':opening,'decision':decision,'age_ms':h['age_ms'],'transport_ms':h['transport_ms']}
