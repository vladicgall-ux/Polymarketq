"""Opt-in fixed PAPER2 reporting endpoint. No Telegram sends, commands or raw SQL."""
from __future__ import annotations

import asyncio
from collections import deque
import hmac
import html
import json
import logging
import os
import re
import secrets
import time

from aiohttp import web
from . import config, reportall
from .report_worker import collect_isolated

LOG = logging.getLogger(__name__)
PEER = "9294289999"
HOST = "bot-1798598567-9189-xakvlad1.bothost.tech"
PROTOCOLS = ("2025-03-26", "2025-06-18", "2025-11-25")
# No generic tool dispatch: the only methods and inputs are explicit.
RO = {"readOnlyHint":True,"destructiveHint":False,"idempotentHint":True,"openWorldHint":False}
SCHEMAS = [
    {"name":"paper2_request_report","description":"Start one read-only PAPER2 report calculation. No orders; poll paper2_status for completion. Cached in memory only.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":RO},
    {"name":"paper2_status","description":"Read only current report status, ID, cutoff and total parts. Never treat pending or failed as complete.","inputSchema":{"type":"object","properties":{},"additionalProperties":False},"annotations":RO},
    {"name":"paper2_read_report","description":"Read numbered parts of the specified complete PAPER2 snapshot; repeat until has_more=false. No other reports or commands.","inputSchema":{"type":"object","properties":{"report_id":{"type":"string","pattern":"^[A-Za-z0-9_-]{22}$"},"start_part":{"type":"integer","minimum":1}},"required":["report_id","start_part"],"additionalProperties":False},"annotations":RO},
]
NO_CACHE = {"Cache-Control":"no-store","X-Content-Type-Options":"nosniff","Referrer-Policy":"no-referrer"}


def enabled():
    return os.getenv("PAPER_MCP_ENABLED","0") == "1"


def safe_scope():
    return enabled() and os.getenv("TRADING_MODE","").strip().lower()=="paper" and config.MODE=="paper" and config.TOKEN.partition(":")[0]==PEER and config.PAPER_REPORT_BRIDGE_ID==0


async def build_sections(ui, now):
    started=time.monotonic()
    sections=await ui._history_report(collect_isolated,ui.db.path,now,isolated=True)
    if isinstance(sections,str):
        raise RuntimeError("Report worker busy")
    # Same fixed report functions as Telegram, but no Telegram message dispatch.
    sections=list(sections)
    try:
        # Chainlink error labels only. Remove even those to avoid propagating future raw error text.
        source=ui._source5_text(time.time())
        source=re.sub(r"; последняя ошибка [^\n]*","; диагностический текст скрыт",source)
        sections.append(("source5","Текущее состояние после расчёта.\n"+source))
    except Exception:
        sections.append(("source5","Раздел недоступен: ошибка расчёта."))
    try:
        seconds=time.monotonic()-started
        sections.append(("latency",f"Текущее состояние после расчёта. Сводный расчёт: {seconds:.2f}с (не задержка сделки).\n"+await ui._latency_text(int(time.time()))))
    except Exception:
        sections.append(("latency","Раздел недоступен: ошибка расчёта."))
    return sections


class Reports:
    def __init__(self, collector):
        self.collector=collector
        self.last_request=-1e30
        self.task=None
        self.current={"mode":"PAPER","peer_id":int(PEER),"status":"idle"}
        self.parts=()

    def status(self):
        if self.current["status"]=="complete" and time.monotonic()-self.last_request>=900:
            self.parts=()
            self.current={**self.current,"status":"expired"}
        return dict(self.current)

    def request(self):
        state=self.status()
        if self.task and not self.task.done():
            return state
        if time.monotonic()-self.last_request<300:
            return {**state,"note":"Cooldown 300s; no new calculation started"}
        self.last_request=time.monotonic()
        now=int(time.time())
        rid=secrets.token_urlsafe(16)
        self.parts=()
        self.current={"mode":"PAPER","peer_id":int(PEER),"status":"pending","report_id":rid,"cutoff_utc":now,"total_parts":0}
        self.task=asyncio.create_task(self._collect(now))
        return self.status()

    async def _collect(self, now):
        try:
            sections=await asyncio.wait_for(self.collector(now),timeout=120)
            parts=tuple(html.unescape(p) for p in reportall.messages(sections,now))
            if not parts or len(parts)>128 or sum(len(p.encode("utf-8")) for p in parts)>1024*1024:
                raise ValueError("Report exceeded safe bounds")
            self.parts=parts
            self.current={**self.current,"status":"complete","total_parts":len(parts),
                          "section_errors":sum("Раздел недоступен: ошибка" in body for _,body in sections)}
        except asyncio.CancelledError:
            self.parts=()
            self.current={**self.current,"status":"failed","total_parts":0}
            raise
        except Exception:
            # Never log/echo raw data, exceptions, URL or credential.
            LOG.warning("PAPER2 MCP report unavailable")
            self.current={**self.current,"status":"failed","total_parts":0}
            self.parts=()

    def read(self, rid, start):
        state=self.status()
        if state["status"]!="complete" or rid!=state.get("report_id") or not 1<=start<=len(self.parts):
            raise ValueError("Report is not available; check status and exact ID")
        end=min(start+3,len(self.parts))
        return {**state,"parts":[{"part":i+1,"text":self.parts[i]} for i in range(start-1,end)],
                "has_more":end<len(self.parts),"next_part":end+1 if end<len(self.parts) else None}

    async def close(self):
        if self.task and not self.task.done():
            self.task.cancel()
            await asyncio.gather(self.task,return_exceptions=True)


def unique_pairs(items):
    result={}
    for k,v in items:
        if k in result:raise ValueError("duplicate key")
        result[k]=v
    return result


def make_app(reports, token, *, scope=safe_scope):
    if not re.fullmatch(r"[A-Za-z0-9_-]{43,128}", token):
        raise ValueError("PAPER2 MCP requires separate strong bearer")
    if token == config.TOKEN:
        raise ValueError("PAPER2 MCP token must differ from Telegram credential")
    app=web.Application(client_max_size=8192)
    authorized=deque()

    def response(data,status=200):
        return web.json_response(data,status=status,headers=NO_CACHE)

    async def endpoint(req):
        if not scope():
            return response({"error":"Unavailable"},503)
        if req.host not in (HOST,HOST+":443") or req.headers.get("Origin") not in (None,"https://"+HOST):
            return response({"error":"Forbidden"},403)
        if req.query_string:
            return response({"error":"Invalid request"},400)
        auth=req.headers.getall("Authorization",[])
        if len(auth)!=1 or not hmac.compare_digest(auth[0].encode("utf-8"),("Bearer "+token).encode("ascii")):
            return web.json_response({"error":"Unauthorized"},status=401,headers={**NO_CACHE,"WWW-Authenticate":"Bearer"})
        if req.method!="POST":
            return web.Response(status=405,headers={**NO_CACHE,"Allow":"POST"})
        now=time.monotonic()
        while authorized and now-authorized[0]>=60:authorized.popleft()
        if len(authorized)>=60:
            return response({"error":"Rate limited"},429)
        authorized.append(now)
        if req.content_type!="application/json" or req.headers.get("MCP-Protocol-Version") not in (None,*PROTOCOLS):
            return response({"error":"Invalid content or protocol"},400)
        try:
            rpc=json.loads(await req.read(),object_pairs_hook=unique_pairs)
        except (ValueError,UnicodeError,web.HTTPRequestEntityTooLarge):
            return response({"error":"Invalid request"},400)
        if not isinstance(rpc,dict) or set(rpc)-{"jsonrpc","id","method","params"} or rpc.get("jsonrpc")!="2.0":
            return response({"error":"Invalid request"},400)
        method=rpc.get("method")
        args=rpc.get("params",{})
        if not isinstance(args,dict) or not isinstance(method,str):
            return response({"error":"Invalid request"},400)
        if "id" not in rpc:
            return web.Response(status=202 if method in ("notifications/initialized","notifications/cancelled") else 400,headers=NO_CACHE)
        rid=rpc["id"]
        if type(rid) not in (str,int) or (isinstance(rid,str) and len(rid)>128):
            return response({"error":"Invalid request"},400)
        def result(data):return response({"jsonrpc":"2.0","id":rid,"result":data})
        def err(code,msg):return response({"jsonrpc":"2.0","id":rid,"error":{"code":code,"message":msg}})
        if method=="initialize":
            version=args.get("protocolVersion")
            return result({"protocolVersion":version if version in PROTOCOLS else PROTOCOLS[-1],"capabilities":{"tools":{"listChanged":False}},"serverInfo":{"name":"Gallyam PAPER2 reports","version":"1.0"}})
        if method=="ping":return result({})
        if method=="tools/list":
            if args.keys()-{"_meta"}:return err(-32602,"Invalid params")
            return result({"tools":SCHEMAS})
        if method!="tools/call":return err(-32601,"Method not found")
        if args.keys()-{"name","arguments","_meta"}:return err(-32602,"Invalid params")
        name,params=args.get("name"),args.get("arguments",{})
        if not isinstance(params,dict):return err(-32602,"Invalid params")
        try:
            if name=="paper2_status" and not params: data=reports.status()
            elif name=="paper2_request_report" and not params: data=reports.request()
            elif name=="paper2_read_report" and set(params)=={"report_id","start_part"} and isinstance(params["report_id"],str) and re.fullmatch(r"[A-Za-z0-9_-]{22}",params["report_id"]) and type(params["start_part"]) is int:
                data=reports.read(params["report_id"],params["start_part"])
            else:return err(-32602,"Unknown tool or invalid params")
            return result({"content":[{"type":"text","text":json.dumps(data,ensure_ascii=False,separators=(",",":"))}],"isError":False})
        except ValueError:
            return result({"content":[{"type":"text","text":"Report unavailable; check status"}],"isError":True})
    app.router.add_route("*","/mcp",endpoint)
    app.on_cleanup.append(lambda app:reports.close())
    return app


async def run(ui):
    if not safe_scope():
        LOG.error("PAPER2 MCP disabled: invalid PAPER scope")
        return
    token=os.getenv("PAPER_MCP_TOKEN","")
    port_raw=os.getenv("PORT","8080")
    try:
        port=int(port_raw)
        if not 1024<=port<=65535:raise ValueError
        app=make_app(Reports(lambda now:build_sections(ui,now)),token)
    except ValueError:
        LOG.error("PAPER2 MCP disabled: invalid dedicated authentication or port")
        return
    runner=web.AppRunner(app,access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner,"0.0.0.0",port).start()
        LOG.info("PAPER2 MCP read-only endpoint started")
        await asyncio.Future()
    except OSError:
        LOG.error("PAPER2 MCP disabled: cannot bind configured port")
    finally:
        await runner.cleanup()
