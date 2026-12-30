import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
import pytest
from aiohttp.test_utils import TestClient,TestServer
from aiohttp import web
from app import paper_mcp as p,config
from app.db import DB
from app.bot import TelegramUI
from app.settings import Settings
from app.runtime import Runtime

TOKEN="a"*43
H={"Host":p.HOST,"Authorization":"Bearer "+TOKEN,"Accept":"application/json,text/event-stream"}
def test_live_scope_exact(monkeypatch):
    monkeypatch.setenv("PAPER_MCP_ENABLED","1");monkeypatch.setenv("TRADING_MODE","paper")
    monkeypatch.setattr(config,"MODE","paper");monkeypatch.setattr(config,"TOKEN","9294289999:synthetic")
    monkeypatch.setattr(config,"PAPER_REPORT_BRIDGE_ID",0)
    assert p.safe_scope()
    monkeypatch.setattr(config,"PAPER_REPORT_BRIDGE_ID",9031730371);assert not p.safe_scope()
    monkeypatch.setattr(config,"PAPER_REPORT_BRIDGE_ID",0)
    monkeypatch.setattr(config,"TOKEN","8813293515:synthetic");assert not p.safe_scope()
    monkeypatch.setattr(config,"TOKEN","9294289999:synthetic");monkeypatch.setenv("TRADING_MODE","live");assert not p.safe_scope()
    monkeypatch.setenv("TRADING_MODE","paper");monkeypatch.setenv("PAPER_MCP_ENABLED","0");assert not p.safe_scope()

def test_auth_transport_pagination_and_cooldown():
    async def run():
        gate=asyncio.Event()
        calls=[]
        async def collect(now):
            calls.append(now);await gate.wait()
            return [("quality5",("\nsynthetic report text & data "*2000))]
        r=p.Reports(collect)
        async with TestClient(TestServer(p.make_app(r,TOKEN,scope=lambda:True))) as client:
            async def rpc(method,params=None,headers=H):
                raw={"jsonrpc":"2.0","id":1,"method":method,"params":params or {}}
                q=await client.post("/mcp",headers=headers,json=raw)
                return q.status,await q.json()
            async def tool(name,arguments=None):
                status,v=await rpc("tools/call",{"name":name,"arguments":arguments or {}})
                assert status==200
                return v
            async def data(name,arguments=None):
                v=await tool(name,arguments); assert not v["result"]["isError"]
                return json.loads(v["result"]["content"][0]["text"])
            assert (await rpc("tools/list",headers={"Host":p.HOST}))[0]==401
            assert (await rpc("tools/list",headers={**H,"Authorization":"Bearer wrong"}))[0]==401
            assert (await rpc("tools/list",headers={**H,"Host":"evil.invalid"}))[0]==403
            assert (await rpc("tools/list",headers={**H,"Origin":"https://evil.invalid"}))[0]==403
            assert (await rpc("tools/list",headers={**H,"MCP-Protocol-Version":"bad"}))[0]==400
            assert (await rpc("initialize",{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}))[1]["result"]["protocolVersion"]=="2025-11-25"
            assert len((await rpc("tools/list"))[1]["result"]["tools"])==3
            assert "error" in (await rpc("tools/call",{"name":"execute_sql","arguments":{"q":"delete"}}))[1]
            assert "error" in (await tool("paper2_request_report",{"command":"/reset"}))
            initial=await data("paper2_request_report");assert initial["status"]=="pending"
            repeat=await data("paper2_request_report");assert repeat["report_id"]==initial["report_id"]
            assert len(calls)==1
            assert (await tool("paper2_read_report",{"report_id":initial["report_id"],"start_part":1}))["result"]["isError"]
            gate.set();await r.task
            status=await data("paper2_status");assert status["status"]=="complete" and status["total_parts"]>4
            i=1;seen=[]
            while i is not None:
                page=await data("paper2_read_report",{"report_id":status["report_id"],"start_part":i})
                seen.extend([x["part"] for x in page["parts"]]);i=page["next_part"]
            assert seen==list(range(1,status["total_parts"]+1))
            assert (await data("paper2_request_report"))["report_id"]==initial["report_id"] and len(calls)==1
            assert (await tool("paper2_read_report",{"report_id":"b"*22,"start_part":1}))["result"]["isError"]
            assert "error" in (await tool("paper2_read_report",{"report_id":status["report_id"],"start_part":True}))
            # malformed/duplicate payloads and rate cap
            bad=await client.post("/mcp",headers={**H,"Content-Type":"application/json"},data='{"jsonrpc":"2.0","id":1,"id":2,"method":"tools/list"}')
            assert bad.status==400
            for _ in range(60):
                code,_=await rpc("ping")
                if code==429:break
            assert code==429
    asyncio.run(run())

def test_actual_readonly_collector(tmp_path,monkeypatch):
    monkeypatch.setattr(config,"TOKEN","9294289999:synthetic")
    db=DB(tmp_path/"journal.db",300);db.pause(True);before=Path(db.path).read_bytes()
    async def run():
        ui=TelegramUI(db,Settings(db),Runtime())
        try:
            r=p.Reports(lambda now:p.build_sections(ui,now))
            state=r.request();await r.task
            status=r.status();assert status["status"]=="complete",status
            assert status["total_parts"]>=12
            text="\n".join(r.parts)
            assert "Реальных ордеров нет" in text and "/source5" in text and "/latency" in text
            assert Path(db.path).read_bytes()==before
            assert not db.open_trades()
        finally:await ui.bot.session.close()
    asyncio.run(run())
