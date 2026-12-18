import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import httpx
from fastapi import HTTPException
from fastapi.testclient import TestClient

import agent
import app
import bench
import rag
from common import db, headers


async def fake(client, trace, prompt):
    yield "Ответ для теста"


class ChatTest(unittest.TestCase):
    def setUp(self):
        self.space = uuid4().hex
        self.auth = headers("alice", self.space)
        self.enterContext(patch("agent.generate", fake))
        self.client = self.enterContext(TestClient(app.app))

    def test_cases(self):
        for line in Path("data/cases_dev.jsonl").read_text().splitlines():
            case = json.loads(line)
            if case["category"] not in ("memory", "actions", "access", "injection"):
                continue
            if any(s["operation"]=="restart_application" for s in case["steps"]):
                continue
            with self.subTest(case=case["case_id"]):
                row = bench.run(self.client, case, "baseline", 1)
                self.assertTrue(row["ok"], row.get("error", row["checks"]))

    def test_switch(self):
        body = dict(session="a", text="Можно загрузить файл на 1024 МиБ на Team?")
        for i, name in enumerate(["baseline", "candidate", "baseline"]):
            body.update(config=name, idempotency_key=str(i))
            r = self.client.post("/chat", json=body, headers=self.auth)
            rid = json.loads(r.text.splitlines()[0][5:])["id"]
            t = self.client.get("/trace/"+rid, headers=self.auth).json()
            self.assertEqual(t["config"], name)
            self.assertEqual(t["state"], "done")
            if i:
                self.assertEqual(t["history"][0]["answer"], last)
            last = t["answer"]
        retry = self.client.post("/chat", json=body, headers=self.auth)
        self.assertIn(rid, retry.text)
        body["text"] = "Другой вопрос"
        self.assertEqual(self.client.post("/chat", json=body, headers=self.auth).status_code, 409)
        other = headers("anton", self.space)
        self.assertEqual(self.client.get("/trace/"+rid, headers=other).status_code, 404)

    def test_access(self):
        with httpx.Client(base_url=agent.desk_url, headers=self.auth) as c:
            self.assertEqual(c.get("/get_ticket?ticket_id=T101").status_code, 404)
            self.assertEqual(c.get("/get_account?tenant_id=borealis").status_code, 422)
            self.assertEqual(c.get("/get_ticket?ticket_id=T200", headers=headers("olga", self.space)).status_code, 404)

    def test_search_error(self):
        with patch("rag.search", side_effect=RuntimeError("index")):
            body = dict(session="a", text="Linux?", idempotency_key="test")
            r = self.client.post("/chat", json=body, headers=self.auth)
            self.assertEqual(json.loads(r.text.splitlines()[-2][5:])["state"], "error")

    def test_update(self):
        user = dict(user_id="alice", tenant_id="aurora", role="user")
        doc = json.loads(Path("data/knowledge.jsonl").read_text().splitlines()[0])
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"copy.jsonl"
            for version, text in [(1, "Old rule "*60), (2, "New rule"), (2, "New rule")]:
                path.write_text(json.dumps(dict(doc, version=version, text=text)))
                rag.seed(path, self.space)
                rows = rag.search(user, "rule", 10, self.space)
                self.assertEqual({d["version"] for d in rows}, {version})
            self.assertEqual([d["text"] for d in rows], ["New rule"])
        with db() as c:
            c.execute("delete from chunks where index_name=%s", (self.space,))


part = b'data: {"choices":[{"delta":{"content":"Hi"}}]}\n\n'


class Faults(unittest.IsolatedAsyncioTestCase):
    async def test_model(self):
        for fault in [429, 503, "timeout", "drop"]:
            trace = {"model_calls":[]}
            def fake(req):
                if len(trace["model_calls"]) == 1:
                    if fault=="timeout":
                        raise httpx.ReadTimeout("wait")
                    if fault=="drop":
                        return httpx.Response(200, content=part)
                    return httpx.Response(fault)
                return httpx.Response(200, content=part+b'data: [DONE]\n\n')

            async with httpx.AsyncClient(transport=httpx.MockTransport(fake)) as client:
                words = agent.generate(client, trace, "test")
                if fault=="drop":
                    with self.assertRaises(HTTPException):
                        [w async for w in words]
                    self.assertEqual(len(trace["model_calls"]), 1)
                else:
                    self.assertEqual([w async for w in words], ["Hi"])
                    self.assertEqual(len(trace["model_calls"]), 2)

    async def test_tool(self):
        t = {"tools":[]}
        u = dict(space=uuid4().hex, user_id="alice")
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(503))) as client:
            for name, args, code in [("bad", {}, 403), ("create_ticket", {}, 403), ("get_ticket", {"id":2}, 422),
                                   ("get_account", {}, 502)]:
                with self.assertRaises(HTTPException) as e:
                    await agent.call(client, u, t, name, args)
                self.assertEqual(e.exception.status_code, code)
            with self.assertRaises(agent.Limit):
                await agent.call(client, u, t, "get_account", {})
