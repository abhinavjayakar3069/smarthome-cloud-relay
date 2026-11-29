"""Single-process, AI-free relay. All authoritative actuation lives at home."""
from __future__ import annotations

import asyncio
import base64
import hmac
import json
import math
import os
import time
import uuid
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from pydantic import Field, StrictBool

from .protocol import Command, Model, Snapshot, TextRequest, VoiceResult, MAX_WAV, MAX_WS, validate_wav


@dataclass(frozen=True)
class Settings:
    hub_id: str
    hub_token: str
    app_token: str

    def __post_init__(self):
        if min(len(self.hub_token), len(self.app_token)) < 32 or self.hub_token == self.app_token:
            raise ValueError('Use distinct random tokens of at least 32 characters')

    @classmethod
    def env(cls):
        return cls(os.getenv('HUB_ID', 'home_hub_01'), os.environ['HUB_TOKEN'], os.environ['APP_TOKEN'])


class Telemetry(Model):
    type: Literal['telemetry']
    snapshot: Snapshot


class HubResult(Model):
    type: Literal['result']
    request_id: str = Field(min_length=1, max_length=100)
    ok: StrictBool
    result: dict[str, Any] | None = None
    error: str | None = None


@dataclass(eq=False)
class Peer:
    ws: WebSocket
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=32))
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    close_code: int = 1000

    def drop(self, code: int):
        if not self.stop.is_set():
            self.close_code = code
            self.stop.set()

    def put(self, msg: dict) -> bool:
        if self.stop.is_set():
            return False
        try:
            self.queue.put_nowait(msg)
            return True
        except asyncio.QueueFull:
            self.drop(1013)
            return False

    async def writer(self):
        try:
            while True:
                await asyncio.wait_for(self.ws.send_json(await self.queue.get()), 5)
        except TimeoutError:
            self.drop(1013)


@dataclass
class Pending:
    peer: Peer
    kind: str
    future: asyncio.Future


class Relay:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.hub_ws: Peer | None = None
        self.apps: set[Peer] = set()
        self.snapshot: dict | None = None
        self.last_seen = 0.0
        self.rev = 0
        self.epoch = uuid.uuid4().hex
        self.pending: dict[str, Pending] = {}
        self._was_ready = False

    def authorized(self, headers, role: str) -> bool:
        token = self.settings.hub_token if role == 'hub' else self.settings.app_token
        return hmac.compare_digest(headers.get('authorization', '').encode(), ('Bearer ' + token).encode())

    def ready(self) -> bool:
        return bool(self.hub_ws is not None and not self.hub_ws.stop.is_set() and self.snapshot is not None
                    and self.snapshot['status'] == 'online' and time.monotonic() - self.last_seen < 25)

    def state(self) -> dict:
        online = self.ready()
        snapshot = dict(self.snapshot, status='offline') if self.snapshot is not None and not online else self.snapshot
        return {'type': 'telemetry', 'online': online, 'snapshot': snapshot,
                'revision': self.rev, 'epoch': self.epoch}

    def broadcast(self):
        state = self.state()
        for peer in tuple(self.apps):
            if not peer.put(state):
                self.apps.discard(peer)

    def update(self, snapshot: Snapshot):
        if snapshot.hub_id != self.settings.hub_id:
            raise ValueError('hub_id mismatch')
        self.snapshot = snapshot.model_dump()
        self.last_seen = time.monotonic()
        self.rev += 1
        self._was_ready = self.ready()
        self.broadcast()

    def hub_down(self, peer: Peer):
        if self.hub_ws is not peer:
            return
        self.hub_ws = None
        self._was_ready = False
        self.rev += 1
        for p in tuple(self.pending.values()):
            if not p.future.done():
                p.future.set_result({'ok': False, 'error': 'hub disconnected; outcome unknown'})
        self.broadcast()

    async def watchdog(self):
        while True:
            await asyncio.sleep(.25)
            if self._was_ready and not self.ready():
                self._was_ready = False
                self.rev += 1
                self.broadcast()

    async def request(self, kind: str, payload: dict, timeout: float):
        if not self.ready():
            return {'ok': False, 'error': 'hub offline'}
        if len(self.pending) >= 16:
            return {'ok': False, 'error': 'hub busy'}
        peer = self.hub_ws
        assert peer is not None
        rid = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[rid] = Pending(peer, kind, future)
        try:
            if not peer.put({'type': kind, 'request_id': rid, 'expires_at': time.time() + timeout, **payload}):
                return {'ok': False, 'error': 'hub busy'}
            return await asyncio.wait_for(future, timeout)
        except TimeoutError:
            return {'ok': False, 'error': 'request timed out; outcome unknown'}
        finally:
            self.pending.pop(rid, None)

    def result(self, peer: Peer, msg: HubResult):
        p = self.pending.get(msg.request_id)
        if not p or p.peer is not peer or p.future.done():
            return
        if not msg.ok:
            outcome = {'ok': False, 'error': (msg.error or 'hub error')[:300]}
        elif p.kind == 'command':
            outcome = {'ok': True}
        else:
            try:
                outcome = {'ok': True, 'result': VoiceResult.model_validate(msg.result).model_dump()}
            except ValueError:
                outcome = {'ok': False, 'error': 'invalid hub response'}
        p.future.set_result(outcome)


def reject_constant(value):
    raise ValueError('nonfinite JSON number')


def finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError('nonfinite JSON number')
    return number


async def read_body(req: Request, limit: int) -> bytes:
    raw = bytearray()
    async for chunk in req.stream():
        if len(raw) + len(chunk) > limit:
            raise HTTPException(413, 'Request too large')
        raw.extend(chunk)
    return bytes(raw)


def create_app(settings: Settings | None = None):
    r = Relay(settings or Settings.env())

    @asynccontextmanager
    async def lifespan(app):
        task = asyncio.create_task(r.watchdog())
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.state.relay = r

    def auth(req):
        if not r.authorized(req.headers, 'app'):
            raise HTTPException(401, 'Unauthorized')

    def content_type(req, expected):
        if req.headers.get('content-type', '').split(';')[0].strip().lower() != expected:
            raise HTTPException(415, f'Expected {expected}')

    @app.get('/healthz')
    async def health():
        return {'ok': True}

    @app.get('/state')
    async def state(req: Request):
        auth(req)
        return r.state()

    async def forward(kind, payload, timeout):
        result = await r.request(kind, payload, timeout)
        if not result['ok']:
            raise HTTPException(503, result['error'])
        return result['result']

    @app.post('/voice')
    async def voice(req: Request):
        auth(req)
        content_type(req, 'audio/wav')
        raw = await read_body(req, MAX_WAV)
        try:
            validate_wav(raw)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return await forward('voice', {'audio_wav_b64': base64.b64encode(raw).decode()}, 65)

    @app.post('/assistant')
    async def assistant(req: Request):
        auth(req)
        content_type(req, 'application/json')
        raw = await read_body(req, 8192)
        try:
            item = TextRequest.model_validate_json(raw)
        except ValueError as exc:
            raise HTTPException(422, 'Invalid assistant request') from exc
        return await forward('assistant', {'text': item.text}, 25)

    @app.websocket('/ws/{role}')
    async def websocket(socket: WebSocket, role: str):
        if role not in ('hub', 'app') or not r.authorized(socket.headers, role):
            await socket.close(code=1008)
            return
        await socket.accept()
        peer = Peer(socket)
        jobs: set[asyncio.Task] = set()
        if role == 'hub':
            old = r.hub_ws
            if old:
                r.hub_down(old)
                old.drop(1001)
            r.hub_ws = peer
            r.last_seen = 0.0  # new connection requires fresh telemetry
        else:
            r.apps.add(peer)
            peer.put(r.state())

        async def command(cmd):
            result = await r.request('command', {'command': cmd.model_dump()}, 12)
            peer.put({'type': 'result', 'command_id': cmd.command_id, **result})

        async def reader():
            while True:
                raw = await socket.receive_text()
                if len(raw.encode()) > MAX_WS:
                    peer.drop(1009)
                    return
                msg = json.loads(raw, parse_constant=reject_constant, parse_float=finite_float)
                if not isinstance(msg, dict):
                    raise ValueError('expected object')
                if role == 'hub':
                    if r.hub_ws is not peer:
                        return
                    if msg.get('type') == 'telemetry':
                        r.update(Telemetry.model_validate(msg).snapshot)
                    elif msg.get('type') == 'result':
                        r.result(peer, HubResult.model_validate(msg))
                    else:
                        raise ValueError('invalid hub message')
                else:
                    cmd = Command.model_validate(msg)
                    if len(jobs) >= 16 or len(r.pending) >= 16:
                        peer.put({'type': 'result', 'command_id': cmd.command_id, 'ok': False, 'error': 'hub busy'})
                    else:
                        job = asyncio.create_task(command(cmd))
                        jobs.add(job)
                        job.add_done_callback(jobs.discard)

        tasks = [asyncio.create_task(reader()), asyncio.create_task(peer.writer()), asyncio.create_task(peer.stop.wait())]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except WebSocketDisconnect:
            pass
        except (ValueError, TypeError, KeyError):
            peer.drop(1008)
        except (RuntimeError, OSError):
            peer.drop(1011)
        finally:
            if role == 'hub':
                r.hub_down(peer)
            else:
                r.apps.discard(peer)
            pending_tasks = [*tasks, *jobs]
            for task in pending_tasks:
                task.cancel()
            await asyncio.gather(*pending_tasks, return_exceptions=True)
            with suppress(Exception):
                await asyncio.wait_for(socket.close(code=peer.close_code), 2)

    return app
