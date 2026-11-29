import asyncio
import base64
import io
import time
import wave

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect as sync_connect
import json, os, socket, subprocess, sys
import httpx
from contextlib import contextmanager
from backend.protocol import DEVICES, MAX_WAV, Snapshot, validate_wav
from backend.relay import Peer, Relay, Settings, create_app

APP = 'a' * 40
HUB = 'b' * 40
AH = {'Authorization': 'Bearer ' + APP}
HH = {'Authorization': 'Bearer ' + HUB}


def snapshot():
    return {'hub_id': 'home_hub_01', 'status': 'online', 'timestamp': time.time(), 'hub_ip': None,
            'voice_state': 'idle', 'firmware_version': None,
            'sensors': {'temperature': {'value': None, 'unit': '°C'},
                        'humidity': {'value': None, 'unit': '%'},
                        'gas': {'value': None, 'unit': 'ppm', 'alert': False}, 'motion': {'detected': None}},
            'actuators': {k: {'name': v[0], 'type': v[1], 'state': None, 'wireless': k == 'device2'} for k,v in DEVICES.items()}}


def wav(seconds=1, rate=16000, channels=1):
    f = io.BytesIO()
    with wave.open(f, 'wb') as w:
        w.setparams((channels, 2, rate, 0, 'NONE', ''))
        w.writeframes(b'\0\0' * int(seconds * rate) * channels)
    return f.getvalue()


class LiveClient:
    def __init__(self,url):
        self.url=url
        self.http=httpx.Client(base_url=url,timeout=5)
    def get(self,*args,**kwargs):return self.http.get(*args,**kwargs)
    def post(self,*args,**kwargs):return self.http.post(*args,**kwargs)
    @contextmanager
    def websocket_connect(self,path,headers):
        with sync_connect(self.url.replace('http','ws')+path,additional_headers=dict(headers),close_timeout=1) as ws:
            class Socket:
                def send_json(self,msg):ws.send(json.dumps(msg))
                def receive_json(self):return json.loads(ws.recv(timeout=5))
            yield Socket()

@pytest.fixture
def client():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
    url=f'http://127.0.0.1:{port}'
    proc=subprocess.Popen([sys.executable,'-m','uvicorn','backend.main:app','--host','127.0.0.1','--port',str(port),'--workers','1','--ws-max-size','3000000'],env={**os.environ,'HUB_TOKEN':HUB,'APP_TOKEN':APP,'HUB_ID':'home_hub_01'},stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    c=LiveClient(url)
    try:
        for _ in range(100):
            if proc.poll() is not None:raise RuntimeError('server exited')
            try:
                if c.get('/healthz').status_code==200:break
            except httpx.TransportError:pass
            time.sleep(.05)
        else:raise RuntimeError('server not ready')
        yield c
    finally:
        c.http.close();proc.terminate();proc.wait(timeout=10)


def online(hub, app=None):
    hub.send_json({'type':'telemetry','snapshot':snapshot()})
    if app:
        assert app.receive_json()['online'] is True


def test_auth(client):
    assert client.get('/healthz').json() == {'ok':True}
    for p in ['/docs','/redoc','/openapi.json']:
        assert client.get(p).status_code == 404
    for h in ({}, HH):
        assert client.get('/state', headers=h).status_code == 401
        assert client.post('/voice', headers=h).status_code == 401
        assert client.post('/assistant', headers=h).status_code == 401
    for p,h in [('/ws/app', HH),('/ws/hub',AH)]:
        with pytest.raises(InvalidStatus):
            with client.websocket_connect(p,headers=h): pass
    with pytest.raises(ValueError): Settings('x',APP,APP)


def test_broadcast_and_disconnect(client):
    with client.websocket_connect('/ws/app',headers=AH) as app:
        first=app.receive_json();assert first['snapshot'] is None
        with client.websocket_connect('/ws/hub',headers=HH) as hub:
            online(hub,app)
            assert client.get('/state',headers=AH).json()['online']
        offline=app.receive_json();assert not offline['online'];assert offline['revision']==2
        assert offline['snapshot']['status']=='offline';assert offline['epoch']==first['epoch']


def test_raw_command(client):
    with client.websocket_connect('/ws/app',headers=AH) as app,client.websocket_connect('/ws/hub',headers=HH) as hub:
        app.receive_json();online(hub,app)
        cmd={'command_id':'cmd_1','target_device':'device2','action':'turn_off'}
        app.send_json(cmd);msg=hub.receive_json();assert msg['type']=='command' and msg['command']==cmd
        assert 0 < msg['expires_at']-time.time() <= 12
        hub.send_json({'type':'result','request_id':msg['request_id'],'ok':True,'result':{}})
        assert app.receive_json()=={'type':'result','command_id':'cmd_1','ok':True}


def test_inflight_disconnect(client):
    with client.websocket_connect('/ws/app',headers=AH) as app:
        app.receive_json()
        with client.websocket_connect('/ws/hub',headers=HH) as hub:
            online(hub,app)
            app.send_json({'command_id':'cmd_1','target_device':'device1','action':'toggle'})
            hub.receive_json()
        messages=[app.receive_json(),app.receive_json()]
        assert any(m.get('error')=='hub disconnected; outcome unknown' for m in messages)
        assert any(m.get('online') is False for m in messages)


def test_voice_validation(client):
    h={**AH,'Content-Type':'audio/wav'}
    for audio in (b'bad',wav(.1),wav(1,8000),wav(1,16000,2)):
        assert client.post('/voice',headers=h,content=audio).status_code==422
    assert client.post('/voice',headers=h,content=b'0'*(MAX_WAV+1)).status_code==413
    assert client.post('/voice',headers=h,content=wav()).status_code==503
    assert client.post('/assistant',headers=AH,json={'text':'  '}).status_code==422


@pytest.mark.parametrize('endpoint,kind,kwargs,timeout',[('/voice','voice',{'content':wav(),'headers':{**AH,'Content-Type':'audio/wav'}},65),('/assistant','assistant',{'json':{'text':'hello'},'headers':AH},25)])
def test_forward(endpoint,kind,kwargs,timeout):
    import os, socket, subprocess, sys, json
    import httpx
    from websockets.asyncio.client import connect
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0)); port=sock.getsockname()[1]
    url=f'http://127.0.0.1:{port}'
    proc=subprocess.Popen([sys.executable,'-m','uvicorn','backend.main:app','--host','127.0.0.1','--port',str(port),'--workers','1','--ws-max-size','3000000'],env={**os.environ,'HUB_TOKEN':HUB,'APP_TOKEN':APP,'HUB_ID':'home_hub_01'},stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    async def run():
        async with httpx.AsyncClient() as c,connect(url.replace('http','ws')+'/ws/app',additional_headers=AH) as app,connect(url.replace('http','ws')+'/ws/hub',additional_headers=HH) as hub:
            await app.recv();await hub.send(json.dumps({'type':'telemetry','snapshot':snapshot()}));assert json.loads(await app.recv())['online']
            future=asyncio.create_task(c.post(url+endpoint,**kwargs));msg=json.loads(await asyncio.wait_for(hub.recv(),5));assert msg['type']==kind
            assert 0<msg['expires_at']-time.time()<=timeout
            if kind=='voice':assert base64.b64decode(msg['audio_wav_b64'])==wav()
            else:assert msg['text']=='hello'
            answer={'transcription':'hello','action':'ok','audio_wav_b64':base64.b64encode(wav(1,16000,2)).decode()}
            await hub.send(json.dumps({'type':'result','request_id':msg['request_id'],'ok':True,'result':answer}))
            resp=await future;assert resp.status_code==200;assert resp.json()==answer
    try:
        for _ in range(100):
            if proc.poll() is not None:raise RuntimeError('server exited')
            try:
                if httpx.get(url+'/healthz',timeout=.2).status_code==200:break
            except httpx.TransportError:pass
            time.sleep(.05)
        else:raise RuntimeError('server did not start')
        asyncio.run(run())
    finally:
        proc.terminate();proc.wait(timeout=10)


def test_strict_snapshot():
    s=snapshot();Snapshot.model_validate(s)
    for key in ['hub_ip','voice_state','firmware_version']:
        bad=dict(s);bad.pop(key)
        with pytest.raises(ValueError):Snapshot.model_validate(bad)
    s['sensors']['temperature']['value']=float('nan')
    with pytest.raises(ValueError):Snapshot.model_validate(s)
    s=snapshot();s['actuators']['device1']['wireless']=True
    with pytest.raises(ValueError):Snapshot.model_validate(s)
    s=snapshot();s['extra']=1
    with pytest.raises(ValueError):Snapshot.model_validate(s)


def test_queue_and_pending_limit():
    async def run():
        r=Relay(Settings('home_hub_01',HUB,APP));p=Peer(None);r.hub_ws=p;r.update(Snapshot.model_validate(snapshot()))
        tasks=[asyncio.create_task(r.request('command',{},10)) for _ in range(16)]
        await asyncio.sleep(0);assert len(r.pending)==16
        assert (await r.request('command',{},1))['error']=='hub busy'
        r.hub_down(p);assert all(not x['ok'] for x in await asyncio.gather(*tasks))
        q=Peer(None)
        for _ in range(32):assert q.put({})
        assert not q.put({}) and q.close_code==1013
    asyncio.run(run())


def test_stale_and_replacement(client):
    # Stale watchdog is verified separately with a controlled monotonic age.
    with client.websocket_connect('/ws/app',headers=AH) as app,client.websocket_connect('/ws/hub',headers=HH) as hub:
        app.receive_json();online(hub,app)
        with client.websocket_connect('/ws/hub',headers=HH) as hub2:
            assert app.receive_json()['online'] is False
            assert not client.get('/state',headers=AH).json()['online']
            online(hub2,app)


def test_stale_watchdog():
    async def run():
        r=Relay(Settings('home_hub_01',HUB,APP));p=Peer(None);a=Peer(None);r.hub_ws=p;r.apps.add(a)
        r.update(Snapshot.model_validate(snapshot()));assert (await a.queue.get())['online']
        r.last_seen=time.monotonic()-26
        task=asyncio.create_task(r.watchdog())
        try: assert not (await asyncio.wait_for(a.queue.get(),1))['online']
        finally:
            task.cancel();await asyncio.gather(task,return_exceptions=True)
    asyncio.run(run())
