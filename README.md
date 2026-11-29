# SmartHome v4 — app cloud relay

Standalone FastAPI service implementing the supplied v4 protocol. No home firmware, API keys, AI libraries, audio caches or GPU code are included. The uploaded original home project is not modified. The separately distributed mobile migration patch must be used only after both configured endpoints speak this protocol.

## Run locally (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:HUB_ID='home_hub_01'
$env:HUB_TOKEN=(python -c "import secrets; print(secrets.token_urlsafe(48))")
$env:APP_TOKEN=(python -c "import secrets; print(secrets.token_urlsafe(48))")
python -m uvicorn backend.main:app --host 127.0.0.1 --port 8000 --workers 1 --ws-max-size 3000000
```

Save both distinct tokens privately. Configure the home connector with HUB_TOKEN and mobile app with APP_TOKEN. The .env.example is a template only; Uvicorn can load a local .env with --env-file .env (never commit it). GET /healthz returns process health; authenticated /state indicates actual home readiness.

## Render / Docker

Use Docker runtime and supplied render.yaml, which explicitly selects the free plan, Singapore region, and one instance. Supply HUB_TOKEN and APP_TOKEN through host secrets. Deploy exactly one instance, one worker. Use HTTPS/WSS in production. No Groq credentials belong here. No public home IP or router forwarding is necessary. Free hosts may sleep or restart; state cache is volatile. Use an independent local alarm for gas/smoke; this server is not an emergency notification service.

## Protocol

- GET /state: app token, telemetry envelope with revision and startup epoch. Offline retains last snapshot with status offline. Null readings remain null.
- WS /ws/hub: hub token, sends exact telemetry snapshots and result messages. On reconnect new telemetry is required. Send telemetry on changes and at least every 10 seconds. Disconnect completes in-flight requests with unknown outcome. A stale watchdog broadcasts offline after 25 seconds.
- WS /ws/app: app token; send raw { "command_id":"cmd_1", "target_device":"device1", "action":"turn_off" }. Receive { "type":"result", "command_id":"cmd_1", "ok":true } (error included on failure). No automatic retry.
- POST /voice: app token, raw audio/wav mono PCM16 16 kHz, 1–30 s; 65 s request deadline.
- POST /assistant: app token, JSON {"text":"..."}; 25 s deadline.
- Successful voice/text reply fields: transcription, action, audio_wav_b64. Base64 checked; stereo returned TTS permitted. Empty audio may represent no spoken response.
- All hub requests include unique request_id and Unix epoch expires_at. Home server MUST reject expired requests before actuation, serialize commands per device, deduplicate command IDs as appropriate, verify actual MCU-reported states before success, and publish telemetry before the success result. Relay never assumes device state from a command or LLM reply.

## Testing

pip install pytest==9.0.2 then python -m pytest -q. Tests use actual localhost Uvicorn/WebSocket/HTTP plus in-process tests for bounds and watchdog. No live ESP32 or Groq testing performed. Single-household shared app token, no account-level RBAC, rate limiting at gateway, persistent storage, background push notifications, or high availability; add these for wider production exposure. Use private deployment and protect tokens.
