from __future__ import annotations
import base64, binascii, io, wave
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator

DEVICES = {'device1': ('Bedroom Light','light'), 'device2': ('Balcony Light','light'), 'device3': ('Kitchen Light','light'), 'device4': ('Bedroom Fan','fan'), 'device5': ('Living Room Light','light')}
MAX_WAV = 32_000 * 30 + 4096
MAX_WS = 3_000_000
class Model(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False)
class Temperature(Model):
    value: float | None = Field(ge=-40, le=80)
    unit: Literal['°C']
class Humidity(Model):
    value: float | None = Field(ge=0, le=100)
    unit: Literal['%']
class Gas(Model):
    value: float | None = Field(ge=0)
    unit: Literal['ppm']
    alert: StrictBool
class Motion(Model):
    detected: StrictBool | None
class Sensors(Model):
    temperature: Temperature
    humidity: Humidity
    gas: Gas
    motion: Motion
class Actuator(Model):
    name: str
    state: StrictBool | None
    type: Literal['light','fan']
    wireless: StrictBool
class Snapshot(Model):
    hub_id: str
    status: Literal['online','offline']
    timestamp: float
    sensors: Sensors
    actuators: dict[str, Actuator]
    hub_ip: str | None
    voice_state: Literal['idle','listening','recording','processing','executing','speaking']
    firmware_version: str | None
    @field_validator('actuators')
    @classmethod
    def exact_devices(cls, v):
        if set(v) != set(DEVICES): raise ValueError('exactly five device IDs required')
        for key,(name,kind) in DEVICES.items():
            if v[key].name != name or v[key].type != kind or v[key].wireless != (key=='device2'):
                raise ValueError('device metadata mismatch')
        return v
class Command(Model):
    command_id: str = Field(min_length=1,max_length=100,pattern=r'^[a-zA-Z0-9_-]+$')
    target_device: Literal['device1','device2','device3','device4','device5']
    action: Literal['turn_on','turn_off','toggle']
class TextRequest(Model):
    text: str = Field(min_length=1, max_length=1000, strict=True)
    @field_validator("text")
    @classmethod
    def nonblank(cls, value):
        if not value.strip(): raise ValueError("empty text")
        return value

class VoiceResult(Model):
    transcription: str = Field(max_length=8000)
    action: str = Field(max_length=8000)
    audio_wav_b64: str = Field(max_length=1_400_000)
    @field_validator('audio_wav_b64')
    @classmethod
    def audio(cls,v):
        try: raw=base64.b64decode(v,validate=True)
        except (ValueError,binascii.Error): raise ValueError('invalid base64 audio')
        return v

def validate_wav(raw: bytes, *, input_audio=True):
    if len(raw)>MAX_WAV: raise ValueError('audio too large')
    try:
        with wave.open(io.BytesIO(raw),'rb') as f:
            if f.getcomptype()!='NONE' or f.getsampwidth()!=2 or f.getnchannels()!=1: raise ValueError('expected mono PCM16 WAV')
            if (input_audio and f.getframerate()!=16000) or not 8000<=f.getframerate()<=48000: raise ValueError('unsupported sample rate')
            if not (f.getframerate() if input_audio else 1)<=f.getnframes()<=f.getframerate()*30: raise ValueError('invalid duration')
            if len(f.readframes(f.getnframes()))!=f.getnframes()*2: raise ValueError('truncated WAV')
    except (wave.Error, EOFError, OSError) as e: raise ValueError('invalid WAV') from e
