from __future__ import annotations

import asyncio
import aiohttp
import hashlib
import json
import logging
import os
import random
import ssl
import time
import aiofiles

from aiomqtt import Client, MqttError

from homeassistant.components.light import (
    ATTR_BRIGHTNESS,
    ATTR_EFFECT,
    ATTR_RGB_COLOR,
    ATTR_RGBW_COLOR,
    ATTR_COLOR_TEMP_KELVIN,
    LightEntity,
    ColorMode,
    LightEntityFeature,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import (
    DOMAIN,
    LOGIN_URL,
    FAMILY_LIST_URL,
    USER_PROFILE_URL,
    DEVICE_LIST_URL,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------
# MQTT wrapper (aiomqtt)
# ---------------------------
class MQTTClientWrapper:
    def __init__(self, host: str, port: int, ssl_context: ssl.SSLContext, client_id: str):
        self.host = host
        self.port = port
        self.ssl_context = ssl_context
        self.client_id = client_id

        self.client: Client | None = None
        self._message_callback = None

        self._loop_task: asyncio.Task | None = None
        self._pending_subscriptions: list[str] = []
        self._pending_messages: list[tuple[str, str]] = []

    def set_message_callback(self, callback):
        self._message_callback = callback

    async def connect(self) -> None:
        if self._loop_task and not self._loop_task.done():
            return
        self._loop_task = asyncio.create_task(self._connect_and_run())

    async def disconnect(self) -> None:
        if self._loop_task:
            self._loop_task.cancel()
            try:
                await self._loop_task
            except asyncio.CancelledError:
                pass
            self._loop_task = None
        self.client = None

    async def subscribe(self, topic: str) -> None:
        if self.client:
            await self.client.subscribe(topic, qos=1)
            return

        if topic not in self._pending_subscriptions:
            self._pending_subscriptions.append(topic)

        if not self._loop_task or self._loop_task.done():
            await self.connect()

    async def publish(self, topic: str, payload: str) -> None:
        if self.client:
            await self.client.publish(topic, payload, qos=1)
            return

        self._pending_messages.append((topic, payload))
        self._pending_messages = self._pending_messages[-200:]  # cap queue
        if not self._loop_task or self._loop_task.done():
            await self.connect()

    async def _connect_and_run(self) -> None:
        backoff = 1
        max_backoff = 60

        while True:
            try:
                async with Client(
                    hostname=self.host,
                    port=self.port,
                    identifier=self.client_id,
                    tls_context=self.ssl_context,
                    clean_session=True,
                    keepalive=30,
                ) as client:
                    self.client = client
                    _LOGGER.info("MQTT connected to %s:%s", self.host, self.port)

                    # resubscribe
                    for topic in list(self._pending_subscriptions):
                        try:
                            await client.subscribe(topic, qos=1)
                            _LOGGER.debug("MQTT subscribed: %s", topic)
                        except Exception as e:
                            _LOGGER.warning("MQTT subscribe failed (%s): %s", topic, e)
                    self._pending_subscriptions.clear()

                    # flush pending
                    for topic, payload in list(self._pending_messages):
                        try:
                            await client.publish(topic, payload, qos=1)
                        except Exception as e:
                            _LOGGER.warning("MQTT publish failed (%s): %s", topic, e)
                    self._pending_messages.clear()

                    backoff = 1

                    async for message in client.messages:
                        if self._message_callback:
                            await self._message_callback(message)

            except asyncio.CancelledError:
                break
            except MqttError as e:
                _LOGGER.error("MQTT error (retry in %ss): %s", backoff, e)
            except Exception as e:
                _LOGGER.error("MQTT unexpected error (retry in %ss): %s", backoff, e)
            finally:
                self.client = None

            await asyncio.sleep(backoff)
            backoff = min(max_backoff, backoff * 2)


# ---------------------------
# API helpers
# ---------------------------
async def async_login(session: aiohttp.ClientSession, account: str, password: str, mac: str, language="it", fcm_token=""):
    timestamp = str(int(time.time()))
    payload = {
        "platform": "2",
        "account": account,
        "password": password,
        "mac": mac,
        "timestamp": timestamp,
        "language": language,
        "fcmToken": fcm_token,
    }
    headers = {
        "Content-Type": "application/json",
        "App-Version": "1.0.9.202",
        "Device-Model": "custom_integration",
        "Device-System": "custom",
        "GMT": "+0",
        "Host": "api-eu-iot.lepro.com",
        "Language": language,
        "Platform": "2",
        "Screen-Size": "1536*2048",
        "Slanguage": language,
        "Timestamp": timestamp,
        "User-Agent": "LE/1.0.9.202 (Custom Integration)",
    }

    async with session.post(LOGIN_URL, json=payload, headers=headers) as resp:
        if resp.status != 200:
            _LOGGER.error("Login failed with status %s", resp.status)
            return None
        data = await resp.json()
        if data.get("code") != 0:
            _LOGGER.error("Login failed: %s", data.get("msg"))
            return None
        return data.get("data", {}).get("token")



async def download_cert_file(session, url, path, headers):
    """Download a PEM file async without blocking HA event loop."""
    async with session.get(url, headers=headers) as resp:
        resp.raise_for_status()
        data = await resp.read()

    async with aiofiles.open(path, "wb") as f:
        await f.write(data)

def create_ssl_context(root_ca_path: str, client_cert_path: str, keyfile_path: str) -> ssl.SSLContext:
    context = ssl.create_default_context()
    context.load_verify_locations(cafile=root_ca_path)
    context.load_cert_chain(certfile=client_cert_path, keyfile=keyfile_path)
    return context


# ---------------------------
# Entities
# ---------------------------
class LeproLedLight(LightEntity):
    # Effects
    EFFECT_SOLID = "solid"
    EFFECT_BREATH = "breath"
    EFFECT_FLASH = "flash"
    EFFECT_WAVE1 = "wave_1"
    EFFECT_WAVE2 = "wave_2"
    EFFECT_WAVE3 = "wave_3"
    EFFECT_WAVE4 = "wave_4"
    EFFECT_LASER1 = "laser_1"
    EFFECT_LASER2 = "laser_2"
    EFFECT_LASER3 = "laser_3"
    EFFECT_LASER4 = "laser_4"

    SPECIAL_EFFECT_TO_D60_PREFIX = {
        EFFECT_FLASH: "2000064",
        EFFECT_WAVE1: "2010064",
        EFFECT_WAVE2: "2020064",
        EFFECT_WAVE3: "2030064",
        EFFECT_WAVE4: "2040064",
        EFFECT_LASER1: "2050064",
        EFFECT_LASER2: "2060064",
        EFFECT_LASER3: "2070064",
        EFFECT_LASER4: "2080064",
    }
    SPECIAL_EFFECTS = set(SPECIAL_EFFECT_TO_D60_PREFIX.keys())
# ------  __init__ -----------------
    def __init__(self, device: dict, mqtt_client: MQTTClientWrapper, entry_id: str):
        self._device = device
        self._mqtt_client = mqtt_client
        self._entry_id = entry_id

        self._detect_capabilities_from_device(device)

        self._did = str(device["did"])
        self._attr_name = device.get("name", f"Lepro {self._did}")
        self._attr_has_entity_name = False

        self._attr_unique_id = self._did
        self._attr_device_info = {
            "identifiers": {(DOMAIN, self._did)},
            "name": self._attr_name,
            "manufacturer": "Lepro",
            "model": device.get("series", "Lepro LED"),
        }

        self._is_on = bool(device.get("switch", 0))
        self._mode = device.get("d2", 2)

        self._effect = self.EFFECT_SOLID
        self._speed = 50
        self._sensitivity = 50
        self._segment_colors = [(255, 255, 255)] * 25

        self._brightness = self._map_device_brightness(device.get("d3", 1000)) # "d52"

        if "d50" in device:
            self._parse_d50(device["d50"])
        if "d60" in device:
            sens, parsed_effect = self._parse_d60(device["d60"])
            self._sensitivity = sens
            if parsed_effect:
                self._effect = parsed_effect

        self._attr_supported_features = LightEntityFeature.EFFECT
        self._attr_min_color_temp_kelvin = 2000
        self._attr_max_color_temp_kelvin = 6500
        self._attr_color_temp_kelvin = None
        self._attr_rgbw_color = None

        self._attr_supported_color_modes = {ColorMode.RGB, ColorMode.RGBW, ColorMode.COLOR_TEMP}
        self._attr_color_mode = ColorMode.RGB

        self._attr_effect_list = [
            self.EFFECT_SOLID,
            self.EFFECT_BREATH,
            # keep others hidden until verified
        ]
        self._attr_rgb_color = self._segment_colors[0]
    ##########################################################################

    # --- HA properties ---
    @property
    def is_on(self):
        return self._is_on

    @property
    def brightness(self):
        return self._brightness

    @property
    def effect(self):
        return self._effect

    # --- utils ---
    def _map_device_brightness(self, device_brightness):
        """T1: device d3 (10..960) -> HA 0..255"""
        try:
            v = int(device_brightness)
            v = max(10, min(960, v))
            return int(round((v - 10) * 255 / (960 - 10)))
        except Exception:
            return 255

    def _map_ha_brightness(self, ha_brightness):
        """T1: HA 0..255 -> device d3 (10..960)"""
        try:
            b = int(ha_brightness)
            b = max(0, min(255, b))
            return int(round(10 + (b * (960 - 10) / 255)))
        except Exception:
            return 960
    
    def _rgbw_to_rgb(self, rgbw):
        r, g, b, w = [int(x) for x in rgbw]
        return (min(255, r + w), min(255, g + w), min(255, b + w))

    def _kelvin_to_rgb_fallback(self, kelvin: int):
        # Pure fallback for UI only (not protocol!)
        kelvin = max(2000, min(6500, int(kelvin)))
        # crude warm<->cold mapping:
        t = (kelvin - 2000) / (6500 - 2000)
        r = int(255)
        g = int(180 + 75 * t)
        b = int(80 + 175 * t)
        return (max(0, min(255, r)), max(0, min(255, g)), max(0, min(255, b)))

    def _parse_d60(self, d60_str):
        try:
            if not d60_str or len(d60_str) < 9:
                return 50, None
            prefix = d60_str[0:7]
            sens_hex = d60_str[7:9]
            sens_val = int(sens_hex, 16) if sens_hex else 0
            MAX_HEX = 0x63  # 99
            sens_percent = max(0, min(100, int(round(sens_val * 100 / MAX_HEX))))
            prefix_map = {v: k for k, v in self.SPECIAL_EFFECT_TO_D60_PREFIX.items()}
            return sens_percent, prefix_map.get(prefix)
        except Exception:
            return 50, None
    
    # ---------- helpers (LeproLedLight class) ----------

    def _detect_capabilities_from_device(self, device: dict) -> None:
        """Initial capability guess based on API device metadata."""
        series = (device.get("series") or "").upper()
        self._cap = {
            "model_hint": series,
            "supports_t1_cct": ("T1" in series),   # hint only, may be wrong
            "supports_segments": ("S1-5" in series),
        }

    def _update_capabilities_from_rx(self, d: dict) -> None:
        """Upgrade capabilities based on observed runtime keys."""
        if "d3" in d or "d4" in d:
            self._cap["supports_t1_cct"] = True

    
    def _ha_brightness_to_d3(self, ha_brightness: int) -> int:
        """HA 0..255 -> Lepro T1 d3 10..1000 (App minimum observed is 10)."""
        ha_brightness = max(0, min(255, int(ha_brightness)))
        if ha_brightness <= 0:
            return 10
        return max(10, min(1000, int(round(ha_brightness * 1000 / 255))))

    def _kelvin_to_d4(self, kelvin: int) -> int:
        """
        Kelvin 2000..6500 -> Lepro T1 d4 10..990
        Observed:
        warm end  -> d4 ~ 10
        cold end  -> d4 ~ 990
        mid       -> d4 ~ 510
        """
        k_min = int(getattr(self, "_attr_min_color_temp_kelvin", 2000) or 2000)
        k_max = int(getattr(self, "_attr_max_color_temp_kelvin", 6500) or 6500)
        kelvin = max(k_min, min(k_max, int(kelvin)))

        d4_warm = 10
        d4_cold = 990

        # 2000K (warm) -> 10 ; 6500K (cold) -> 990
        frac = (kelvin - k_min) / float(k_max - k_min) if (k_max - k_min) else 0.0
        d4 = int(round(d4_warm + frac * (d4_cold - d4_warm)))
        return max(min(d4_warm, d4_cold), min(max(d4_warm, d4_cold), d4))

    # --- commands ---
    # ---------- async_turn_on -------
    async def async_turn_on(self, **kwargs):
        # Parse parameters
        ct_k = kwargs.get(ATTR_COLOR_TEMP_KELVIN)  # Kelvin only (no deprecated mired)

        brightness = int(kwargs.get(ATTR_BRIGHTNESS, self._brightness))
        brightness = max(0, min(255, brightness))

        effect = kwargs.get(ATTR_EFFECT, self._effect)

        has_rgb = ATTR_RGB_COLOR in kwargs
        has_rgbw = ATTR_RGBW_COLOR in kwargs
        has_ct = ct_k is not None
        has_effect = ATTR_EFFECT in kwargs

        _LOGGER.debug(
            "TURN_ON parsed: ct_k=%s has_ct=%s brightness=%s effect=%s rgb=%s rgbw=%s",
            ct_k, has_ct, kwargs.get(ATTR_BRIGHTNESS), kwargs.get(ATTR_EFFECT),
            kwargs.get(ATTR_RGB_COLOR), kwargs.get(ATTR_RGBW_COLOR),
        )

        # Update local state
        self._is_on = True
        self._brightness = brightness

        # Case 1: only "turn on" / brightness -> keep your existing behavior (d52 path)
        # (This is what you already had working for normal ON from HA.)
        if not (has_rgb or has_rgbw or has_ct or has_effect):
            payload = {
                "d1": 1,
                "d3": self._map_ha_brightness(self._brightness),# "d52"
            }
            _LOGGER.debug("TURN_ON simple -> payload=%s", payload)
            await self._send_mqtt_command(payload)
            self.async_write_ha_state()
            return

       
        # Use d2=0, brightness in d3, temperature in d4.
        if has_ct and not (has_rgb or has_rgbw):
            kelvin = int(ct_k)
            kelvin = max(self._attr_min_color_temp_kelvin, min(self._attr_max_color_temp_kelvin, kelvin))

            d3 = self._ha_brightness_to_d3(self._brightness)
            d4 = self._kelvin_to_d4(kelvin)

            # Update HA-facing state
            self._attr_color_mode = ColorMode.COLOR_TEMP
            self._attr_color_temp_kelvin = kelvin
            self._attr_rgbw_color = None
            # self._attr_rgb_color = self._kelvin_to_rgb(kelvin)  # just UI fallback
            self._segment_colors = [self._attr_rgb_color] * 25

            payload = {
                "d1": 1,
                "d2": 0,     # T1 white/cct mode
                "d3": d3,    # brightness (10..1000)
                "d4": d4,    # warm/cold slider (10..1000)
            }

            _LOGGER.debug("TURN_ON CCT -> kelvin=%s d3=%s d4=%s payload=%s", kelvin, d3, d4, payload)
            await self._send_mqtt_command(payload)
            self.async_write_ha_state()
            return

        # Case 3: RGB / RGBW / Effects -> keep your existing d50/d60 logic
        if has_rgb:
            rgb = tuple(int(c) for c in kwargs.get(ATTR_RGB_COLOR))
            self._attr_color_mode = ColorMode.RGB
            self._attr_rgb_color = rgb
            self._attr_rgbw_color = None
            self._attr_color_temp_kelvin = None
            self._segment_colors = [rgb] * 25

        elif has_rgbw:
            rgbw = tuple(int(c) for c in kwargs.get(ATTR_RGBW_COLOR))
            self._attr_color_mode = ColorMode.RGBW
            self._attr_rgbw_color = rgbw
            self._attr_color_temp_kelvin = None

            rgb = self._rgbw_to_rgb(rgbw)  # UI fallback
            self._attr_rgb_color = rgb
            self._segment_colors = [rgb] * 25

        if has_effect:
            self._effect = effect

        if self._effect in self.SPECIAL_EFFECTS:
            await self._send_special_effect_command(self._effect)
        else:
            await self._send_effect_command()

        self.async_write_ha_state()

        # update segments
        try:
            segments = self.hass.data[DOMAIN][self._entry_id].get("segments", {}).get(self._did, [])
            for seg in segments:
                seg.async_write_ha_state()
        except Exception:
            pass
    ###############################################################################################
    # ---------- async_turn_off -------
    async def async_turn_off(self, **kwargs):
        _LOGGER.debug("TURN_OFF called")
        payload = {"d1": 0}
        _LOGGER.debug("TURN_OFF -> payload=%s", payload)
        await self._send_mqtt_command(payload)
        self._is_on = False
        self.async_write_ha_state()
    ###############################################################################################
    # ---------- _send_mqtt_command -------
    async def _send_mqtt_command(self, payload: dict):
        topic = f"le/{self._did}/prp/set"
        full_payload = {"id": random.randint(0, 1000000000), "t": int(time.time()), "d": payload}
        _LOGGER.debug("TX set topic=%s payload=%s", topic, json.dumps(full_payload, ensure_ascii=False))
        await self._mqtt_client.publish(topic, json.dumps(full_payload))
    ###############################################################################################
    async def _request_state_update(self):
        topic = f"le/{self._did}/prp/get"
        req = {"d": ["d1", "d2", "d3", "d50", "d52", "d60", "online"]} # "d3" added 
        full_payload = {"id": random.randint(0, 1000000000), "t": int(time.time()), **req}
        _LOGGER.debug("TX get topic=%s payload=%s", topic, json.dumps(full_payload, ensure_ascii=False))
        await self._mqtt_client.publish(topic, json.dumps(full_payload))

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        await self._request_state_update()

    async def _send_special_effect_command(self, effect: str):
        prefix = self.SPECIAL_EFFECT_TO_D60_PREFIX.get(effect)
        if not prefix:
            _LOGGER.error("Unknown special effect: %s", effect)
            return

        sens_percent = max(0, min(100, int(round(getattr(self, "_sensitivity", 50)))))
        MAX_HEX = 0x63
        hex_val = max(0, min(MAX_HEX, int(round(sens_percent * MAX_HEX / 100))))
        sens_hex = f"{hex_val:02X}"
        d60_value = f"{prefix}{sens_hex}0000"

        payload = {"d1": 1, "d2": 3, "d60": d60_value, "d3": self._map_ha_brightness(self._brightness)} # "d52"
        await self._send_mqtt_command(payload)

    async def _send_effect_command(self):
        d50_str = self._generate_d50_string()
        payload = {"d1": 1, "d2": 2, "d50": d50_str, "d3": self._map_ha_brightness(self._brightness)} # "d52"
        await self._send_mqtt_command(payload)

    # --- d50 logic (kept as-is, but without numpy) ---
    def _hex_to_speed(self, hex_str: str) -> float:
        code = hex_str.upper()
        if code == "1000":
            return 0.0
        raw = int(code[1:], 16)
        # keep your original mapping idea simple:
        # (If you want exact exp/log version, we can re-add math-based function.)
        return float(max(0, min(100, raw)))

    def _speed_to_hex(self, speed: float) -> str:
        if speed <= 0:
            return "1000"
        raw = int(max(0, min(4095, round(speed))))
        return f"0{raw:03X}"

    def _generate_d50_string(self) -> str:
        # unchanged core idea: compress segment colors to groups
        groups: list[tuple[tuple[int, int, int], int]] = []
        for col in self._segment_colors:
            if not groups:
                groups.append((col, 1))
            elif col == groups[-1][0]:
                groups[-1] = (groups[-1][0], groups[-1][1] + 1)
            else:
                groups.append((col, 1))

        total = sum(cnt for _, cnt in groups)
        if total < 25 and groups:
            last_col, last_cnt = groups[-1]
            groups[-1] = (last_col, last_cnt + (25 - total))
        if sum(cnt for _, cnt in groups) > 25:
            # trim extra
            trimmed = []
            remaining = 25
            for col, cnt in groups:
                if remaining <= 0:
                    break
                use = min(cnt, remaining)
                trimmed.append((col, use))
                remaining -= use
            groups = trimmed

        num_groups = len(groups) if groups else 1
        colors_str = "".join(f"{r:02X}{g:02X}{b:02X}" for (r, g, b), _ in groups) if groups else "FFFFFF"
        lengths_str = "".join(f"{count:04X}" for _, count in groups) if groups else "0019"

        # only SOLID/BREATH exposed currently
        if self._effect == self.EFFECT_BREATH:
            sp = self._speed_to_hex(self._speed)
            effect = "000640000E4" + sp + "0000" + sp + "1664"
        else:
            effect = "000640000E1"

        return f"N01:P1000{num_groups}{colors_str}F21000{num_groups}{lengths_str}U3V3{effect};"

    def _parse_d50(self, d50_str: str) -> None:
        # leave your original parser if you want; currently not needed for cleanup
        # (you can paste your full _parse_d50 here unchanged)
        try:
            # minimal safe fallback: keep as white
            self._segment_colors = [(255, 255, 255)] * 25
            self._attr_rgb_color = (255, 255, 255)
        except Exception as e:
            _LOGGER.error("Error parsing d50: %s", e)


class LeproSegmentLight(LightEntity):
    def __init__(self, parent: LeproLedLight, index: int):
        self._parent = parent
        self._index = index
        self._attr_has_entity_name = True
        self._attr_translation_key = "segment"
        self._attr_unique_id = f"{parent._did}_segment_{str(index+1).rjust(2, '0')}"
        self._attr_device_info = parent._attr_device_info
        self._attr_supported_features = LightEntityFeature.EFFECT
        self._attr_supported_color_modes = parent._attr_supported_color_modes
        self._attr_color_mode = parent._attr_color_mode

    @property
    def translation_placeholders(self) -> dict:
        return {"index": str(self._index + 1).rjust(2, "0")}

    @property
    def is_on(self):
        return self._parent._is_on

    @property
    def brightness(self):
        return self._parent._brightness

    @property
    def effect(self):
        return self._parent._effect

    @property
    def rgb_color(self):
        segs = getattr(self._parent, "_segment_colors", [(255, 255, 255)] * 25)
        return segs[self._index] if len(segs) > self._index else (255, 255, 255)

    @property
    def rgbw_color(self):
        return getattr(self._parent, "_attr_rgbw_color", None)

    @property
    def color_temp_kelvin(self):
        return getattr(self._parent, "_attr_color_temp_kelvin", None)

    async def async_turn_on(self, **kwargs):
        if ATTR_BRIGHTNESS in kwargs:
            self._parent._brightness = int(kwargs[ATTR_BRIGHTNESS])

        new_rgb = None

        if ATTR_RGBW_COLOR in kwargs:
            self._parent._attr_color_mode = ColorMode.RGBW
            self._parent._attr_rgbw_color = tuple(int(c) for c in kwargs[ATTR_RGBW_COLOR])
            new_rgb = self._parent._rgbw_to_rgb(self._parent._attr_rgbw_color)

        elif ATTR_COLOR_TEMP_KELVIN in kwargs:
            kelvin = int(kwargs[ATTR_COLOR_TEMP_KELVIN])
            kelvin = max(self._parent._attr_min_color_temp_kelvin, min(self._parent._attr_max_color_temp_kelvin, kelvin))
            self._parent._attr_color_mode = ColorMode.COLOR_TEMP
            self._parent._attr_color_temp_kelvin = kelvin
            self._parent._attr_rgbw_color = None
            new_rgb = self._parent._kelvin_to_rgb_fallback(kelvin)

        elif ATTR_RGB_COLOR in kwargs:
            self._parent._attr_color_mode = ColorMode.RGB
            new_rgb = tuple(int(c) for c in kwargs[ATTR_RGB_COLOR])
            self._parent._attr_rgbw_color = None
            self._parent._attr_color_temp_kelvin = None

        if new_rgb is not None:
            seg_colors = list(self._parent._segment_colors)
            seg_colors[self._index] = new_rgb
            self._parent._segment_colors = seg_colors
            if self._index == 0:
                self._parent._attr_rgb_color = new_rgb

        if self._parent._effect in self._parent.SPECIAL_EFFECTS:
            await self._parent._send_special_effect_command(self._parent._effect)
        else:
            await self._parent._send_effect_command()

        self._parent.async_write_ha_state()

    async def async_turn_off(self, **kwargs):
        await self._parent.async_turn_off(**kwargs)


# ---------------------------
# Setup entry
# ---------------------------
async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback):
    config = hass.data[DOMAIN][entry.entry_id]
    account = config["account"]
    password = config["password"]
    config_data = dict(config)

    if "persistent_mac" not in config_data:
        mac_hash = hashlib.md5(config_data["account"].encode()).hexdigest()
        config_data["persistent_mac"] = f"02:{mac_hash[0:2]}:{mac_hash[2:4]}:{mac_hash[4:6]}:{mac_hash[6:8]}:{mac_hash[8:10]}"
        hass.config_entries.async_update_entry(entry, data=config_data)
        _LOGGER.info("Generated persistent MAC: %s", config_data["persistent_mac"])

    mac = config_data["persistent_mac"]
    language = config_data.get("language", "it")
    fcm_token = config_data.get("fcm_token", "")

    hass.data[DOMAIN][entry.entry_id] = config_data

    cert_dir = os.path.join(hass.config.config_dir, ".lepro_led")
    os.makedirs(cert_dir, exist_ok=True)

    root_ca_path = os.path.join(cert_dir, f"{entry.entry_id}_root_ca.pem")
    client_cert_path = os.path.join(cert_dir, f"{entry.entry_id}_client_cert.pem")
    keyfile_path = os.path.join(os.path.dirname(__file__), "client_key.pem")

    # --- API calls ---
    async with aiohttp.ClientSession() as session:
        bearer_token = await async_login(session, account, password, mac, language, fcm_token)
        if bearer_token is None:
            _LOGGER.error("Failed to login to Lepro API")
            return

        headers = {
            "Authorization": f"Bearer {bearer_token}",
            "Accept-Encoding": "gzip",
            "App-Version": "1.0.9.202",
            "Device-Model": "custom_integration",
            "Device-System": "custom",
            "GMT": "+0",
            "Host": "api-eu-iot.lepro.com",
            "Language": language,
            "Platform": "2",
            "Screen-Size": "1536*2048",
            "Slanguage": language,
            "User-Agent": "LE/1.0.9.202 (Custom Integration)",
        }

        timestamp = str(int(time.time()))
        headers["Timestamp"] = timestamp

        async with session.get(USER_PROFILE_URL, headers=headers) as resp:
            if resp.status != 200:
                _LOGGER.error("Failed to get user profile")
                return
            user_data = await resp.json()

        mqtt_info = user_data.get("data", {}).get("mqtt")
        if not mqtt_info:
            _LOGGER.error("No mqtt info in user profile response")
            return

        await asyncio.gather(
            download_cert_file(session, mqtt_info["root"], root_ca_path, headers),
            download_cert_file(session, mqtt_info["cert"], client_cert_path, headers),
        )
               

        family_url = FAMILY_LIST_URL.format(timestamp=timestamp)
        async with session.get(family_url, headers=headers) as resp:
            if resp.status != 200:
                _LOGGER.error("Failed to get family list")
                return
            family_data = await resp.json()

        try:
            fid = family_data["data"]["list"][0]["fid"]
        except Exception as e:
            _LOGGER.error("Failed to parse fid: %s", e)
            return

        timestamp = str(int(time.time()))
        device_url = DEVICE_LIST_URL.format(fid=fid, timestamp=timestamp)
        headers["Timestamp"] = timestamp

        async with session.get(device_url, headers=headers) as resp:
            if resp.status != 200:
                _LOGGER.error("Failed to get device list")
                return
            device_data = await resp.json()

        devices = device_data.get("data", {}).get("list", [])
        if not devices:
            _LOGGER.warning("No devices found")
            return

    # --- SSL + MQTT ---
    ssl_context = await hass.async_add_executor_job(create_ssl_context, root_ca_path, client_cert_path, keyfile_path)
    client_id_suffix = hashlib.sha256(entry.entry_id.encode()).hexdigest()[:32]
    client_id = f"lepro-app-{client_id_suffix}"

    mqtt_client = MQTTClientWrapper(
        host=mqtt_info["host"],
        port=int(mqtt_info["port"]),
        ssl_context=ssl_context,
        client_id=client_id,
    )
    await mqtt_client.connect()

    entities: list[LightEntity] = []
    device_entity_map: dict[str, LeproLedLight] = {}
    segments_map: dict[str, list[LeproSegmentLight]] = {}

    for device in devices:
        ent = LeproLedLight(device, mqtt_client, entry.entry_id)
        entities.append(ent)
        did = str(device["did"])
        device_entity_map[did] = ent

        series = device.get("series", "") or ""
        if "S1-5" in series:
            segs: list[LeproSegmentLight] = []
            for idx in range(25):
                seg = LeproSegmentLight(ent, idx)
                entities.append(seg)
                segs.append(seg)
            segments_map[did] = segs

 
    async def handle_mqtt_message(message):
        """
        Handle all incoming MQTT messages for Lepro devices.

        Expected topics:
        le/<did>/prp/<rpt|set|getr>

        Payload is JSON, typically:
        {"id": <int>, "t": <epoch>, "d": {"d1": 1, "d3": 128, ...}}
        """
        try:
            topic = message.topic.value

            # Decode raw payload once (keep a short preview for logs)
            raw = message.payload.decode(errors="ignore")
            raw_preview = raw[:500]

            try:
                payload = json.loads(raw) if raw else {}
            except Exception:
                _LOGGER.debug("RX invalid JSON topic=%s payload=%s", topic, raw_preview)
                return

            parts = topic.split("/")
            # le/<did>/prp/<rpt|set|getr>
            if len(parts) < 4 or parts[0] != "le" or parts[2] != "prp":
                return

            did = parts[1]
            msg_type = parts[3]

            entity = device_entity_map.get(did)
            if not entity:
                # Unknown device id (not registered / not mapped)
                _LOGGER.debug("RX unknown did=%s topic=%s payload=%s", did, topic, raw_preview)
                return

            # Only handle the message types we care about
            if msg_type not in ("rpt", "set", "getr"):
                _LOGGER.debug("RX ignored type=%s did=%s topic=%s payload=%s", msg_type, did, topic, raw_preview)
                return

            _LOGGER.debug("RX did=%s type=%s topic=%s payload=%s", did, msg_type, topic, raw_preview)

            # Device data segment (often under "d")
            data = payload.get("d") or {}
            if not isinstance(data, dict):
                # Some devices might send unexpected shapes; ignore safely
                _LOGGER.debug("RX unexpected data shape did=%s type=%s data=%r", did, msg_type, data)
                return

            # Update capabilities FIRST (now that we have entity + data)
            # NOTE: use data or payload depending on how your method is implemented.
            # If it expects the whole payload, pass payload instead.
            try:
                entity._update_capabilities_from_rx(data)
            except Exception:
                _LOGGER.debug("Capability update failed did=%s type=%s", did, msg_type, exc_info=True)

            # --- State parsing ----------------------------------------------------
            if "d1" in data:
                entity._is_on = bool(data["d1"])

            if "d2" in data:
                entity._mode = data["d2"]

            # Brightness: many models use d3; some (older/other) might use d52.
            if "d3" in data:
                entity._brightness = entity._map_device_brightness(data["d3"])
            # If you later want to support models that use d52:
            # elif "d52" in data:
            #     entity._brightness = entity._map_device_brightness(data["d52"])

            if "d50" in data:
                entity._parse_d50(data["d50"])

            if "d60" in data:
                sens, parsed_effect = entity._parse_d60(data["d60"])
                entity._sensitivity = sens
                if parsed_effect:
                    entity._effect = parsed_effect

            # Push entity + segments to HA
            entity.async_write_ha_state()
            for seg in segments_map.get(did, []):
                seg.async_write_ha_state()

        except Exception as err:
            # Keep stacktrace for debugging
            _LOGGER.exception("Error processing MQTT message: %s", err)


    # Register callback
    mqtt_client.set_message_callback(handle_mqtt_message)

    # Subscribe only to device topics (less noise, easier reverse engineering)
    for did in device_entity_map.keys():
        await mqtt_client.subscribe(f"le/{did}/prp/#")

    # Store runtime objects
    hass.data.setdefault(DOMAIN, {})
    hass.data[DOMAIN][entry.entry_id] = {
        "mqtt_client": mqtt_client,
        "entities": entities,
        "segments": segments_map,
    }

    # Add entities to HA
    async_add_entities(entities)



async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    data = hass.data[DOMAIN].get(entry.entry_id)
    if not data:
        return True

    await data["mqtt_client"].disconnect()

    for entity in data["entities"]:
        await entity.async_remove()

    hass.data[DOMAIN].pop(entry.entry_id, None)
    return True
