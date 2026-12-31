#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
bot-telegram-downloader — edición de alta velocidad
==================================================

Bot que, ante un enlace t.me/<chat>/<id>, descarga el archivo del mensaje
y lo reenvía al chat donde se envió el enlace.

Motor de transferencia:
  * Descarga paralela: N workers descargando rangos distintos simultáneamente
    repartidos entre M conexiones MTProto (clientes) del mismo session.
  * Subida paralela: N workers subiendo partes de 512 KB en cualquier orden
    (saveBigFilePart) repartidos entre M conexiones MTProto del bot.
  * Entrelazado (pipelining): la subida comienza mientras la descarga sigue
    en curso — el tiempo total es ~max(descarga, subida) en lugar de la suma,
    y la memoria se mantiene acotada por la ventana (no hace falta tener el
    archivo completo en RAM ni en disco).
  * Progreso en tiempo real con barra, velocidad ⬇/⬆ y ETA.

Variables de entorno (las 4 primeras son los secrets del repo):
  API_ID, API_HASH, BOT_TOKEN, USER_SESSION
Opcionales (con valores por defecto ajustados tras benchmarks):
  DL_WORKERS=8     streams de descarga
  DL_CLIENTS=4     conexiones MTProto para descargar
  UL_WORKERS=8     streams de subida
  UL_CLIENTS=4     conexiones MTProto para subir
  WINDOW_SLOTS=48  partes en memoria a la vez (48 × 512 KB ≈ 24 MB)
  PROGRESS_EVERY=2.5  segundos entre ediciones del mensaje de progreso
  MAX_TRANSFERS=2  transferencias simultáneas (el resto queda en cola)
"""

import asyncio
import hashlib
import math
import os
import re
import signal
import time
from collections import deque

from telethon import TelegramClient, events, functions, helpers, types, utils
from telethon.errors import (
    FloodWaitError,
    MessageNotModifiedError,
    FileReferenceExpiredError,
    FileReferenceInvalidError,
    FileMigrateError,
)
from telethon.sessions import StringSession

# ─────────────────────────── Configuración ───────────────────────────


def _int_env(name, default):
    try:
        return int(os.environ.get(name) or default)
    except (TypeError, ValueError):
        return default


def _float_env(name, default):
    try:
        return float(os.environ.get(name) or default)
    except (TypeError, ValueError):
        return default


API_ID       = int(os.environ["API_ID"])
API_HASH     = os.environ["API_HASH"]
BOT_TOKEN    = os.environ["BOT_TOKEN"]
USER_SESSION = os.environ["USER_SESSION"]

DL_WORKERS     = max(1, _int_env("DL_WORKERS", 8))
UL_WORKERS     = max(1, _int_env("UL_WORKERS", 8))
DL_CLIENTS     = max(1, _int_env("DL_CLIENTS", 4))
UL_CLIENTS     = max(1, _int_env("UL_CLIENTS", 4))
WINDOW_SLOTS   = max(DL_WORKERS * 3, UL_WORKERS + 4, _int_env("WINDOW_SLOTS", 48))
PROGRESS_EVERY = _float_env("PROGRESS_EVERY", 2.5)
MAX_TRANSFERS  = max(1, _int_env("MAX_TRANSFERS", 2))

SESSION_DIR = os.environ.get("SESSION_DIR", ".session")
os.makedirs(SESSION_DIR, exist_ok=True)
BOT_SESSION_PATH = os.path.join(SESSION_DIR, "bot")

# Un bot puede subir como máximo 2 GB por archivo; nos quedamos un poco por
# debajo y usamos la cuenta de usuario para archivos más grandes (4 GB con
# premium, 2 GB sin él).
BOT_UPLOAD_LIMIT = int(1.9 * 1024 * 1024 * 1024)

LINK_PATTERN = re.compile(r"https?://t\.me/(?:c/)?([^/\s]+)/(\d+)")
MAX_CAPTION = 1024
MIN_PART_KB = 32          # tamaño mínimo razonable para partes pequeñas
MAX_PART_SIZE = 512 * 1024
BIG_FILE_LIMIT = 10 * 1024 * 1024   # Telegram: >10 MB ⇒ saveBigFilePart

# Usar SIEMPRE la ruta de subida "grande" (partes en cualquier orden, en
# paralelo). Telegram la acepta también para archivos pequeños (verificado
# en pruebas con 1 KB / 64 KB / 1 MB / 8 MB); la ruta pequeña secuencial
# (saveFilePart + md5) queda como fallback con ALWAYS_BIG_UPLOAD=0.
ALWAYS_BIG_UPLOAD = os.environ.get("ALWAYS_BIG_UPLOAD", "1") \
    not in ("0", "false", "no", "off")


# ─────────────────────────── Utilidades ───────────────────────────


def human_size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def human_duration(seconds: float) -> str:
    s = max(0, int(seconds))
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    if h:
        return f"{h}:{m:02d}:{sec:02d}"
    return f"{m:02d}:{sec:02d}"


def progress_bar(fraction: float, width: int = 14) -> str:
    fraction = 0.0 if fraction < 0 else (1.0 if fraction > 1 else fraction)
    filled = round(fraction * width)
    return "█" * filled + "░" * (width - filled)


def truncate_caption(text: str) -> str:
    text = text or ""
    if len(text) <= MAX_CAPTION:
        return text
    return text[: MAX_CAPTION - 1] + "…"


def build_attributes(msg, filename: str):
    """Conserva los atributos del documento original (vídeo/audio/…) y
    añade el nombre de archivo."""
    attrs = []
    doc = getattr(msg, "document", None)
    if doc is not None:
        attrs = [
            a for a in doc.attributes
            if not isinstance(a, types.DocumentAttributeFilename)
        ]
    attrs.append(types.DocumentAttributeFilename(filename))
    return attrs


def part_size_for(file_size: int) -> int:
    """Tamaño de parte para la subida.

    Con ALWAYS_BIG_UPLOAD (por defecto) se usan partes de 512 KB siempre:
    como se suben en paralelo y en cualquier orden, menos partes = menos
    rondas de latencia. Sin él, la tabla clásica de Telethon.
    """
    if ALWAYS_BIG_UPLOAD:
        return MAX_PART_SIZE
    if file_size <= 104857600:      # 100 MB
        kb = 128
    elif file_size <= 786432000:    # 750 MB
        kb = 256
    else:
        kb = 512
    kb = max(kb, MIN_PART_KB)
    ps = kb * 1024
    if ps > MAX_PART_SIZE:
        ps = MAX_PART_SIZE
    return ps


# ─────────────────────────── Velocímetro ───────────────────────────


class Speedometer:
    """Contador de bytes con velocidad instantánea (ventana móvil)."""

    __slots__ = ("total", "_start", "_samples", "_window")

    def __init__(self, window: float = 5.0):
        self.total = 0
        self._start = time.monotonic()
        self._window = window
        self._samples = deque([(self._start, 0)], maxlen=512)

    def add(self, n: int) -> None:
        now = time.monotonic()
        self.total += n
        self._samples.append((now, self.total))
        self._trim(now)

    def _trim(self, now: float) -> None:
        while (
            len(self._samples) > 2
            and now - self._samples[0][0] > self._window
        ):
            self._samples.popleft()

    @property
    def speed(self) -> float:
        """Velocidad instantánea (bytes/s) en la ventana móvil."""
        now = time.monotonic()
        self._trim(now)
        t0, b0 = self._samples[0]
        dt = now - t0
        if dt < 0.25:
            return 0.0
        return max(0.0, (self.total - b0) / dt)

    @property
    def avg_speed(self) -> float:
        dt = time.monotonic() - self._start
        return self.total / dt if dt > 0 else 0.0


# ─────────────────────────── Anillo de partes ───────────────────────────

FREE, FILLING, READY, TAKEN = range(4)


class TransferAborted(Exception):
    pass


class SlotRing:
    """Ventana circular de partes del archivo.

    El slot `p % n_slots` corresponde a la parte global `p`. Los workers de
    descarga escriben partes; los de subida las envían en cuanto están listas
    (cualquier orden si el archivo es grande, en orden si es pequeño, que es
    lo que exige Telegram para `saveFilePart`). El reenvío de un mensaje con
    la subida ya realizada (`InputFileBig`) no transfiere datos.
    """

    def __init__(self, n_parts: int, part_size: int, n_slots: int, file_size: int):
        self.n_parts = n_parts
        self.ps = part_size
        self.n_slots = n_slots
        self.size = file_size
        self.data = [bytearray(part_size) for _ in range(n_slots)]
        self.filled = [0] * n_slots
        self.state = [FREE] * n_slots
        self.slot_len = [0] * n_slots
        for p in range(n_parts):
            self.slot_len[p % n_slots] = min(part_size, file_size - p * part_size)
        self.ready = set()      # índices globales listos para subir
        self.uploaded = 0
        self.downloaded = 0
        self._cond = asyncio.Condition()
        self.error = None

    def _slot(self, g: int) -> int:
        return g % self.n_slots

    def _check(self):
        if self.error is not None:
            raise TransferAborted(str(self.error))

    async def write(self, global_off: int, chunk) -> None:
        """Escribe `chunk` en la posición `global_off` del archivo,
        partiéndolo entre los slots que haga falta."""
        pos = 0
        total = len(chunk)
        while pos < total:
            g = (global_off + pos) // self.ps
            s = self._slot(g)
            async with self._cond:
                # Espera solo si la parte anterior aún no se recicla
                # (READY/TAKEN); FREE es virgen y FILLING es del propio
                # escritor (cada slot tiene un único escritor).
                while self.state[s] in (READY, TAKEN):
                    self._check()
                    await self._cond.wait()
                self._check()
                off = (global_off + pos) % self.ps
                if self.state[s] == FREE and (off != 0 or self.filled[s] != 0):
                    raise TransferAborted(f"slot {g} corrupto")
                if self.state[s] == FILLING and off != self.filled[s]:
                    raise TransferAborted(f"escritura desalineada en parte {g}")
                n = min(total - pos, self.slot_len[s] - off)
                if n <= 0:  # no debería ocurrir
                    raise TransferAborted(f"slot {g} desalineado")
                self.data[s][off : off + n] = chunk[pos : pos + n]
                self.filled[s] = off + n
                if self.filled[s] >= self.slot_len[s]:
                    self.state[s] = READY
                    self.ready.add(g)
                else:
                    self.state[s] = FILLING
                self.downloaded += n
                self._cond.notify_all()
            pos += n

    async def acquire_ready(self):
        """Toma la parte lista con menor índice (cualquier orden, archivos
        grandes). Devuelve (índice, datos) o None si ya está todo subido."""
        async with self._cond:
            while not self.ready:
                self._check()
                if self.uploaded >= self.n_parts:
                    return None
                await self._cond.wait()
            self._check()
            g = min(self.ready)
            self.ready.discard(g)
            s = self._slot(g)
            self.state[s] = TAKEN
            data = bytes(self.data[s][: self.filled[s]])
            return g, data

    async def wait_ready(self, g: int):
        """Espera a que la parte `g` esté lista y la toma (orden estricto,
        archivos pequeños). Devuelve los datos de la parte."""
        async with self._cond:
            s = self._slot(g)
            while self.state[s] != READY:
                self._check()
                if self.uploaded >= self.n_parts:
                    raise TransferAborted(f"parte {g} nunca llegó")
                await self._cond.wait()
            self._check()
            self.ready.discard(g)
            self.state[s] = TAKEN
            return bytes(self.data[s][: self.filled[s]])

    async def mark_sent(self, g: int) -> None:
        async with self._cond:
            s = self._slot(g)
            self.state[s] = FREE
            self.filled[s] = 0
            self.uploaded += 1
            self._cond.notify_all()

    async def abort(self, exc: Exception) -> None:
        async with self._cond:
            if self.error is None:
                self.error = exc
            self._cond.notify_all()

    @property
    def all_uploaded(self) -> bool:
        return self.uploaded >= self.n_parts


# ─────────────────────────── Pool de clientes ───────────────────────────


class ClientPool:
    """Reparte solicitudes entre varias conexiones MTProto con round-robin."""

    def __init__(self, clients):
        self.clients = list(clients)
        self._i = 0

    async def next(self):
        if not self.clients:
            raise RuntimeError("pool vacío")
        c = self.clients[self._i % len(self.clients)]
        self._i += 1
        return c

    async def replace(self, bad_client, new_client) -> None:
        try:
            idx = self.clients.index(bad_client)
            self.clients[idx] = new_client
        except ValueError:
            self.clients.append(new_client)

    async def disconnect_all(self) -> None:
        for c in self.clients:
            try:
                await c.disconnect()
            except Exception:
                pass


async def build_pool(base_client, total: int, api_id: int, api_hash: str):
    """Crea `total` conexiones a partir del session del cliente base.
    Devuelve un ClientPool (con al menos el cliente base)."""
    clients = [base_client]
    if total > 1:
        try:
            session_string = StringSession.save(base_client.session)
        except Exception as e:
            print(f"[pool] no se pudo exportar el session: {e!r}")
            return ClientPool(clients)
        for i in range(total - 1):
            try:
                c = TelegramClient(StringSession(session_string), api_id, api_hash)
                await c.connect()
                me = await c.get_me()
                if me is None:
                    raise RuntimeError("no autorizado")
                clients.append(c)
                print(f"[pool] conexión extra {i + 1} lista ({me.first_name})")
            except Exception as e:
                print(f"[pool] conexión extra {i + 1} falló: {e!r}")
                try:
                    await c.disconnect()
                except Exception:
                    pass
    return ClientPool(clients)


# ─────────────────────────── Motor de transferencia ───────────────────────────


class TransferEngine:
    """Descarga y subida entrelazadas con paralelismo por conexiones.

    Descarga con `iter_download` en rangos disjuntos (workers repartidos
    entre los clientes del pool de descarga) mientras varios workers suben
    las partes a medida que están listas (pool de subida). Para archivos
    ≤ 10 MB la subida es secuencial estricta (requisito de Telegram) con
    MD5; para mayores, partes de 512 KB en cualquier orden.
    """

    def __init__(self, *, dl_pool, ul_pool, media_getter, file_size: int,
                 part_size: int, name: str):
        self.dl_pool = dl_pool
        self.ul_pool = ul_pool
        self.media_getter = media_getter          # async () -> (location, dc_id)
        self.size = file_size
        self.ps = part_size
        self.name = name
        self.is_big = ALWAYS_BIG_UPLOAD or file_size > BIG_FILE_LIMIT
        self.n_parts = max(1, math.ceil(file_size / part_size))
        self.ring = SlotRing(self.n_parts, part_size,
                             min(WINDOW_SLOTS, self.n_parts), file_size)
        self.dl = Speedometer()
        self.ul = Speedometer()
        self.file_id = helpers.generate_random_long()
        self.md5 = hashlib.md5()
        self.location = None
        self.dc_id = None

    # ---------- descarga ----------

    async def _refresh_media(self) -> None:
        location, dc_id = await self.media_getter()
        self.location, self.dc_id = location, dc_id

    async def _dl_worker(self, start: int, length: int) -> None:
        client = await self.dl_pool.next()
        cur = start
        end = min(start + length, self.size)
        attempts = 0
        while cur < end:
            try:
                if self.location is None:
                    await self._refresh_media()
                it = client.iter_download(
                    file=self.location,
                    offset=cur,
                    request_size=self.ps,
                    limit=max(1, math.ceil((end - cur) / self.ps)),
                    file_size=self.size,
                    dc_id=self.dc_id,
                )
                try:
                    async for chunk in it:
                        await self.ring.write(cur, chunk)
                        self.dl.add(len(chunk))
                        cur += len(chunk)
                        attempts = 0
                        if cur >= end:
                            break
                finally:
                    try:
                        await it.close()
                    except Exception:
                        pass
                if cur < end:
                    raise RuntimeError("fin de archivo inesperado")
            except (FileReferenceExpiredError, FileReferenceInvalidError,
                    FileMigrateError):
                try:
                    await self._refresh_media()
                except Exception as e:
                    raise RuntimeError(f"no se pudo refrescar el archivo: {e!r}")
                continue
            except (asyncio.CancelledError, TransferAborted):
                raise
            except Exception as e:
                attempts += 1
                if attempts > 4:
                    raise RuntimeError(
                        f"descarga falló tras {attempts - 1} intentos: {e!r}")
                await asyncio.sleep(min(2 ** attempts, 10))
                client = await self.dl_pool.next()

    # ---------- subida ----------

    async def _save_part(self, client, part_index: int, data: bytes,
                         switch_on_error: bool = True) -> None:
        attempts = 0
        while True:
            try:
                if self.is_big:
                    req = functions.upload.SaveBigFilePartRequest(
                        self.file_id, part_index, self.n_parts, data)
                else:
                    req = functions.upload.SaveFilePartRequest(
                        self.file_id, part_index, data)
                ok = await client(req)
                if not ok:
                    raise RuntimeError(f"parte {part_index} rechazada")
                return
            except (asyncio.CancelledError, TransferAborted):
                raise
            except FloodWaitError as e:
                await asyncio.sleep(min(e.seconds + 1, 60))
            except Exception as e:
                attempts += 1
                if attempts > 4:
                    raise RuntimeError(
                        f"subida de la parte {part_index} falló: {e!r}")
                await asyncio.sleep(min(2 ** attempts, 10))
                # Solo cambiar de conexión en la ruta grande: las partes
                # pequeñas deben llegar en orden y una misma conexión lo
                # garantiza (Telethon reinterna en reconexión en orden).
                if switch_on_error and self.is_big:
                    try:
                        client = await self.ul_pool.next()
                    except Exception:
                        pass

    async def _ul_worker_big(self) -> None:
        while True:
            item = await self.ring.acquire_ready()
            if item is None:
                return
            g, data = item
            client = await self.ul_pool.next()
            await self._save_part(client, g, data)
            await self.ring.mark_sent(g)
            self.ul.add(len(data))

    async def _ul_worker_small(self) -> None:
        """Subida estrictamente secuencial y en UNA sola conexión:
        Telegram exige que las partes de archivos pequeños lleguen en
        orden (cada saveFilePart presupone las anteriores)."""
        client = await self.ul_pool.next()
        for g in range(self.n_parts):
            data = await self.ring.wait_ready(g)
            self.md5.update(data)
            await self._save_part(client, g, data, switch_on_error=False)
            await self.ring.mark_sent(g)
            self.ul.add(len(data))

    # ---------- orquestación ----------

    def _plan_spans(self):
        """Divide el archivo en `DL_WORKERS` rangos contiguos alineados a
        parte."""
        per = max(1, math.ceil(self.n_parts / DL_WORKERS))
        spans = []
        p = 0
        while p < self.n_parts:
            length = min(per * self.ps, self.size - p * self.ps)
            if length <= 0:
                break
            spans.append((p * self.ps, length))
            p += per
        return spans

    def make_handle(self):
        """Construye el handle `InputFile`/`InputFileBig` a partir del
        estado actual (todas las partes ya subidas)."""
        if self.is_big:
            return types.InputFileBig(self.file_id, self.n_parts, self.name)
        return types.InputFile(
            self.file_id, self.n_parts, self.name,
            md5_checksum=self.md5.hexdigest())

    async def run(self):
        """Ejecuta la transferencia completa y devuelve el handle
        `InputFile`/`InputFileBig` listo para enviar."""
        spans = self._plan_spans()
        tasks = [
            asyncio.create_task(self._dl_worker(s, l)) for s, l in spans
        ]
        if self.is_big:
            tasks += [
                asyncio.create_task(self._ul_worker_big())
                for _ in range(min(UL_WORKERS, self.n_parts))
            ]
        else:
            tasks.append(asyncio.create_task(self._ul_worker_small()))

        try:
            await asyncio.gather(*tasks)
        except Exception as e:
            await self.ring.abort(e)
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

        if not self.ring.all_uploaded:
            raise RuntimeError("la transferencia no completó todas las partes")

        return self.make_handle()


# ─────────────────────────── Progreso ───────────────────────────


class ProgressReporter:
    """Edita el mensaje de estado con barra, velocidad y ETA."""

    def __init__(self, msg, filename: str, size: int,
                 dl: Speedometer, ul: Speedometer, every: float = None):
        self.msg = msg
        self.filename = filename
        self.size = size
        self.dl = dl
        self.ul = ul
        self.every = every or PROGRESS_EVERY
        self._stop = asyncio.Event()
        self._task = None
        self._last_text = None
        self.failed = False

    def start(self):
        self._task = asyncio.create_task(self._run())
        return self._task

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            try:
                await self._task
            except Exception:
                pass

    def _text(self) -> str:
        done = self.dl.total + self.ul.total
        frac = done / (2 * self.size) if self.size else 0
        speed_dl = self.dl.speed
        speed_ul = self.ul.speed
        rate = speed_dl + speed_ul
        remaining = 2 * self.size - done
        eta = (remaining / rate) if rate > 1 else None
        lines = [
            f"⚡ {self.filename}",
            f"[{progress_bar(frac)}] {frac * 100:5.1f}%",
            f"⬇ {human_size(speed_dl)}/s   ⬆ {human_size(speed_ul)}/s",
        ]
        if eta is not None and remaining > 0:
            lines.append(f"⏳ {human_duration(eta)} restantes")
        return "\n".join(lines)

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.every)
                break  # stop solicitado
            except asyncio.TimeoutError:
                pass
            text = self._text()
            if text == self._last_text:
                continue
            try:
                await self.msg.edit(text)
                self._last_text = text
            except MessageNotModifiedError:
                pass
            except FloodWaitError as e:
                await asyncio.sleep(min(e.seconds + 1, 30))
            except asyncio.CancelledError:
                raise
            except Exception:
                self.failed = True
                return


# ─────────────────────────── Cliente de estado ───────────────────────────


class StatusMessage:
    """Wrapper cómodo para editar/borrar el mensaje de estado sin explotar."""

    def __init__(self, msg):
        self.msg = msg

    async def edit(self, text: str):
        try:
            self.msg = await self.msg.edit(text)
        except MessageNotModifiedError:
            pass
        except FloodWaitError as e:
            await asyncio.sleep(min(e.seconds + 1, 30))
        except Exception:
            pass

    async def delete(self):
        try:
            await self.msg.delete()
        except Exception:
            pass


# ─────────────────────────── Handler principal ───────────────────────────

user_pool = None       # pool de la cuenta usuario (descarga)
bot_pool = None        # pool del bot (subida)
user = None            # cliente principal usuario
bot = None             # cliente principal bot
transfer_sem = None    # límite de transferencias simultáneas
user_is_premium = False


async def media_location_getter(entity, msg_id):
    """Devuelve (input_location, dc_id) frescos para el mensaje origen."""
    m = await user.get_messages(entity, ids=msg_id)
    if not m or not m.media:
        raise RuntimeError("el mensaje origen desapareció")
    dc_id, location = utils.get_input_location(m.media)
    return location, dc_id


@events.register(events.NewMessage(pattern=LINK_PATTERN))
async def handler(event):
    m = LINK_PATTERN.search(event.message.message.strip())
    if not m:
        return
    chat_part, msg_id = m.group(1), int(m.group(2))
    status = StatusMessage(await event.reply("🔎 Resolviendo enlace…"))
    try:
        entity = await user.get_entity(
            int(chat_part) if chat_part.isdigit() else chat_part)
        msg = await user.get_messages(entity, ids=msg_id)
        if not msg or not msg.media or not getattr(msg, "file", None):
            await status.edit("❌ El mensaje no contiene un archivo descargable.")
            return

        file_size = msg.file.size
        if not file_size:
            await status.edit("❌ El archivo no tiene tamaño válido.")
            return

        filename = msg.file.name
        if not filename:
            if isinstance(msg.media, types.MessageMediaPhoto):
                filename = f"photo_{msg_id}.jpg"
            else:
                filename = f"file_{msg_id}"

        caption = truncate_caption(msg.message)
        attributes = build_attributes(msg, filename)

        # ¿Quién sube? El bot hasta 1.9 GB; por encima, la cuenta usuario.
        sender_client = bot
        ul_pool = bot_pool
        if file_size > BOT_UPLOAD_LIMIT:
            if not user_is_premium and file_size > 2 * 1024 * 1024 * 1024:
                await status.edit(
                    "❌ El archivo supera 2 GB y la cuenta usuario no es "
                    "premium (límite 4 GB).")
                return
            ul_pool = user_pool
            sender_client = user

        if transfer_sem.locked():
            await status.edit("⏳ En cola…")

        async with transfer_sem:
            ps = part_size_for(file_size)
            engine = TransferEngine(
                dl_pool=user_pool,
                ul_pool=ul_pool,
                media_getter=lambda: media_location_getter(entity, msg_id),
                file_size=file_size,
                part_size=ps,
                name=filename,
            )
            reporter = ProgressReporter(
                status.msg, filename, file_size, engine.dl, engine.ul)
            t0 = time.monotonic()
            reporter.start()
            try:
                handle = await engine.run()
            finally:
                await reporter.stop()

            elapsed = time.monotonic() - t0

            await status.edit(
                "📤 Publicando…"
            )

            send_kwargs = dict(
                caption=caption,
                reply_to=event.message.id,
                attributes=attributes,
                force_document=True,
                allow_cache=False,
            )
            if sender_client is bot:
                sent = await bot.send_file(
                    event.chat_id, handle, **send_kwargs)
            else:
                try:
                    peer = await user.get_input_entity(event.chat_id)
                except ValueError:
                    await status.edit(
                        "❌ El archivo supera 2 GB y debe publicarlo la cuenta "
                        "usuario, pero no es miembro de este chat.")
                    return
                sent = await user.send_file(peer, handle, **send_kwargs)

            await status.edit(
                f"✅ Completado en {human_duration(elapsed)}\n"
                f"⬇ {human_size(engine.dl.avg_speed)}/s · "
                f"⬆ {human_size(engine.ul.avg_speed)}/s"
            )
            # Borrar el mensaje de progreso tras unos segundos
            async def _later():
                await asyncio.sleep(10)
                await status.delete()
            asyncio.create_task(_later())
    except Exception as e:
        try:
            await status.edit(f"❌ Error: {e}")
        except Exception:
            pass
        print(f"[handler] error: {e!r}")


# ─────────────────────────── Arranque ───────────────────────────


async def main():
    global user, bot, user_pool, bot_pool, transfer_sem, user_is_premium

    bot = TelegramClient(BOT_SESSION_PATH, API_ID, API_HASH)
    await bot.start(bot_token=BOT_TOKEN)
    user = TelegramClient(StringSession(USER_SESSION), API_ID, API_HASH)
    await user.start()

    me = await user.get_me()
    user_is_premium = bool(getattr(me, "premium", False))
    bot_me = await bot.get_me()
    print(f"[startup] bot @{bot_me.username} · usuario {me.first_name}"
          f"{' (premium)' if user_is_premium else ''}")

    # Pools de conexiones (varias conexiones MTProto por session)
    user_pool = await build_pool(user, DL_CLIENTS, API_ID, API_HASH)
    bot_pool = await build_pool(bot, UL_CLIENTS, API_ID, API_HASH)
    print(f"[startup] pools listos: descarga {len(user_pool.clients)} conn · "
          f"subida {len(bot_pool.clients)} conn · "
          f"{DL_WORKERS}+{UL_WORKERS} workers")

    transfer_sem = asyncio.Semaphore(MAX_TRANSFERS)
    bot.add_event_handler(handler)

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass

    bot_task = asyncio.create_task(bot.run_until_disconnected())
    stop_task = asyncio.create_task(stop.wait())
    done, pending = await asyncio.wait(
        {bot_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
    )
    for t in pending:
        t.cancel()
    await bot.disconnect()
    await user.disconnect()
    await user_pool.disconnect_all()
    # El pool del bot comparte el session en memoria; solo desconecta extras
    for c in bot_pool.clients[1:]:
        try:
            await c.disconnect()
        except Exception:
            pass


if __name__ == "__main__":
    asyncio.run(main())
