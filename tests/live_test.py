#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Benchmark en vivo del motor de transferencia (requiere red).

Compara el comportamiento del bot original (subida y descarga secuenciales
de Telethon) con el motor paralelo entrelazado, y verifica byte a byte el
resultado (SHA-256) contra el archivo original.

Variables de entorno:
  LIVE_API_ID / LIVE_API_HASH   credenciales de una app de Telegram
  LIVE_BOT_TOKEN                token del bot (debe ser miembro del grupo)
  LIVE_GROUP_ID                 id del grupo de pruebas

Uso:
  python tests/live_test.py --stage tiny
  python tests/live_test.py --stage small
  python tests/live_test.py --stage big --size-mb 120
  python tests/live_test.py --stage huge --size-mb 500 --skip-baseline
  python tests/live_test.py --stage tiny --cleanup
"""
import argparse
import asyncio
import hashlib
import io
import json
import math
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

API_ID = int(os.environ.get("LIVE_API_ID", "0"))
API_HASH = os.environ.get("LIVE_API_HASH", "")
BOT_TOKEN = os.environ.get("LIVE_BOT_TOKEN", "")
GROUP_ID = int(os.environ.get("LIVE_GROUP_ID", "0"))

if not all([API_ID, API_HASH, BOT_TOKEN, GROUP_ID]):
    sys.exit("Faltan LIVE_API_ID / LIVE_API_HASH / LIVE_BOT_TOKEN / LIVE_GROUP_ID")

# bot.py requiere estas variables al importarse
os.environ.setdefault("API_ID", str(API_ID))
os.environ.setdefault("API_HASH", API_HASH)
os.environ.setdefault("BOT_TOKEN", BOT_TOKEN)
os.environ.setdefault("USER_SESSION", "")

import bot  # noqa: E402

from telethon import TelegramClient, types, utils  # noqa: E402
from telethon.sessions import StringSession  # noqa: E402

SESSION_DIR = os.path.join(HERE, ".live_session")
os.makedirs(SESSION_DIR, exist_ok=True)


def mb(n):
    return n / 1024 / 1024


def speed_str(n_bytes, seconds):
    if seconds <= 0:
        return "inf"
    return f"{mb(n_bytes) / seconds:.2f} MB/s"


async def send_status(client, group, text):
    return await client.send_message(group, text)


class Bench:
    def __init__(self, args):
        self.args = args
        self.client = None
        self.group = None
        self.dl_pool = None
        self.ul_pool = None
        self.results = []
        self.msgs = []          # mensajes de prueba (para limpiar)
        self.out_path = os.path.join(HERE, "live_results.jsonl")

    # ---------- infraestructura ----------

    async def setup(self):
        self.client = TelegramClient(
            os.path.join(SESSION_DIR, "bot"), API_ID, API_HASH)
        await self.client.start(bot_token=BOT_TOKEN)
        me = await self.client.get_me()
        print(f"[setup] bot @{me.username}")
        self.group = await self.client.get_entity(GROUP_ID)
        print(f"[setup] grupo: {self.group.title}")
        n = self.args.clients
        self.dl_pool = await bot.build_pool(self.client, n, API_ID, API_HASH)
        self.ul_pool = await bot.build_pool(self.client, n, API_ID, API_HASH)
        print(f"[setup] pools: {len(self.dl_pool.clients)} descarga · "
              f"{len(self.ul_pool.clients)} subida conexiones")

    async def teardown(self):
        if self.args.cleanup:
            try:
                await self.client.delete_messages(
                    self.group, [m.id for m in self.msgs])
                print(f"[cleanup] {len(self.msgs)} mensajes de prueba borrados")
            except Exception as e:
                print(f"[cleanup] no se pudo borrar: {e!r}")
        await self.dl_pool.disconnect_all()
        for c in self.ul_pool.clients[1:]:
            try:
                await c.disconnect()
            except Exception:
                pass
        await self.client.disconnect()

    def record(self, **kw):
        kw["ts"] = time.time()
        self.results.append(kw)
        with open(self.out_path, "a") as f:
            f.write(json.dumps(kw) + "\n")

    # ---------- métodos baseline (comportamiento del bot original) ----------

    async def baseline_upload(self, data, name, caption):
        t0 = time.monotonic()
        msg = await self.client.send_file(
            self.group, io.BytesIO(data),
            caption=caption, filename=name, force_document=True)
        dt = time.monotonic() - t0
        self.msgs.append(msg)
        return msg, dt

    async def baseline_download(self, msg):
        t0 = time.monotonic()
        data = await self.client.download_media(msg, file=bytes)
        dt = time.monotonic() - t0
        return data, dt

    # ---------- descarga paralela (mitad de descarga del motor) ----------

    async def parallel_download(self, getter, size, workers=None, ps=None):
        workers = workers or bot.DL_WORKERS
        ps = ps or 512 * 1024
        n_parts = max(1, math.ceil(size / ps))
        per = max(1, math.ceil(n_parts / workers))
        buf = bytearray(size)
        loc_state = {"loc": None, "dc": None}
        lock = asyncio.Lock()

        async def get_loc():
            async with lock:
                if loc_state["loc"] is None:
                    loc_state["loc"], loc_state["dc"] = await getter()
                return loc_state["loc"], loc_state["dc"]

        async def worker(start, length):
            client = await self.dl_pool.next()
            cur = start
            end = min(start + length, size)
            attempts = 0
            while cur < end:
                try:
                    loc, dc = await get_loc()
                    it = client.iter_download(
                        file=loc, offset=cur, request_size=ps,
                        limit=max(1, math.ceil((end - cur) / ps)),
                        file_size=size, dc_id=dc)
                    try:
                        async for chunk in it:
                            buf[cur:cur + len(chunk)] = chunk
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
                        raise RuntimeError("EOF inesperado")
                except asyncio.CancelledError:
                    raise
                except Exception:
                    attempts += 1
                    if attempts > 4:
                        raise
                    await asyncio.sleep(min(2 ** attempts, 10))
                    client = await self.dl_pool.next()

        spans = []
        p = 0
        while p < n_parts:
            length = min(per * ps, size - p * ps)
            if length <= 0:
                break
            spans.append((p * ps, length))
            p += per
        t0 = time.monotonic()
        await asyncio.gather(*[worker(s, l) for s, l in spans])
        return bytes(buf), time.monotonic() - t0

    def make_getter(self, msg_id):
        async def getter():
            m = await self.client.get_messages(self.group, ids=msg_id)
            if not m or not m.media:
                raise RuntimeError("mensaje de origen desaparecido")
            dc, loc = utils.get_input_location(m.media)
            return loc, dc
        return getter

    # ---------- motor completo ----------

    async def engine_transfer(self, msg, data_size, name, caption,
                              progress=True, done_status=True):
        getter = self.make_getter(msg.id)
        engine = bot.TransferEngine(
            dl_pool=self.dl_pool,
            ul_pool=self.ul_pool,
            media_getter=getter,
            file_size=data_size,
            part_size=bot.part_size_for(data_size),
            name=name,
        )
        status = None
        reporter = None
        if progress:
            status = await send_status(
                self.client, self.group, f"⚙️ Benchmark motor · {name}")
            self.msgs.append(status)
            reporter = bot.ProgressReporter(
                status, name, data_size, engine.dl, engine.ul, every=2.0)
            reporter.start()
        t0 = time.monotonic()
        try:
            handle = await engine.run()
        finally:
            if reporter:
                await reporter.stop()
        total = time.monotonic() - t0

        attrs = []
        doc = getattr(msg, "document", None)
        if doc is not None:
            attrs = [a for a in doc.attributes
                     if not isinstance(a, types.DocumentAttributeFilename)]
        attrs.append(types.DocumentAttributeFilename(name))

        sent = await self.client.send_file(
            self.group, handle, caption=caption, force_document=True,
            attributes=attrs, allow_cache=False)
        self.msgs.append(sent)
        if status is not None and done_status:
            try:
                await status.edit(
                    f"✅ {name} · {total:.1f}s · "
                    f"⬇ {speed_str(engine.dl.total, total)} · "
                    f"⬆ {speed_str(engine.ul.total, total)}")
            except Exception:
                pass
        return sent, total, engine

    # ---------- escenario completo por tamaño ----------

    async def run_stage(self, size_bytes, label, skip_baseline=False,
                        verify=True):
        name = f"test_{label}_{size_bytes}.bin"
        caption = f"🧪 prueba {label} ({mb(size_bytes):.1f} MB)"
        data = os.urandom(size_bytes)
        sha = hashlib.sha256(data).hexdigest()
        print(f"\n=== {label}: {mb(size_bytes):.1f} MB · sha256 {sha[:12]}… ===")

        if skip_baseline:
            # sube la semilla con el motor (sin medir baseline)
            status = await send_status(
                self.client, self.group, f"🌱 Subiendo semilla {name}…")
            self.msgs.append(status)
            t0 = time.monotonic()
            msg, _, engine = await self.engine_transfer_dummy_upload(
                data, name, caption)
            seed_dt = time.monotonic() - t0
            await status.delete()
            self.record(kind="seed_engine_upload", label=label,
                        size=size_bytes, seconds=seed_dt,
                        speed_mbps=mb(size_bytes) / seed_dt)
        else:
            print("[1/5] subida secuencial (original)…")
            msg, up_dt = await self.baseline_upload(data, name, caption)
            print(f"      {speed_str(size_bytes, up_dt)}  ({up_dt:.1f}s)")
            self.record(kind="baseline_upload", label=label, size=size_bytes,
                        seconds=up_dt, speed_mbps=mb(size_bytes) / up_dt)

        if not skip_baseline:
            print("[2/5] descarga secuencial (original)…")
            got, dl_dt = await self.baseline_download(msg)
            ok = hashlib.sha256(got).hexdigest() == sha
            print(f"      {speed_str(size_bytes, dl_dt)}  ({dl_dt:.1f}s) · "
                  f"hash {'OK' if ok else 'MISMATCH'}")
            self.record(kind="baseline_download", label=label,
                        size=size_bytes, seconds=dl_dt,
                        speed_mbps=mb(size_bytes) / dl_dt, hash_ok=ok)
            if not ok:
                raise RuntimeError("descarga secuencial: hash incorrecto")

        print("[3/5] descarga paralela…")
        got2, pdl_dt = await self.parallel_download(
            self.make_getter(msg.id), size_bytes)
        ok2 = hashlib.sha256(got2).hexdigest() == sha
        print(f"      {speed_str(size_bytes, pdl_dt)}  ({pdl_dt:.1f}s) · "
              f"hash {'OK' if ok2 else 'MISMATCH'}")
        self.record(kind="parallel_download", label=label, size=size_bytes,
                    seconds=pdl_dt, speed_mbps=mb(size_bytes) / pdl_dt,
                    hash_ok=ok2)
        if not ok2:
            raise RuntimeError("descarga paralela: hash incorrecto")

        print("[4/5] transferencia entrelazada (descarga+subida motor)…")
        sent, t_engine, engine = await self.engine_transfer(
            msg, size_bytes, name, caption + " (motor)",
            progress=not self.args.no_progress)
        print(f"      total {t_engine:.1f}s · "
              f"⬇ {speed_str(size_bytes, t_engine)} · "
              f"⬆ {speed_str(size_bytes, t_engine)}")
        self.record(kind="engine_transfer", label=label, size=size_bytes,
                    seconds=t_engine,
                    dl_avg_mbps=mb(engine.dl.total) / t_engine,
                    ul_avg_mbps=mb(engine.ul.total) / t_engine)

        if verify:
            print("[5/5] verificación del archivo publicado por el motor…")
            got3, v_dt = await self.parallel_download(
                self.make_getter(sent.id), size_bytes)
            ok3 = hashlib.sha256(got3).hexdigest() == sha
            print(f"      hash {'✅ OK' if ok3 else '❌ MISMATCH'} "
                  f"({v_dt:.1f}s)")
            self.record(kind="verify_engine_upload", label=label,
                        size=size_bytes, seconds=v_dt, hash_ok=ok3)
            if not ok3:
                raise RuntimeError("motor: hash incorrecto tras la subida")

    async def engine_transfer_dummy_upload(self, data, name, caption):
        """Sube `data` al grupo usando SOLO el motor de subida (sin
        descarga previa): escribe las partes en el anillo directamente."""
        ps = bot.part_size_for(len(data))
        engine = bot.TransferEngine(
            dl_pool=self.dl_pool,
            ul_pool=self.ul_pool,
            media_getter=None,
            file_size=len(data),
            part_size=ps,
            name=name,
        )

        async def feed():
            n = engine.n_parts
            per = max(1, math.ceil(n / bot.DL_WORKERS))
            async def worker(p_from, p_to):
                for p in range(p_from, p_to):
                    await engine.ring.write(
                        p * ps, data[p * ps:(p + 1) * ps])
            ws = []
            p = 0
            while p < n:
                q = min(p + per, n)
                ws.append(asyncio.create_task(worker(p, q)))
                p = q
            # subida
            if engine.is_big:
                uls = [asyncio.create_task(engine._ul_worker_big())
                       for _ in range(bot.UL_WORKERS)]
            else:
                uls = [asyncio.create_task(engine._ul_worker_small())]
            await asyncio.gather(*ws, *uls)

        await feed()
        if not engine.ring.all_uploaded:
            raise RuntimeError("la subida dummy no completó las partes")
        handle = engine.make_handle()
        sent = await self.client.send_file(
            self.group, handle, caption=caption, force_document=True,
            attributes=[types.DocumentAttributeFilename(name)],
            allow_cache=False)
        self.msgs.append(sent)
        return sent, 0, engine


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["tiny", "small", "big", "huge"])
    ap.add_argument("--size-mb", type=float, default=None)
    ap.add_argument("--clients", type=int, default=4)
    ap.add_argument("--dl-workers", type=int, default=None)
    ap.add_argument("--ul-workers", type=int, default=None)
    ap.add_argument("--skip-baseline", action="store_true")
    ap.add_argument("--no-verify", action="store_true")
    ap.add_argument("--no-progress", action="store_true")
    ap.add_argument("--cleanup", action="store_true")
    args = ap.parse_args()

    if args.dl_workers:
        bot.DL_WORKERS = args.dl_workers
    if args.ul_workers:
        bot.UL_WORKERS = args.ul_workers

    sizes = {
        "tiny": 1 * 1024,
        "small": 8 * 1024 * 1024,
        "big": int((args.size_mb or 120) * 1024 * 1024),
        "huge": int((args.size_mb or 500) * 1024 * 1024),
    }

    bench = Bench(args)
    await bench.setup()
    try:
        await bench.run_stage(
            sizes[args.stage], args.stage,
            skip_baseline=args.skip_baseline,
            verify=not args.no_verify)
        print("\n=== RESULTADOS ===")
        for r in bench.results:
            print(json.dumps(r))
    finally:
        await bench.teardown()


if __name__ == "__main__":
    asyncio.run(main())
