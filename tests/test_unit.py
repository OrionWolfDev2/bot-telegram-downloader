# -*- coding: utf-8 -*-
"""Pruebas unitarias del motor de transferencia (sin red).

Ejecutar:  python -m pytest tests/test_unit.py -v
"""
import asyncio
import hashlib
import os
import random
import sys

import pytest
from telethon import functions as _fn
from telethon import types as _t

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import bot  # noqa: E402


# ────────────── utilidades puras ──────────────


def test_human_size():
    assert bot.human_size(0) == "0.0 B"
    assert bot.human_size(512) == "512.0 B"
    assert bot.human_size(2048) == "2.0 KB"
    assert bot.human_size(1024 * 1024 * 1.5) == "1.5 MB"
    assert bot.human_size(3 * 1024 ** 3) == "3.0 GB"
    assert bot.human_size(5 * 1024 ** 4) == "5.0 TB"


def test_human_duration():
    assert bot.human_duration(0) == "00:00"
    assert bot.human_duration(59) == "00:59"
    assert bot.human_duration(61) == "01:01"
    assert bot.human_duration(3600 + 60 + 5) == "1:01:05"
    assert bot.human_duration(-5) == "00:00"


def test_progress_bar():
    assert bot.progress_bar(0) == "░" * 14
    assert bot.progress_bar(1) == "█" * 14
    assert bot.progress_bar(0.5) == "█" * 7 + "░" * 7
    assert bot.progress_bar(-1) == "░" * 14
    assert bot.progress_bar(2) == "█" * 14
    assert len(bot.progress_bar(0.3, width=10)) == 10


def test_truncate_caption():
    assert bot.truncate_caption(None) == ""
    assert bot.truncate_caption("hola") == "hola"
    largo = "x" * 2000
    res = bot.truncate_caption(largo)
    assert len(res) == 1024
    assert res.endswith("…")


def test_part_size_for():
    # modo por defecto (ALWAYS_BIG_UPLOAD): 512 KB siempre
    assert bot.ALWAYS_BIG_UPLOAD is True
    for size in (1, 1024 * 300, 8 * 1024 ** 2, 900 * 1024 ** 2, 4 * 1024 ** 3):
        assert bot.part_size_for(size) == 512 * 1024

    # modo clásico (fallback)
    prev = bot.ALWAYS_BIG_UPLOAD
    bot.ALWAYS_BIG_UPLOAD = False
    try:
        assert bot.part_size_for(1) == 128 * 1024
        assert bot.part_size_for(50 * 1024 ** 2) == 128 * 1024
        assert bot.part_size_for(100 * 1024 ** 2) == 128 * 1024
        assert bot.part_size_for(101 * 1024 ** 2) == 256 * 1024
        assert bot.part_size_for(800 * 1024 ** 2) == 512 * 1024
        assert bot.part_size_for(4 * 1024 ** 3) == 512 * 1024
    finally:
        bot.ALWAYS_BIG_UPLOAD = prev


def test_link_pattern():
    ok = [
        "https://t.me/c/123456/789",
        "http://t.me/c/123456/789",
        "https://t.me/micanal/456",
        "mira https://t.me/c/111/222 por favor",
        "https://t.me/private_chat/999",
    ]
    for s in ok:
        assert bot.LINK_PATTERN.search(s), s
    m = bot.LINK_PATTERN.search("https://t.me/c/123456/789")
    assert m.group(1) == "123456" and m.group(2) == "789"
    m = bot.LINK_PATTERN.search("https://t.me/micanal/456")
    assert m.group(1) == "micanal" and m.group(2) == "456"
    # enlaces sin id de mensaje NO matchean
    assert not bot.LINK_PATTERN.search("https://t.me/joinchat/abc")
    assert not bot.LINK_PATTERN.search("https://t.me/micanal")
    assert not bot.LINK_PATTERN.search("https://telegram.me/x/1")


def test_build_attributes():
    doc = _t.Document(
        id=1, access_hash=2, file_reference=b"x", date=None,
        mime_type="video/mp4", size=10,
        dc_id=2,
        attributes=[
            _t.DocumentAttributeVideo(
                duration=60, w=1280, h=720, supports_streaming=True),
            _t.DocumentAttributeFilename("video.mp4"),
        ],
    )

    class FakeMsg:
        document = doc

    attrs = bot.build_attributes(FakeMsg, "nuevo.mp4")
    kinds = {type(a) for a in attrs}
    assert _t.DocumentAttributeFilename in kinds
    fn = [a for a in attrs if isinstance(a, _t.DocumentAttributeFilename)][0]
    assert fn.file_name == "nuevo.mp4"
    video = [a for a in attrs if isinstance(a, _t.DocumentAttributeVideo)]
    assert video, "debe conservar el atributo de vídeo"

    class FakePhoto:
        document = None

    attrs2 = bot.build_attributes(FakePhoto, "photo_1.jpg")
    assert len(attrs2) == 1
    assert attrs2[0].file_name == "photo_1.jpg"


# ────────────── Speedometer ──────────────


def test_speedometer_totals():
    s = bot.Speedometer()
    s.add(100)
    s.add(50)
    assert s.total == 150
    assert s.avg_speed > 0


def test_speedometer_window():
    async def run():
        s = bot.Speedometer(window=0.5)
        s.add(1000)
        await asyncio.sleep(0.7)
        s.add(1000)
        # la muestra antigua salió de la ventana
        return s.speed

    speed = asyncio.run(run())
    assert 0 <= speed < 5000


# ────────────── SlotRing ──────────────


def _make_ring(size, ps, n_slots):
    n_parts = max(1, (size + ps - 1) // ps)
    return bot.SlotRing(n_parts, ps, n_slots, size), n_parts


def test_ring_sequential_small_mode():
    """Modo pequeño: subida en orden estricto con ensamblado correcto."""
    async def run():
        size, ps = 1000, 128  # 8 partes (última de 104 B)
        ring, n_parts = _make_ring(size, ps, 8)
        data = os.urandom(size)

        async def writer():
            for p in range(n_parts):
                chunk = data[p * ps:(p + 1) * ps]
                await ring.write(p * ps, chunk)

        async def uploader():
            out = b""
            for g in range(n_parts):
                part = await ring.wait_ready(g)
                out += part
                await ring.mark_sent(g)
            return out

        w = asyncio.create_task(writer())
        u = asyncio.create_task(uploader())
        out = await asyncio.wait_for(asyncio.gather(w, u), 15)
        assert out[1] == data
        assert ring.all_uploaded
        assert ring.uploaded == n_parts

    asyncio.run(run())


def test_ring_random_order_big_mode():
    """Modo grande: escrituras desordenadas + subidores concurrentes."""
    async def run():
        size, ps = 512 * 1024 * 10, 512 * 1024  # 10 partes
        ring, n_parts = _make_ring(size, ps, 6)  # ventana menor que el archivo
        data = os.urandom(size)

        order = list(range(n_parts))
        random.shuffle(order)

        async def writer(p):
            chunk = data[p * ps:(p + 1) * ps]
            await asyncio.sleep(random.uniform(0, 0.02))
            await ring.write(p * ps, chunk)

        uploaded = {}

        async def uploader():
            while True:
                item = await ring.acquire_ready()
                if item is None:
                    return
                g, part = item
                await asyncio.sleep(random.uniform(0, 0.01))
                uploaded[g] = part
                await ring.mark_sent(g)

        tasks = [asyncio.create_task(writer(p)) for p in order]
        ups = [asyncio.create_task(uploader()) for _ in range(3)]
        await asyncio.wait_for(asyncio.gather(*tasks, *ups), 20)

        assert ring.all_uploaded
        out = b"".join(uploaded[g] for g in range(n_parts))
        assert out == data
        assert len(uploaded[n_parts - 1]) == size - (n_parts - 1) * ps

    asyncio.run(run())


def test_ring_backpressure_no_deadlock():
    """Ventana muy pequeña: los escritores bloquean hasta que se sube;
    no debe haber interbloqueo y los datos deben llegar intactos."""
    async def run():
        size, ps = 64 * 1024, 1024          # 64 partes
        ring, n_parts = _make_ring(size, ps, 4)   # ventana de solo 4 slots
        data = os.urandom(size)

        async def writer(p):
            await ring.write(p * ps, data[p * ps:(p + 1) * ps])

        uploaded = {}

        async def uploader():
            while True:
                item = await ring.acquire_ready()
                if item is None:
                    return
                g, part = item
                uploaded[g] = part
                await ring.mark_sent(g)

        tasks = [asyncio.create_task(writer(p)) for p in range(n_parts)]
        ups = [asyncio.create_task(uploader()) for _ in range(2)]
        await asyncio.wait_for(asyncio.gather(*tasks, *ups), 20)
        out = b"".join(uploaded[g] for g in range(n_parts))
        assert out == data

    asyncio.run(run())


def test_ring_abort_wakes_everyone():
    async def run():
        size, ps = 4096, 1024
        ring, n_parts = _make_ring(size, ps, 2)

        # Caso 1: escritor bloqueado porque el slot está READY sin subir
        await ring.write(0, b"x" * 1024)

        async def blocked_writer():
            await ring.write(0, b"y" * 1024)  # slot 0 READY → espera

        w = asyncio.create_task(blocked_writer())
        await asyncio.sleep(0.05)
        await ring.abort(RuntimeError("boom"))
        with pytest.raises(bot.TransferAborted):
            await asyncio.wait_for(w, 5)

    asyncio.run(run())


def test_ring_abort_wakes_blocked_uploader():
    async def run():
        size, ps = 4096, 1024
        ring, n_parts = _make_ring(size, ps, 2)

        # Caso 2: uploader bloqueado sin partes listas ni fin alcanzado
        async def blocked_uploader():
            while True:
                item = await ring.acquire_ready()
                if item is None:
                    return "done"

        up = asyncio.create_task(blocked_uploader())
        await asyncio.sleep(0.05)
        await ring.abort(RuntimeError("boom"))
        with pytest.raises(bot.TransferAborted):
            await asyncio.wait_for(up, 5)

    asyncio.run(run())


def test_ring_chunk_split_across_slots():
    """Un chunk que cruza la frontera de slots debe repartirse."""
    async def run():
        size, ps = 4096, 1024
        ring, n_parts = _make_ring(size, ps, 8)
        data = os.urandom(size)
        await ring.write(0, data[0:512])
        await ring.write(512, data[512:512 + 2048])
        await ring.write(512 + 2048, data[512 + 2048:])
        out = b""
        for g in range(n_parts):
            part = await ring.wait_ready(g)
            out += part
            await ring.mark_sent(g)
        assert out == data

    asyncio.run(run())


# ────────────── planificación de rangos ──────────────


class _FakePool:
    def __init__(self, cs):
        self.cs = cs
        self.i = 0

    async def next(self):
        c = self.cs[self.i % len(self.cs)]
        self.i += 1
        return c


class _FakeEngine(bot.TransferEngine):
    def __init__(self, size, ps):
        self.dl_pool = _FakePool([])
        self.ul_pool = _FakePool([])
        self.media_getter = None
        self.size = size
        self.ps = ps
        self.name = "test.bin"
        self.is_big = bot.ALWAYS_BIG_UPLOAD or size > bot.BIG_FILE_LIMIT
        self.n_parts = max(1, (size + ps - 1) // ps)
        self.ring = bot.SlotRing(
            self.n_parts, ps, min(bot.WINDOW_SLOTS, self.n_parts), size)
        self.dl = bot.Speedometer()
        self.ul = bot.Speedometer()
        self.file_id = 12345
        self.md5 = hashlib.md5()
        self.location = None
        self.dc_id = None


def test_plan_spans_covers_file():
    original = bot.DL_WORKERS
    try:
        for size, workers in [(1, 8), (1024, 3), (10 * 1024 * 1024 - 1, 8),
                              (512 * 1024 * 100, 8), (3 * 512 * 1024 + 17, 4)]:
            bot.DL_WORKERS = workers
            e = _FakeEngine(size, 512 * 1024)
            spans = e._plan_spans()
            covered = sum(l for _, l in spans)
            assert covered == size, (size, spans)
            assert all(s % e.ps == 0 for s, _ in spans)
            for i in range(1, len(spans)):
                assert spans[i][0] == spans[i - 1][0] + spans[i - 1][1]
            assert len(spans) <= workers
    finally:
        bot.DL_WORKERS = original


def test_plan_spans_single_part():
    original = bot.DL_WORKERS
    bot.DL_WORKERS = 8
    try:
        e = _FakeEngine(100, 128 * 1024)
        assert e._plan_spans() == [(0, 100)]
    finally:
        bot.DL_WORKERS = original


# ────────────── TransferEngine end-to-end con mocks ──────────────


class _MockClient:
    """Cliente MTProto falso: descarga desde memoria y sube a memoria."""

    def __init__(self, data):
        self.data = data
        self.uploaded_parts = {}
        self.dl_calls = 0
        self.ul_calls = 0
        self.fail_dl_next = 0
        self.fail_ul_next = 0

    def iter_download(self, *, file, offset, request_size, limit,
                      file_size, dc_id):
        self.dl_calls += 1
        c = self

        class _It:
            def __init__(self):
                self.pos = offset

            def __aiter__(self):
                return self

            async def __anext__(self):
                if c.fail_dl_next > 0:
                    c.fail_dl_next -= 1
                    raise ConnectionError("simulado")
                if self.pos >= min(offset + limit * request_size,
                                   len(c.data)):
                    raise StopAsyncIteration
                chunk = c.data[self.pos:self.pos + request_size]
                self.pos += len(chunk)
                return chunk

            async def close(self):
                pass

        return _It()

    async def __call__(self, req):
        self.ul_calls += 1
        if self.fail_ul_next > 0:
            self.fail_ul_next -= 1
            raise ConnectionError("simulado")
        if isinstance(req, (_fn.upload.SaveBigFilePartRequest,
                            _fn.upload.SaveFilePartRequest)):
            self.uploaded_parts[req.file_part] = bytes(req.bytes)
            return True
        raise TypeError("solicitud inesperada")


def _run_engine(data, ps, dl_workers, ul_workers, n_clients,
                fail_dl=0, fail_ul=0, window=None, always_big=None):
    """Ejecuta TransferEngine con clientes falsos; devuelve (handle, datos)."""
    bot.DL_WORKERS = dl_workers
    bot.UL_WORKERS = ul_workers
    if window is not None:
        bot.WINDOW_SLOTS = window
    prev_big = bot.ALWAYS_BIG_UPLOAD
    if always_big is not None:
        bot.ALWAYS_BIG_UPLOAD = always_big

    primary = _MockClient(data)
    extras = [_MockClient(data) for _ in range(n_clients - 1)]
    for m in extras:
        m.fail_dl_next = fail_dl
        m.fail_ul_next = fail_ul
    pool_clients = [primary] + extras

    async def go():
        e = _FakeEngine(len(data), ps)
        e.dl_pool = _FakePool(pool_clients)
        e.ul_pool = _FakePool(pool_clients)

        async def getter():
            return "fake-location", 2

        e.media_getter = getter
        handle = await e.run()
        parts = {}
        for m in pool_clients:
            parts.update(m.uploaded_parts)
        uploaded = b"".join(parts[i] for i in sorted(parts))
        return handle, uploaded

    try:
        return asyncio.run(asyncio.wait_for(go(), 90))
    finally:
        bot.WINDOW_SLOTS = max(48, bot.DL_WORKERS * 3)
        bot.ALWAYS_BIG_UPLOAD = prev_big


def test_engine_big_file_parallel():
    data = os.urandom(512 * 1024 * 30)  # 15 MB → modo grande
    handle, uploaded = _run_engine(data, 512 * 1024, 8, 6, 3, always_big=True)
    assert isinstance(handle, _t.InputFileBig)
    assert uploaded == data
    assert handle.parts == 30


def test_engine_small_file_sequential():
    data = os.urandom(1024 * 300)  # < 10 MB → modo pequeño con md5
    handle, uploaded = _run_engine(
        data, 128 * 1024, 8, 4, 2, always_big=False)
    assert isinstance(handle, _t.InputFile)
    assert uploaded == data
    assert handle.md5_checksum == hashlib.md5(data).hexdigest()
    assert handle.parts == 3


def test_engine_small_file_forced_big():
    """Con ALWAYS_BIG_UPLOAD, archivos pequeños van por la ruta paralela."""
    data = os.urandom(1024 * 300)
    handle, uploaded = _run_engine(
        data, 512 * 1024, 8, 4, 2, always_big=True)
    assert isinstance(handle, _t.InputFileBig)
    assert uploaded == data
    assert handle.parts == 1


def test_engine_tiny_file():
    data = os.urandom(1024)
    handle, uploaded = _run_engine(
        data, 512 * 1024, 4, 2, 1, always_big=True)
    assert uploaded == data
    assert handle.parts == 1


def test_engine_retries_transient_errors():
    data = os.urandom(512 * 1024 * 12)
    handle, uploaded = _run_engine(
        data, 512 * 1024, 8, 4, 2, fail_dl=1, fail_ul=2, always_big=True)
    assert uploaded == data
    assert handle.parts == 12


def test_engine_many_parts_window_smaller():
    data = os.urandom(256 * 1024 * 40)  # 10 MB, modo grande
    handle, uploaded = _run_engine(
        data, 256 * 1024, 6, 4, 2, window=5, always_big=True)  # ventana diminuta
    assert uploaded == data
    assert handle.parts == 40
