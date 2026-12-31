# bot-telegram-downloader — edición alta velocidad

Bot de Telegram que, al recibir un enlace `https://t.me/<chat>/<id_mensaje>`
(en canal público, privado con formato `t.me/c/…` o grupo), descarga el
archivo de ese mensaje y lo publica en el chat donde se envió el enlace,
con **progreso en tiempo real** (barra, velocidad ⬇/⬆ y ETA).

Optimizado al máximo respecto a la versión original:

| | Original | Esta versión |
|---|---|---|
| Descarga | secuencial, 1 conexión | **8 streams** en rangos paralelos sobre **4 conexiones** MTProto |
| Subida | secuencial, 1 conexión | **8 workers** subiendo partes de 512 KB en cualquier orden sobre **4 conexiones** MTProto |
| Fases | descarga COMPLETA y luego subida (tiempo = D + U) | **entrelazada**: la subida empieza mientras se descarga (tiempo ≈ máx(D, U)) |
| Memoria | archivo completo en RAM | ventana deslizante (~24 MB) — archivos de GB sin agotar la RAM |
| Progreso | solo porcentaje | barra + velocidad instantánea ⬇/⬆ + ETA + resumen final |
| Reintentos | sin recuperación | reintento por parte, refresco de `file_reference`, tolerante a desconexiones |
| Cola | sin límite (satura) | hasta 2 transferencias simultáneas, el resto en cola |

## Cómo funciona el motor

1. **Descarga**: el archivo se divide en partes de 512 KB; varios workers
   descargan rangos distintos a la vez, repartidos entre varias conexiones
   MTProto creadas a partir del mismo session de usuario (`DL_CLIENTS`).
2. **Anillo de partes**: cada parte descargada se escribe en una ventana
   circular de `WINDOW_SLOTS` ranuras (~24 MB de RAM como máximo).
3. **Subida entrelazada**: en cuanto una parte está completa, un worker la
   sube (`upload.saveBigFilePart`, en cualquier orden) por otra conexión del
   bot. Telegram exige orden solo para la ruta de archivos pequeños
   (≤ 10 MB); el motor usa la ruta "grande" para todo tamaño — verificado
   en pruebas — de modo que hasta los archivos pequeños suben en paralelo.
4. **Publicación**: al completar todas las partes se envía el mensaje con el
   handle ya subido (`InputFileBig`), sin transferir datos de nuevo.

## Despliegue (GitHub Actions)

Los 4 secrets ya están configurados en el repositorio:

- `API_ID`, `API_HASH` — credenciales de una app en my.telegram.org
- `BOT_TOKEN` — el bot que recibe enlaces y publica archivos
- `USER_SESSION` — session string de la cuenta que descarga
  (se genera con `StringSession.save(client.session)` tras iniciar sesión
  con `TelegramClient(...).start()`)

Solo hay que **subir estos archivos al repositorio** (push). El workflow
`.github/workflows/run.yml` se encarga de todo: instala dependencias,
restaura el artifact del session del bot, ejecuta `python bot.py` durante
hasta 350 minutos y guarda el session para la siguiente ejecución.

Requisitos: el bot debe ser miembro del chat donde se usan los enlaces, y la
cuenta usuario debe tener acceso al chat de origen del enlace.

### Ajustes opcionales (repository variables, con defecto afinado)

| Variable | Defecto | Descripción |
|---|---|---|
| `DL_WORKERS` | `8` | streams de descarga simultáneos |
| `UL_WORKERS` | `8` | streams de subida simultáneos |
| `DL_CLIENTS` | `4` | conexiones MTProto para descargar |
| `UL_CLIENTS` | `4` | conexiones MTProto para subir |
| `WINDOW_SLOTS` | `48` | partes en memoria (48 × 512 KB ≈ 24 MB) |
| `MAX_TRANSFERS` | `2` | transferencias simultáneas (cola para el resto) |
| `PROGRESS_EVERY` | `2.5` | segundos entre actualizaciones de progreso |
| `ALWAYS_BIG_UPLOAD` | `1` | usar la ruta de subida paralela para todo tamaño |

## Límites

- Bots: archivos de hasta **2 GB** (el motor usa la cuenta usuario para
  publicar archivos de hasta 4 GB si es premium — la cuenta debe ser
  miembro del chat destino).
- GitHub Actions corta la ejecución a los 350 min; el siguiente run
  programado continúa (los enlaces que estaban en curso se reinician).

## Pruebas

```bash
pip install -r requirements.txt pytest

# unitarias (sin red): motor, anillo, velocímetro, reintentos…
python -m pytest tests/test_unit.py -v

# en vivo (contra un grupo real de prueba): compara el bot original con
# el motor y verifica cada archivo con SHA-256
LIVE_API_ID=… LIVE_API_HASH=… LIVE_BOT_TOKEN=… LIVE_GROUP_ID=-100… \
    python tests/live_test.py --stage small
```
