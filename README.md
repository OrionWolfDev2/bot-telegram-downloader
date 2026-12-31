# bot-telegram-downloader — gotd turbo ⚡

Bot de Telegram escrito en **Go con [gotd/td](https://github.com/gotd/td)** que,
al recibir un enlace `https://t.me/<chat>/<id_mensaje>`, descarga el archivo de
ese mensaje y lo publica en el chat donde se envió el enlace, con **progreso
minimalista en tiempo real** (barras ⬇/⬆, velocidad, ETA). Al terminar
 queda **solo el archivo** respondiendo al enlace: el mensaje de progreso
se elimina y no hay mensaje de resumen.

## Motor de transferencia

- **Descarga paralela**: N streams (`DL_THREADS`) del cliente gotd escriben
  rangos simultáneos fuera de orden sobre un anillo de reordenación.
- **Subida entrelazada**: mientras la descarga continúa, el uploader ya está
  subiendo partes de 512 KB con hasta `UL_THREADS` partes en vuelo sobre un
  pool de `UL_POOL` conexiones MTProto — el tiempo total es ~máx(⬇, ⬆), no la
  suma de ambos.
- **Memoria acotada**: la ventana deslizante de `WINDOW_SLOTS` partes
  (48 × 512 KB ≈ 24 MB) limita la RAM por transferencia; archivos de GB sin
  agotar la memoria del runner.
- **Robustez**: refresco automático de `file_reference` (gotd `fileref`),
  reintentos de descarga/subida por parte, cola de transferencias
  (`MAX_TRANSFERS`), deduplicación de enlaces, tolerancia a FLOOD_WAIT.
- **Límites**: el bot sube hasta 2 GB por archivo; por encima, publica la
  cuenta usuario (2 GB, o 4 GB si es premium y miembro del chat destino).

## Despliegue

Los secrets del repositorio ya están configurados:

| Secret | Descripción |
|---|---|
| `API_ID` / `API_HASH` | credenciales de una app en my.telegram.org |
| `BOT_TOKEN` | el bot que recibe enlaces y publica archivos |
| `USER_SESSION` | sesión string de la cuenta que descarga — **en formato Telethon o gotd** (auto-detectado) |

El workflow `.github/workflows/run.yml`:

1. Compila el bot con Go estable.
2. Lo ejecuta con un **supervisor** que lo mantiene vivo ~5h45m
   (reinicia si muere) y termina antes de que el runner se apague.
3. El schedule `0 */5 * * *` lanza un nuevo run cada 5 horas; con el grupo de
   concurrencia, el siguiente run se encola y arranca justo al acabar el
   anterior → **disponibilidad continua**.

La sesión del bot se firma de nuevo en cada ejecución (login por token,
barato); la del usuario viene del secret, así que no hay artifacts que
restaurar.

### Convertir la sesión de Telethon a gotd (opcional)

`USER_SESSION` acepta el string de Telethon tal cual. Si prefieres el formato
nativo de gotd:

```bash
go run ./cmd/gensession "1AZWarzsBu3itub…"   # o por stdin
# → gotd1:eyJWZXJzaW9uIjoxLCJEYXRhIjp7…}}
```

Copia la salida `gotd1:…` al secret `USER_SESSION`.

### Ajustes opcionales (repository variables)

| Variable | Defecto | Descripción |
|---|---|---|
| `DL_THREADS` | `8` | streams de descarga simultáneos |
| `UL_THREADS` | `8` | partes de subida en vuelo |
| `UL_POOL` | `8` | conexiones MTProto del pool de subida |
| `WINDOW_SLOTS` | `48` | partes en memoria (48 × 512 KB ≈ 24 MB) |
| `MAX_TRANSFERS` | `2` | transferencias simultáneas (resto en cola) |
| `PROGRESS_EVERY` | `2.5` | segundos entre ediciones del progreso |

## Uso

Envía al chat (donde el bot es miembro/admin) un enlace
`https://t.me/c/<id_chat>/<id_mensaje>` o `https://t.me/<username>/<id>`
apuntando a un mensaje con archivo. El bot muestra un progreso minimalista
y al final responde al enlace **solo con el archivo** (el mensaje de
progreso se elimina; no hay mensaje extra de resumen).

- `/start` · `/help` — bienvenida y instrucciones
- `/ping` — comprobar que está vivo
- Los **vídeos** se re-publican como vídeo (conservando dimensiones,
  duración y reproducción en streaming) y las **fotos** como fotos; el
  resto de archivos, como documentos.

La cuenta usuario debe tener acceso al chat de origen del enlace; el bot debe
poder escribir en el chat destino.

## Desarrollo

```bash
go build ./...          # compilar
go test ./...           # pruebas unitarias (anillo, sesión, render, parser)
go run ./cmd/gensession # convertir sesiones
```

Estructura:

```
main.go                  — arranque: cliente usuario + bot gotd
internal/config          — configuración por variables de entorno
internal/tgsession       — carga sesiones Telethon/gotd, genera gotd strings
internal/ring            — anillo de reordenación (descarga paralela → subida)
internal/transfer        — motor: resolver enlace, transferir, publicar
internal/ui              — renderizado minimalista del progreso
cmd/gensession           — conversor de sesiones
```

## Notas de seguridad

- La sesión de usuario es tan sensible como iniciar sesión en tu cuenta:
  no la uses en dos sitios a la vez (Telegram invalida la clave si la ve
  desde dos IPs simultáneas).
- `SESSION_DIR` guarda la sesión del bot y el estado de updates; se regenera
  en cada ejecución y no contiene nada de la cuenta usuario.
