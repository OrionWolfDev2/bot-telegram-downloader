# Configura variables de entorno dummy ANTES de importar bot.
# El módulo bot.py solo necesita credenciales reales al conectar (main()).
import os
import sys

os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "0" * 32)
os.environ.setdefault("BOT_TOKEN", "1:dummy")
os.environ.setdefault("USER_SESSION", "")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
