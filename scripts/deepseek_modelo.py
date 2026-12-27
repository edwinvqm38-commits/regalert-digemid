"""Modelo de DeepSeek que usan todos los scripts.

`deepseek-chat` era un alias que DeepSeek anuncio retirar; hoy apunta a
`deepseek-flash` sin razonamiento. `deepseek-flash` razona por defecto, lo que
gastaria el limite de tokens antes de responder: por eso se desactiva.
https://api-docs.deepseek.com/guides/thinking_mode/
"""

DEEPSEEK_MODEL = "deepseek-flash"
PARAMETROS_MODELO = {"model": DEEPSEEK_MODEL, "thinking": {"type": "disabled"}}
