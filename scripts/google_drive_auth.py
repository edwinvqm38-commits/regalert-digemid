"""Autenticacion unica para Google Drive, con cuenta de servicio.

Antes, CADA script que subia algo a Drive (9 en total) tenia su propia copia
de get_drive_service(), cada una con su propio flujo OAuth de usuario
(GOOGLE_OAUTH_CLIENT_JSON + GOOGLE_OAUTH_TOKEN_JSON). Ese token vencia cada
~7 dias mientras el proyecto de Google Cloud siguiera en estado "Testing"
-y dejo de funcionar sin que nadie lo notara durante meses, bloqueando en
silencio el respaldo de PDFs (y, en el caso de digemid_normas, el puente
completo de normativa quedo sin poder marcarse como respaldada).

Una cuenta de servicio no tiene ese problema: no vence por tiempo, no
requiere reautorizacion interactiva. Solo necesita que la carpeta de Drive
ya este COMPARTIDA con el correo de la cuenta de servicio (igual que se
comparte con una persona) -eso se hizo una vez, a mano, fuera de este
repositorio.

Variable de entorno usada: GOOGLE_SERVICE_ACCOUNT_JSON (contenido JSON
completo de la clave de la cuenta de servicio, tal como se pega en un
secreto de GitHub Actions). GOOGLE_SERVICE_ACCOUNT_JSON_PATH (ruta a un
archivo .json local) sirve como alternativa para desarrollo local.
"""

from __future__ import annotations

import json
import os

from google.auth.exceptions import RefreshError
from google.auth.transport.requests import Request
from google.oauth2 import service_account
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

SCOPES = ["https://www.googleapis.com/auth/drive"]


def _credenciales_oauth_usuario():
    """Credenciales OAuth de usuario desde los secretos nuevos (CLIENT_ID/SECRET/REFRESH_TOKEN) o los
    antiguos (GOOGLE_OAUTH_CLIENT_JSON + GOOGLE_OAUTH_TOKEN_JSON). Se comprueba que el refresh token
    siga vivo; si esta vencido o revocado se avisa y se devuelve None (cae a la cuenta de servicio)."""
    client_id = os.getenv("GOOGLE_OAUTH_CLIENT_ID")
    client_secret = os.getenv("GOOGLE_OAUTH_CLIENT_SECRET")
    refresh_token = os.getenv("GOOGLE_OAUTH_REFRESH_TOKEN")
    token_uri = "https://oauth2.googleapis.com/token"

    if not (client_id and client_secret and refresh_token):
        try:
            cliente_raw = os.getenv("GOOGLE_OAUTH_CLIENT_JSON")
            token_raw = os.getenv("GOOGLE_OAUTH_TOKEN_JSON")
            if not (cliente_raw and token_raw):
                return None
            cliente = json.loads(cliente_raw)
            cliente = cliente.get("installed") or cliente.get("web") or cliente
            token = json.loads(token_raw)
            client_id = cliente.get("client_id")
            client_secret = cliente.get("client_secret")
            refresh_token = token.get("refresh_token")
            token_uri = cliente.get("token_uri") or token_uri
        except (ValueError, AttributeError):
            print("AVISO: GOOGLE_OAUTH_CLIENT_JSON / GOOGLE_OAUTH_TOKEN_JSON no son JSON validos; se ignoran.")
            return None
        if not (client_id and client_secret and refresh_token):
            return None

    creds = Credentials(
        token=None,
        refresh_token=refresh_token,
        token_uri=token_uri,
        client_id=client_id,
        client_secret=client_secret,
        scopes=SCOPES,
    )
    try:
        creds.refresh(Request())
    except RefreshError as exc:
        print(
            f"AVISO: el permiso OAuth de usuario no sirve ({exc}); probablemente vencio (proyecto en 'Testing') "
            "o fue revocado. Se usa la cuenta de servicio, que no puede subir archivos nuevos a un Drive personal."
        )
        return None
    return creds


def get_drive_service():
    """Construye el cliente de la API de Drive v3 autenticado con la cuenta
    de servicio. Lanza ValueError con un mensaje claro si falta la
    credencial -nunca intenta adivinar ni cae de vuelta al flujo OAuth
    viejo."""
    # Preferido: OAuth de USUARIO con refresh token. Los archivos que se suben quedan a nombre de la
    # persona y usan SU espacio de Drive; una cuenta de servicio con Gmail personal no tiene cuota
    # propia y Drive responde "storageQuotaExceeded". El refresh token no vence si el proyecto de
    # Google Cloud esta publicado "En produccion" (en "Testing" vence a los 7 dias).
    oauth = _credenciales_oauth_usuario()
    if oauth is not None:
        return build("drive", "v3", credentials=oauth)

    raw_json = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    if raw_json:
        info = json.loads(raw_json)
        creds = service_account.Credentials.from_service_account_info(info, scopes=SCOPES)
        return build("drive", "v3", credentials=creds)

    json_path = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON_PATH")
    if json_path:
        creds = service_account.Credentials.from_service_account_file(json_path, scopes=SCOPES)
        return build("drive", "v3", credentials=creds)

    raise ValueError(
        "Falta GOOGLE_SERVICE_ACCOUNT_JSON (contenido del JSON de la cuenta de "
        "servicio) o GOOGLE_SERVICE_ACCOUNT_JSON_PATH (ruta local al archivo)."
    )
