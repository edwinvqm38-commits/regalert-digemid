"""Comprueba que cada PDF de norma y de alerta este en su carpeta de Drive.

Rutas esperadas:
  DIGEMID/02_NORMATIVA/<document_key>/00_ORIGINAL/<archivo>
  DIGEMID/01_ALERTAS/<anio>/<document_key>/00_ORIGINAL/<archivo>

Se consulta Drive, no solo Supabase: alguien pudo mover o borrar un archivo.
Solo lee, salvo con --ordenar <norma>, que mueve el PDF de esa norma desde la
carpeta de la norma a su subcarpeta 00_ORIGINAL.
"""

import argparse
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from download_normativa_pdfs_to_drive import (  # noqa: E402
    drive_ensure_folder,
    get_supabase,
    load_env,
)
from google_drive_auth import get_drive_service  # noqa: E402

logger = logging.getLogger(__name__)

CARPETA = "application/vnd.google-apps.folder"


def ruta_de(item_id: str | None, items: dict[str, dict]) -> list[str]:
    """Nombres desde la carpeta conocida mas alta hasta el elemento."""
    nombres: list[str] = []
    while item_id in items and len(nombres) < 20:
        nombres.insert(0, items[item_id]["name"])
        item_id = (items[item_id].get("parents") or [None])[0]
    return nombres


def en_su_carpeta(document_key: str, ruta: list[str]) -> bool:
    nombre = document_key.replace("/", "-").replace("\\", "-")
    return ruta[-4:-1] == ["02_NORMATIVA", nombre, "00_ORIGINAL"]


def alerta_en_su_carpeta(document_key: str, anio: str, ruta: list[str]) -> bool:
    nombre = f"ALERTA-{document_key}".replace("/", "-").replace("\\", "-")
    return ruta[-5:-1] == ["01_ALERTAS", anio, nombre, "00_ORIGINAL"]


def ordenar_norma(service, clave: str, archivo: str, items: dict[str, dict]) -> None:
    """Mueve el PDF de la carpeta de su norma a la subcarpeta 00_ORIGINAL."""
    nombre = clave.replace("/", "-").replace("\\", "-")
    ruta = ruta_de(archivo, items)
    if ruta[-3:-1] != ["02_NORMATIVA", nombre]:
        raise ValueError(f"{clave}: el PDF no esta suelto en su carpeta ({'/'.join(ruta)})")
    carpeta = items[archivo]["parents"][0]
    original = drive_ensure_folder(service, carpeta, "00_ORIGINAL", True, [])
    items[original["id"]] = {"name": "00_ORIGINAL", "parents": [carpeta]}
    items[archivo] = service.files().update(
        fileId=archivo, addParents=original["id"], removeParents=carpeta,
        fields="id, name, parents", supportsAllDrives=True,
    ).execute()
    logger.info("%s: movida a %s", clave, "/".join(ruta_de(archivo, items)))


def listar(service, consulta: str) -> dict[str, dict]:
    items, token = {}, None
    while True:
        respuesta = service.files().list(
            q=f"trashed = false and {consulta}",
            fields="nextPageToken, files(id, name, parents)",
            pageSize=1000, pageToken=token,
            supportsAllDrives=True, includeItemsFromAllDrives=True,
        ).execute()
        items.update({f["id"]: f for f in respuesta.get("files", [])})
        token = respuesta.get("nextPageToken")
        if not token:
            return items


def archivos_registrados(supabase) -> list[tuple[str, str]]:
    normas = (
        supabase.table("digemid_normas").select("id, document_key, drive_file_id")
        .limit(1000).execute().data or []
    )
    originales = {
        a["norma_id"]: a["drive_file_id"]
        for a in (
            supabase.table("digemid_norma_assets").select("norma_id, drive_file_id")
            .eq("asset_tipo", "pdf_original").not_.is_("drive_file_id", "null")
            .limit(1000).execute().data or []
        )
    }
    pares = [(n["document_key"], n["drive_file_id"] or originales.get(n["id"])) for n in normas]
    return sorted((clave, archivo) for clave, archivo in pares if archivo)


def informar_alertas(supabase, items: dict[str, dict]) -> None:
    alertas = (
        supabase.table("digemid_documentos").select("document_key, published_date, drive_file_id, raw")
        .eq("source_type", "alerta").order("document_key").limit(1000).execute().data or []
    )
    fuera, sueltos = 0, 0
    for alerta in alertas:
        clave, anio = alerta["document_key"], str(alerta["published_date"])[:4]
        ruta = ruta_de(alerta["drive_file_id"], items)
        if alerta_en_su_carpeta(clave, anio, ruta):
            continue
        # Las primeras alertas se subieron sueltas y despues se copiaron a su
        # carpeta; Supabase sigue apuntando al archivo suelto.
        copia = ((alerta.get("raw") or {}).get("drive_structure") or {}).get("copied_pdf_drive_file_id")
        if alerta_en_su_carpeta(clave, anio, ruta_de(copia, items)):
            sueltos += 1
            logger.info("Alerta %s: en su carpeta; duplicado suelto %s", clave, "/".join(ruta))
        else:
            fuera += 1
            logger.warning("Alerta %s: %s", clave, "/".join(ruta) or "no esta en Drive")
    logger.info("Alertas registradas: %s | en su carpeta: %s | fuera: %s | con duplicado suelto: %s",
                len(alertas), len(alertas) - fuera, fuera, sueltos)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ordenar", default="", help="Norma cuyo PDF se mueve a su 00_ORIGINAL.")
    args = parser.parse_args()
    load_env()
    service = get_drive_service()
    correo = service.about().get(fields="user(emailAddress)").execute()["user"]["emailAddress"]
    usuario, _, dominio = correo.partition("@")
    logger.info("Cuenta: %s***@%s", usuario[:3], dominio)
    raiz = service.files().get(
        fileId=os.environ["GOOGLE_DRIVE_FOLDER_ID"], fields="name, ownedByMe, shared", supportsAllDrives=True
    ).execute()
    logger.info("Raiz: %s | propia: %s | compartida: %s", raiz["name"], raiz.get("ownedByMe"), raiz.get("shared"))

    items = listar(service, f"mimeType = '{CARPETA}'")
    for carpeta in items.values():
        if carpeta["name"] in ("01_ALERTAS", "02_NORMATIVA"):
            logger.info("Carpeta: https://drive.google.com/drive/folders/%s en %s",
                        carpeta["id"], "/".join(ruta_de(carpeta["id"], items)))
    items.update(listar(service, "mimeType = 'application/pdf'"))

    supabase = get_supabase()
    registrados = archivos_registrados(supabase)
    if args.ordenar:
        ordenar_norma(service, args.ordenar, dict(registrados)[args.ordenar], items)
    fuera = 0
    for clave, archivo in registrados:
        ruta = ruta_de(archivo, items)
        if not en_su_carpeta(clave, ruta):
            fuera += 1
            logger.warning("%s: %s", clave, "/".join(ruta) or "no esta en Drive")
    logger.info("Normas con PDF en Drive: %s | en su carpeta: %s | fuera: %s",
                len(registrados), len(registrados) - fuera, fuera)
    informar_alertas(supabase, items)
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s")
    raise SystemExit(main())
