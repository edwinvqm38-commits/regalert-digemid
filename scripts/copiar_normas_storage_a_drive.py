"""Copia a Drive los PDF de normas que ya estan respaldados en Supabase Storage.

Destino: DIGEMID/02_NORMATIVA/<document_key>/00_ORIGINAL/, la misma ruta que
usa download_normativa_pdfs_to_drive.py. A diferencia de ese script:

- toma el PDF de Storage, que es del que salio el texto, no de la web;
- solo registra drive_file_id, drive_file_url y drive_folder_id. No toca
  process_status ni crea assets pdf_original: un asset haria que
  extract_normativa_text_simple.py rechazara reprocesar la norma.

Se puede repetir: omite las normas que ya tienen drive_file_id y reutiliza por
nombre las carpetas y archivos existentes. Con --reemplazar actualiza en Drive
las normas indicadas cuyo PDF cambio en Storage; Drive conserva la version previa.
"""

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from download_normativa_pdfs_to_drive import (  # noqa: E402
    drive_ensure_folder,
    drive_upsert_pdf,
    get_supabase,
    load_env,
)
from google_drive_auth import get_drive_service  # noqa: E402

logger = logging.getLogger(__name__)

NORMAS_TABLE = "digemid_normas"
ASSET_TABLE = "digemid_norma_assets"
STORAGE_BUCKET = "digemid-documentos"
MAX_ERRORES_SEGUIDOS = 3


def normas_por_copiar(supabase, limite: int, claves: list[str] | None = None,
                      reemplazar: bool = False) -> list[dict]:
    consulta = (
        supabase.table(NORMAS_TABLE)
        .select("id, document_key, file_storage_path")
        .not_.is_("file_storage_path", "null")
        .order("document_key")
    )
    if not reemplazar:
        consulta = consulta.is_("drive_file_id", "null")
    if claves:
        consulta = consulta.in_("document_key", claves)
    filas = consulta.limit(1000).execute().data or []
    con_original = {
        a["norma_id"]
        for a in (
            supabase.table(ASSET_TABLE).select("norma_id")
            .eq("asset_tipo", "pdf_original")
            .not_.is_("drive_file_id", "null")
            .limit(1000).execute().data or []
        )
    }
    return [f for f in filas if f["id"] not in con_original][:limite]


def copiar_norma(supabase, service, carpeta_normativa: str, norma: dict, reemplazar: bool = False) -> str:
    contenido = supabase.storage.from_(STORAGE_BUCKET).download(norma["file_storage_path"])
    if not contenido.startswith(b"%PDF"):
        raise ValueError(f"{norma['file_storage_path']} no es un PDF")

    operaciones: list[dict] = []
    nombre = norma["document_key"].replace("/", "-").replace("\\", "-")
    carpeta = drive_ensure_folder(service, carpeta_normativa, nombre, True, operaciones)
    original = drive_ensure_folder(service, carpeta["id"], "00_ORIGINAL", True, operaciones)
    archivo = drive_upsert_pdf(
        service, original["id"], f"{nombre}__original.pdf", contenido, True, reemplazar, operaciones
    )
    # Drive informa el tamano guardado: si no coincide, no se registra la copia.
    if int(archivo.get("size") or 0) != len(contenido):
        raise ValueError(
            f"Drive guardo {archivo.get('size')} bytes y el original tiene {len(contenido)}"
        )
    supabase.table(NORMAS_TABLE).update({
        "drive_file_id": archivo["id"],
        "drive_file_url": f"https://drive.google.com/file/d/{archivo['id']}/view",
        "drive_folder_id": carpeta["id"],
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }).eq("id", norma["id"]).execute()
    return archivo["id"]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="Sin esto solo lista lo que copiaria.")
    parser.add_argument("--limit", type=int, default=400)
    parser.add_argument("--document-keys", default="", help="Solo estas normas, separadas por coma.")
    parser.add_argument("--excluir", default="", help="Normas que no se copian, separadas por coma.")
    parser.add_argument("--reemplazar", action="store_true",
                        help="Actualiza tambien las que ya estan en Drive. Exige --document-keys.")
    args = parser.parse_args()

    load_env()
    claves = [c.strip() for c in args.document_keys.split(",") if c.strip()]
    if args.reemplazar and not claves:
        parser.error("--reemplazar exige --document-keys")
    supabase = get_supabase()
    excluidas = {c.strip() for c in args.excluir.split(",") if c.strip()}
    normas = [
        n for n in normas_por_copiar(supabase, args.limit, claves or None, args.reemplazar)
        if n["document_key"] not in excluidas
    ]
    logger.info("Normas por copiar a Drive: %s", len(normas))
    if not args.apply:
        for norma in normas:
            logger.info("[dry-run] %s <- %s", norma["document_key"], norma["file_storage_path"])
        return 0

    raiz = os.getenv("GOOGLE_DRIVE_FOLDER_ID")
    if not raiz:
        raise ValueError("Falta GOOGLE_DRIVE_FOLDER_ID")
    service = get_drive_service()
    carpeta_normativa = drive_ensure_folder(service, raiz, "02_NORMATIVA", True, [])["id"]

    copiadas, errores, seguidos = 0, [], 0
    for norma in normas:
        try:
            copiar_norma(supabase, service, carpeta_normativa, norma, args.reemplazar)
            copiadas, seguidos = copiadas + 1, 0
            logger.info("%s copiada (%s/%s)", norma["document_key"], copiadas, len(normas))
        except Exception as error:
            errores.append(norma["document_key"])
            seguidos += 1
            logger.error("%s: %s", norma["document_key"], error)
            if seguidos >= MAX_ERRORES_SEGUIDOS:
                logger.error("%s errores seguidos: se detiene la copia", seguidos)
                break
    logger.info("Copiadas: %s | Con error: %s %s", copiadas, len(errores), errores)
    return 1 if errores else 0


if __name__ == "__main__":
    raise SystemExit(main())
