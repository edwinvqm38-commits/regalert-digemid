"""Genera BORRADORES de la matriz de requisitos para POES desde normas ya cargadas.

Uso (workflow manual): python scripts/poes_requisitos_generar.py [--normas K1,K2] [--dry-run]

Cada requisito se guarda como 'borrador' con su cita literal verificada. Re-correr
es seguro: los ya existentes (por huella) no se duplican ni pierden su estado.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agents.poes_requisitos import NORMAS_BOTICA, TIPO_BOTICA, extraer_requisitos  # noqa: E402
from scripts.poes_integracion import call_deepseek_poes, get_supabase, load_env  # noqa: E402

logger = logging.getLogger(__name__)
TABLE = "digemid_poes_requisitos"


def cargar_paginas_norma(supabase, document_key: str) -> dict[int, str]:
    norma = supabase.table("digemid_normas").select("id").eq("document_key", document_key).limit(1).execute().data
    if not norma:
        return {}
    filas = (
        supabase.table("digemid_norma_paginas").select("page_number, text_raw")
        .eq("norma_id", norma[0]["id"]).order("page_number").execute().data or []
    )
    return {int(f["page_number"]): f.get("text_raw") or "" for f in filas}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--normas", default="", help="document_key separados por coma (por defecto, las de botica)")
    parser.add_argument("--tipo", default=TIPO_BOTICA)
    parser.add_argument("--dry-run", action="store_true", help="no guarda, solo muestra")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    load_env()
    supabase = get_supabase()
    normas = [n.strip() for n in args.normas.split(",") if n.strip()] or NORMAS_BOTICA

    nuevos = 0
    for clave in normas:
        paginas = cargar_paginas_norma(supabase, clave)
        resultado = extraer_requisitos(clave, paginas, call_deepseek_poes, args.tipo)
        if resultado.motivo_omitida:
            logger.warning("%s: %s", clave, resultado.motivo_omitida)
        logger.info("%s: %d requisitos verificados, %d descartados por cita no literal",
                    clave, len(resultado.requisitos), resultado.descartados)
        if args.dry_run or not resultado.requisitos:
            continue
        filas = [r.a_fila() for r in resultado.requisitos]
        # ignore_duplicates: lo ya existente (y su estado de validacion) no se toca
        supabase.table(TABLE).upsert(filas, on_conflict="huella", ignore_duplicates=True).execute()
        nuevos += len(filas)
    logger.info("Listo. Requisitos procesados: %d (los ya existentes se conservan)", nuevos)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
