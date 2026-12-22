"""Genera BORRADORES de la matriz de requisitos para POES desde normas ya cargadas.

Uso (workflow manual): python scripts/poes_requisitos_generar.py [--normas K1,K2] [--dry-run]

Cada requisito se guarda como 'borrador' con su cita literal verificada. Re-correr
es seguro: los ya existentes (por huella) no se duplican ni pierden su estado.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agents.poes_requisitos import (  # noqa: E402
    NORMAS_BOTICA,
    TIPO_BOTICA,
    extraer_requisitos,
    quitar_repetidos_de_otras_normas,
)
from scripts.poes_integracion import (  # noqa: E402
    call_deepseek_poes,
    enviar_mensaje_telegram_chat,
    escapar_html,
    get_supabase,
    load_env,
)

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


def tiene_requisitos(supabase, norma_ref: str) -> bool:
    filas = supabase.table(TABLE).select("id").eq("norma_ref", norma_ref).limit(1).execute().data
    return bool(filas)


def avisar_admin(nuevos: int, omitidas: dict[str, str]) -> None:
    """Avisa por Telegram al administrador: lo que debe validar y lo que falta cargar."""
    chat_id = os.getenv("TELEGRAM_ADMIN_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
    if not chat_id or not (nuevos or omitidas):
        return
    lineas = ["📋 <b>Matriz de requisitos para POES</b>"]
    if nuevos:
        lineas.append(f"Generé <b>{nuevos}</b> requisito(s) nuevo(s) con cita verificada. Escribe /requisitos para validarlos.")
    for norma, motivo in omitidas.items():
        lineas.append(f"⚠️ <code>{escapar_html(norma)}</code>: {escapar_html(motivo)}")
    if omitidas:
        lineas.append("Para cargar una norma: <code>/normapdf CLAVE</code>.")
    enviar_mensaje_telegram_chat(chat_id, "\n".join(lineas))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--normas", default="", help="document_key separados por coma (por defecto, las de botica)")
    parser.add_argument("--tipo", default=TIPO_BOTICA)
    parser.add_argument("--dry-run", action="store_true", help="no guarda, solo muestra")
    parser.add_argument("--forzar", action="store_true", help="vuelve a procesar normas que ya tienen requisitos")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    load_env()
    supabase = get_supabase()
    normas = [n.strip() for n in args.normas.split(",") if n.strip()] or NORMAS_BOTICA

    nuevos = 0
    omitidas: dict[str, str] = {}
    for clave in normas:
        if not args.forzar and not args.dry_run and tiene_requisitos(supabase, clave):
            logger.info("%s: ya tiene requisitos; se omite (usa --forzar para regenerar)", clave)
            continue
        paginas = cargar_paginas_norma(supabase, clave)
        resultado = extraer_requisitos(clave, paginas, call_deepseek_poes, args.tipo)
        if resultado.motivo_omitida:
            logger.warning("%s: %s", clave, resultado.motivo_omitida)
            omitidas[clave] = resultado.motivo_omitida
        logger.info("%s: %d requisitos verificados, %d descartados por cita no literal",
                    clave, len(resultado.requisitos), resultado.descartados)
        if args.dry_run or not resultado.requisitos:
            continue
        filas = [r.a_fila() for r in resultado.requisitos]
        existentes = (
            supabase.table(TABLE).select("norma_ref, cita").neq("norma_ref", clave)
            .in_("estado", ["borrador", "validado"]).limit(5000).execute().data or []
        )
        filas, repetidas = quitar_repetidos_de_otras_normas(filas, existentes)
        if repetidas:
            logger.info("%s: %d requisitos omitidos por repetir la cita de otra norma", clave, len(repetidas))
        if not filas:
            continue
        # ignore_duplicates: lo ya existente (y su estado de validacion) no se toca
        supabase.table(TABLE).upsert(filas, on_conflict="huella", ignore_duplicates=True).execute()
        nuevos += len(filas)
    logger.info("Listo. Requisitos procesados: %d (los ya existentes se conservan)", nuevos)
    if not args.dry_run:
        avisar_admin(nuevos, omitidas)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
