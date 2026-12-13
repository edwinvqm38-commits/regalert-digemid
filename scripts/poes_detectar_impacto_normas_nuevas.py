"""Monitoreo diario: por cada POES ya revisado (estado='revisado'), pregunta
si alguna relacion normativa CONFIRMADA en las ultimas horas (deroga/modifica
una norma) exige actualizar ese manual, sin repetir la revision completa.
Usa agents.poes_revision_ia.revisar_poes con `titulos_existentes` (los
titulos que ya se guardaron en la revision original) y `procedimientos=[]`,
para correr solo el chequeo de "normas_recientes". Solo avisa al usuario
cuando SI hay algo que exige actualizar -no manda "sin novedades" cada dia.
"""

from __future__ import annotations

import argparse
import functools
import logging
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from agents.poes_revision_ia import formatear_reporte_ia, revisar_poes  # noqa: E402
from scripts.poes_integracion import (  # noqa: E402
    buscar_normas_reales,
    call_deepseek_poes,
    enviar_mensaje_telegram_chat,
    escapar_html,
    get_supabase,
    load_env,
    normas_recientes_reales,
    ventana_monitoreo_diario,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s")
logger = logging.getLogger(__name__)

TABLE = "digemid_poes"


def _mensaje_impacto(texto: str) -> str:
    return (
        "<b>⚠️ Normativa nueva que puede afectar tu POES</b>\n\n"
        f"{escapar_html(texto)}\n\n"
        "Revisa si corresponde actualizar tu manual. Esto es orientativo: lo valida el Director Técnico."
    )


def revisar_impacto_uno(supabase, fila: dict, desde) -> None:
    poes_id = fila["id"]
    chat_id = fila["chat_id"]
    titulos = fila.get("procedimiento_titulos") or []
    if not titulos:
        return

    try:
        reporte = revisar_poes(
            paginas=[],
            procedimientos=[],
            buscar_normas=functools.partial(buscar_normas_reales, supabase),
            llm=call_deepseek_poes,
            normas_recientes=functools.partial(normas_recientes_reales, supabase, desde),
            titulos_existentes=titulos,
        )
        if not reporte.hallazgos:
            return
        enviar_mensaje_telegram_chat(chat_id, _mensaje_impacto(formatear_reporte_ia(reporte)))
        logger.info("POES %s (%s): %s hallazgo(s) de impacto normativo", poes_id, chat_id, len(reporte.hallazgos))
    except Exception:
        logger.exception("Fallo revisando impacto normativo para POES %s", poes_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="Revisa si normativa reciente obliga a actualizar POES ya revisados.")
    parser.add_argument("--horas", type=int, default=25, help="Ventana de normas 'recientes' a considerar.")
    args = parser.parse_args()

    load_env()
    supabase = get_supabase()
    desde = ventana_monitoreo_diario(args.horas)

    revisados = (
        supabase.table(TABLE)
        .select("id, chat_id, procedimiento_titulos")
        .eq("estado", "revisado")
        .execute()
        .data
        or []
    )
    if not revisados:
        logger.info("No hay POES revisados para monitorear.")
        return

    for fila in revisados:
        revisar_impacto_uno(supabase, fila, desde)


if __name__ == "__main__":
    main()
