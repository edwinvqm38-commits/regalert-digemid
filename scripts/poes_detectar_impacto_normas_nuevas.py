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
from datetime import datetime, timezone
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


def _parse_ts(valor) -> datetime | None:
    if not valor:
        return None
    try:
        ts = datetime.fromisoformat(str(valor).replace("Z", "+00:00"))
    except ValueError:
        return None
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def desde_para(fila: dict, ventana_por_defecto: datetime) -> datetime:
    """Punto desde el cual buscar normas nuevas para ESTE POES: donde quedo su
    ultimo chequeo (o, si nunca se chequeo, su revision con IA). Asi una norma
    no se avisa dos veces ni se pierde si el cron se atrasa; la ventana fija
    solo se usa si el POES no tiene ninguna de las dos marcas."""
    return (
        _parse_ts(fila.get("impacto_revisado_hasta"))
        or _parse_ts(fila.get("ultima_revision_ia_en"))
        or ventana_por_defecto
    )


def revisar_impacto_uno(supabase, fila: dict, ventana_por_defecto: datetime) -> None:
    poes_id = fila["id"]
    chat_id = fila["chat_id"]
    titulos = fila.get("procedimiento_titulos") or []
    if not titulos:
        return

    inicio_corrida = datetime.now(timezone.utc)
    desde = desde_para(fila, ventana_por_defecto)

    try:
        reporte = revisar_poes(
            paginas=[],
            procedimientos=[],
            buscar_normas=functools.partial(buscar_normas_reales, supabase),
            llm=call_deepseek_poes,
            normas_recientes=functools.partial(normas_recientes_reales, supabase, desde),
            titulos_existentes=titulos,
        )
        if reporte.fallos_ia:
            # No se avanza la marca: esas normas se revisan en la proxima corrida.
            logger.warning("POES %s: fallo la IA (%s); se reintenta en la proxima corrida", poes_id, reporte.errores)
            return
        if reporte.hallazgos:
            if not enviar_mensaje_telegram_chat(chat_id, _mensaje_impacto(formatear_reporte_ia(reporte))):
                # No se pudo avisar: NO se avanza la marca, para reintentar manana.
                logger.warning("POES %s: hay impacto normativo pero no se pudo avisar a %s", poes_id, chat_id)
                return
            logger.info("POES %s (%s): %s hallazgo(s) de impacto normativo", poes_id, chat_id, len(reporte.hallazgos))
        supabase.table(TABLE).update({"impacto_revisado_hasta": inicio_corrida.isoformat()}).eq("id", poes_id).execute()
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
        .select("id, chat_id, procedimiento_titulos, impacto_revisado_hasta, ultima_revision_ia_en")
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
