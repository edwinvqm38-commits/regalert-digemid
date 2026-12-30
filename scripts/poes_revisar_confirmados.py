"""Segundo paso de la integracion de POES a Telegram: corre la revision CON
IA (agents/poes_revision_ia.py) sobre los POES que el usuario ya confirmo
tras ver la cotizacion (estado='confirmado_ia'). Usa el texto y los
procedimientos que ya se extrajeron en el paso mecanico -no vuelve a leer el
PDF ni a correr OCR.
"""

from __future__ import annotations

import argparse
import functools
import logging
import re
import sys
import time
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from agents.poes_analisis import ProcedimientoPoes  # noqa: E402
from agents.poes_informe_html import construir_informe_html  # noqa: E402
from agents.poes_revision_ia import IaSinServicio, formatear_reporte_ia, revisar_poes  # noqa: E402
from scripts import ia_poes  # noqa: E402
from scripts.poes_integracion import (  # noqa: E402
    avisar_admin,
    boton_web,
    buscar_normas_reales,
    call_ia_poes,
    cargar_normas_detalle,
    buscar_revision_anterior,
    enviar_documento_telegram_chat,
    generar_pdf_informe,
    enviar_mensaje_telegram_chat,
    escapar_html,
    get_supabase,
    guardar_informe_pdf,
    load_env,
    nombre_archivo_informe,
    verificar_enlaces,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s")
logger = logging.getLogger(__name__)

TABLE = "digemid_poes"
MAX_TELEGRAM_CHARS = 3800

# Un POES ya pagado solo se entrega si la IA respondio todo. Si falla, sigue en
# 'confirmado_ia' y se reintenta; el motivo y el conteo van en error_mensaje.
INTENTOS_SEGUIDOS = 3
MAX_INTENTOS = 8
ESPERA_REINTENTO = timedelta(hours=6)
MARCA_EN_ESPERA = "EN ESPERA"
# Una revision tarda unos 7 minutos. No se empieza otra cerca del limite del job:
# cortarla a medias obligaria a pagar la IA dos veces.
MINUTOS_POR_CORRIDA = 90


def intentos_previos(error_mensaje: str | None) -> int:
    m = re.match(r"REINTENTO (\d+)", error_mensaje or "")
    return int(m.group(1)) if m else 0


def toca_revisar(fila: dict, ahora: datetime) -> bool:
    """Tras varios intentos seguidos se espera, para no gastar en un fallo que persiste."""
    if intentos_previos(fila.get("error_mensaje")) < INTENTOS_SEGUIDOS:
        return True
    return ahora - datetime.fromisoformat(fila["updated_at"].replace("Z", "+00:00")) >= ESPERA_REINTENTO


def _procedimientos_desde_meta(meta: list[dict]) -> list[ProcedimientoPoes]:
    return [
        ProcedimientoPoes(
            numero=m["numero"],
            pagina_inicio=m["pagina_inicio"],
            paginas_fisicas=m.get("paginas_fisicas", 0),
            paginas_declaradas=m.get("paginas_declaradas"),
            inferido=bool(m.get("inferido", False)),
        )
        for m in meta
    ]


def _mensaje_resultado(texto: str) -> str:
    texto = escapar_html(texto)
    if len(texto) <= MAX_TELEGRAM_CHARS:
        return f"<b>Revisión con IA de tu POES</b>\n\n{texto}"
    # Se trunca DESPUES de escapar y sin dejar una entidad (&amp;) cortada a la mitad.
    corte = re.sub(r"&[a-z#0-9]{0,8}$", "", texto[:MAX_TELEGRAM_CHARS])
    return (
        "<b>Revisión con IA de tu POES</b>\n\n"
        f"{corte}...\n\n"
        "(Reporte truncado por longitud; el detalle completo queda guardado en tu registro.)"
    )


def _cita_en_reporte(clave: str, mecanico: dict | None) -> bool:
    """True si la norma `clave` aparece entre las citas del analisis mecanico."""
    from agents.poes_analisis import normalizar_clave
    norm = normalizar_clave(clave)
    if not norm or not mecanico:
        return False
    tipo, num, _anio = norm
    for etiquetas in (mecanico.get("normas") or {}).values():
        for etiqueta in etiquetas:
            if etiqueta.upper().startswith(f"{tipo} {num}"):
                return True
    return False


def _resumen_chat(reporte_ia) -> str:
    """Mensaje corto que acompana al informe: conteos, las acciones mas urgentes y como usar el HTML."""
    hallazgos = reporte_ia.hallazgos
    respaldados = [h for h in hallazgos if getattr(h, "origen", "ia") == "requisito_validado" or h.cita]
    sugerencias = len(hallazgos) - len(respaldados)
    altas = [h for h in respaldados if h.severidad == "alta"]
    lineas = [
        "<b>Revisión con IA de tu POES</b>",
        f"✅ <b>{len(respaldados)}</b> observaciones respaldadas por la norma ({len(altas)} de prioridad alta)."
        + (f"\n💡 {sugerencias} sugerencias opcionales de la IA (sin cita verificable)." if sugerencias else ""),
        *(
            [f"⚠️ <b>Revisión incompleta:</b> {len(reporte_ia.errores)} procedimiento(s) no se pudieron revisar; sin observaciones no significa conforme."]
            if reporte_ia.errores else []
        ),
    ]
    if altas:
        lineas.append("\n<b>Empieza por:</b>")
        vistos: set[str] = set()
        for h in sorted(altas, key=lambda x: x.pagina or x.pagina_inicio or 10**6):
            clave = h.descripcion[:60]
            if clave in vistos:
                continue
            vistos.add(clave)
            donde = f" (pág. {h.pagina or h.pagina_inicio})" if (h.pagina or h.pagina_inicio) else ""
            lineas.append(f"• {escapar_html(h.descripcion[:130])}{donde}")
            if len(vistos) == 3:
                break
    lineas.append(
        "\n📎 Te adjunto el <b>PDF</b> (para imprimir o archivar) y el <b>HTML interactivo</b>: ábrelo en el navegador "
        "para marcar lo corregido, buscar y filtrar pendientes; tu avance se guarda solo. Con «Copiar avance» y "
        "<code>/poesavance</code> lo registras aquí."
    )
    return "\n".join(lineas)[:1000]


def _entregar_informe(supabase, fila: dict, reporte_ia_texto: str) -> None:
    """Manda el informe HTML por Telegram; si no se puede, cae al texto plano."""
    chat_id = fila["chat_id"]
    poes_id = fila["id"]
    ia = fila["_reporte_ia"]
    try:
        normas = cargar_normas_detalle(supabase)
        # Solo se verifican las normas que el informe va a enlazar (las de la IA y las citadas).
        urls: list[str] = []
        usadas = {h.norma_ref for h in ia.hallazgos}
        usadas |= {k for k in normas if _cita_en_reporte(k, fila.get("reporte_mecanico"))}
        for clave in usadas:
            n = normas.get(clave) or {}
            urls += [n.get("pdf_url"), n.get("source_url")]
        documento = construir_informe_html(
            file_name=fila.get("file_name") or "POES",
            generado_en=datetime.now(timezone.utc),
            reporte_mecanico=fila.get("reporte_mecanico"),
            reporte_ia=asdict(ia),
            procedimientos_meta=fila.get("procedimientos_meta"),
            procedimiento_titulos=fila.get("procedimiento_titulos"),
            normas=normas,
            informe_id=str(poes_id)[:8],
            enlaces_ok=verificar_enlaces([u for u in urls if u]),
            revision_anterior=buscar_revision_anterior(supabase, fila),
        )
        titulo = fila.get("file_name") or "POES"
        pdf = generar_pdf_informe(documento, titulo)
        html_bytes = documento.encode("utf-8")
        if pdf:
            guardar_informe_pdf(supabase, fila, pdf)
            # El PDF es el principal (listo para imprimir en A4); el HTML va aparte, con casillas interactivas.
            enviado = enviar_documento_telegram_chat(
                chat_id, nombre_archivo_informe(titulo, "pdf"), pdf, _resumen_chat(ia), "application/pdf"
            )
            enviar_documento_telegram_chat(
                chat_id, nombre_archivo_informe(titulo, "html"), html_bytes,
                "Versión interactiva: marca las casillas y toca «Copiar avance».",
            )
            if enviado:
                return
        elif enviar_documento_telegram_chat(
            chat_id, nombre_archivo_informe(titulo, "html"), html_bytes, _resumen_chat(ia)
        ):
            return
    except Exception:
        logger.exception("No se pudo construir el informe HTML del POES %s", poes_id)
    enviar_mensaje_telegram_chat(chat_id, _mensaje_resultado(reporte_ia_texto))


def cargar_requisitos_validados(supabase) -> list[dict]:
    """Requisitos aprobados de la matriz (`validado_por` dice si fue una persona o una IA); si falla la lectura, la revision sigue sin ella."""
    try:
        return (
            supabase.table("digemid_poes_requisitos")
            .select("id, tema, requisito, norma_ref, articulo, cita, pagina_norma, validado_por")
            .eq("estado", "validado").eq("tipo_establecimiento", "botica_farmacia")
            .limit(300).execute().data or []
        )
    except Exception:
        logger.exception("No se pudieron leer los requisitos validados")
        return []


def _guardar(supabase, poes_id: str, **cambios) -> None:
    supabase.table(TABLE).update({**cambios, "updated_at": datetime.now(timezone.utc).isoformat()}).eq("id", poes_id).execute()


def _dejar_en_espera(supabase, fila: dict, motivo: str) -> None:
    """La cuenta de IA no responde: el POES sigue en cola y se avisa una sola vez."""
    if (fila.get("error_mensaje") or "").startswith(MARCA_EN_ESPERA):
        return
    _guardar(supabase, fila["id"], error_mensaje=f"{MARCA_EN_ESPERA}: {motivo}"[:500])
    avisar_admin(
        f"🚨 <b>Revisiones de POES detenidas</b>\n\n{escapar_html(motivo)}. Hay revisiones confirmadas en cola; "
        f"se completan solas cuando se resuelva. Saldo: {ia_poes.proveedor().saldo}"
    )
    enviar_mensaje_telegram_chat(
        fila["chat_id"],
        "⏳ Tu revisión con IA está confirmada, pero va a tardar más de lo normal por un problema del servicio. "
        "No tienes que hacer nada: te la mando aquí apenas esté lista.",
    )


def _reintentar_despues(supabase, fila: dict, errores: list[str]) -> None:
    """La IA fallo en parte de la revision: no se entrega un informe incompleto."""
    intento = intentos_previos(fila.get("error_mensaje")) + 1
    detalle = "; ".join(errores)
    if intento >= MAX_INTENTOS:
        raise RuntimeError(f"La IA fallo en {intento} intentos: {detalle}")
    _guardar(supabase, fila["id"], error_mensaje=f"REINTENTO {intento}: {detalle}"[:500])
    if intento == INTENTOS_SEGUIDOS:
        avisar_admin(
            f"⚠️ La revisión del POES <code>{fila['id']}</code> falló {intento} veces y se seguirá intentando cada "
            f"6 horas.\n\n{escapar_html(detalle[:600])}"
        )
        enviar_mensaje_telegram_chat(
            fila["chat_id"],
            "⏳ Tu revisión con IA está tardando más de lo normal. No tienes que hacer nada: te la mando aquí apenas esté completa.",
        )


def procesar_confirmado(supabase, fila: dict) -> bool:
    """False si la IA no tiene servicio: no vale la pena seguir con los demas."""
    poes_id = fila["id"]
    chat_id = fila["chat_id"]
    try:
        paginas_texto = fila.get("paginas_texto") or []
        procedimientos = _procedimientos_desde_meta(fila.get("procedimientos_meta") or [])
        if not procedimientos:
            raise ValueError("no se reconocio ningun procedimiento; no hay nada que revisar")

        reporte_ia = revisar_poes(
            paginas_texto,
            procedimientos,
            buscar_normas=functools.partial(buscar_normas_reales, supabase),
            llm=call_ia_poes,
            requisitos=cargar_requisitos_validados(supabase),
        )
        if reporte_ia.fallos_ia:
            logger.warning("POES %s: fallo la IA en %s consulta(s); no se entrega", poes_id, reporte_ia.fallos_ia)
            _reintentar_despues(supabase, fila, reporte_ia.errores)
            return True
        reporte_ia_texto = formatear_reporte_ia(reporte_ia)
        fila["_reporte_ia"] = reporte_ia

        supabase.table(TABLE).update({
            "estado": "revisado",
            "reporte_ia": asdict(reporte_ia),
            "reporte_ia_texto": reporte_ia_texto,
            "error_mensaje": None,
            "ultima_revision_ia_en": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", poes_id).execute()

        _entregar_informe(supabase, fila, reporte_ia_texto)
        teclado = boton_web(chat_id, poes_id)
        if teclado:
            enviar_mensaje_telegram_chat(
                chat_id, "🌐 Tus observaciones ya están en la web, listas para levantarlas una por una.", teclado
            )
        logger.info(
            "POES %s (%s) revisado con IA: %s hallazgo(s)", poes_id, chat_id, len(reporte_ia.hallazgos)
        )
    except IaSinServicio as exc:
        logger.error("POES %s en espera: %s", poes_id, exc)
        _dejar_en_espera(supabase, fila, str(exc))
        return False
    except Exception as exc:
        logger.exception("Fallo revisando con IA el POES %s", poes_id)
        supabase.table(TABLE).update({
            "estado": "error",
            "error_mensaje": f"{type(exc).__name__}: {exc}"[:500],
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", poes_id).execute()
        enviar_mensaje_telegram_chat(
            chat_id,
            "No pudimos completar la revisión con IA de tu POES por un error técnico. "
            "Tu pago/confirmación no se perdió: ya avisamos a soporte para resolverlo.",
        )
        avisar_admin(
            f"🚨 No se pudo completar la revisión confirmada del POES <code>{poes_id}</code> "
            f"({escapar_html(fila.get('file_name') or 'sin nombre')}). Hay que atender al cliente.\n\n"
            f"{escapar_html(f'{type(exc).__name__}: {exc}'[:600])}"
        )
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description="Corre la revision con IA de los POES ya confirmados por el usuario.")
    parser.add_argument("--limite", type=int, default=5, help="Maximo de POES a procesar en esta corrida.")
    args = parser.parse_args()

    load_env()
    supabase = get_supabase()

    confirmados = (
        supabase.table(TABLE)
        .select("id, chat_id, file_name, anterior_id, paginas_texto, procedimientos_meta, procedimiento_titulos, reporte_mecanico, error_mensaje, updated_at")
        .eq("estado", "confirmado_ia")
        .order("updated_at")
        .limit(100)
        .execute()
        .data
        or []
    )
    ahora = datetime.now(timezone.utc)
    confirmados = [f for f in confirmados if toca_revisar(f, ahora)][: args.limite]
    if not confirmados:
        logger.info("No hay POES confirmados pendientes de revision con IA.")
        return

    limite = time.monotonic() + MINUTOS_POR_CORRIDA * 60
    for fila in confirmados:
        if time.monotonic() > limite:
            logger.warning("Se acabo el tiempo de esta corrida; el resto sigue en cola.")
            break
        if not procesar_confirmado(supabase, fila):
            break


if __name__ == "__main__":
    main()
