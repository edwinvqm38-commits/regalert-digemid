"""Cola de normas citadas por los POES que no estan en la base (digemid_normas).

Sin red propia: recibe el cliente de Supabase. Nunca debe romper el analisis de
un POES: quien la llama captura los errores (p. ej. si la tabla aun no existe).
"""

from __future__ import annotations

import re
from datetime import datetime, timezone

from agents.poes_analisis import normalizar_clave

TABLE = "digemid_normas_faltantes"
_ETIQUETA = re.compile(r"^(DS|RM|RD|LEY|DU|DL)\s+0*(\d+)(?:-(\d{4}))?$")


def parsear_etiqueta(etiqueta: str) -> tuple[str, int, int | None] | None:
    """'DS 19-2001' -> ('DS', 19, 2001); 'LEY 26842' -> ('LEY', 26842, None)."""
    m = _ETIQUETA.match((etiqueta or "").strip().upper())
    return (m.group(1), int(m.group(2)), int(m.group(3)) if m.group(3) else None) if m else None


def _ahora() -> str:
    return datetime.now(timezone.utc).isoformat()


def registrar_faltantes(supabase, poes_id: str, etiquetas: list[str]) -> int:
    """Suma una cita por POES (idempotente si el mismo POES se reanaliza).
    Una norma 'descartada' por un administrador no vuelve a la cola."""
    nuevas = 0
    for etiqueta in dict.fromkeys(e.strip().upper() for e in etiquetas):
        parsed = parsear_etiqueta(etiqueta)
        if not parsed:
            continue
        tipo, numero, anio = parsed
        filas = supabase.table(TABLE).select("etiqueta, estado, poes_ids, veces_citada").eq("etiqueta", etiqueta).execute().data or []
        if not filas:
            supabase.table(TABLE).insert({
                "etiqueta": etiqueta, "tipo": tipo, "numero": numero, "anio": anio,
                "veces_citada": 1, "poes_ids": [poes_id],
            }).execute()
            nuevas += 1
            continue
        fila = filas[0]
        if fila.get("estado") == "descartada" or poes_id in (fila.get("poes_ids") or []):
            continue
        supabase.table(TABLE).update({
            "veces_citada": int(fila.get("veces_citada") or 0) + 1,
            "poes_ids": list(fila.get("poes_ids") or []) + [poes_id],
            "ultima_vez": _ahora(),
            # Si el analisis la vuelve a ver como faltante, no esta realmente cargada.
            "estado": "pendiente",
        }).eq("etiqueta", etiqueta).execute()
    return nuevas


def marcar_cargadas(supabase, catalogo: dict[str, str | None]) -> int:
    """Pasa a 'cargada' las pendientes que ya existen en digemid_normas."""
    indexado: dict[tuple[str, int, int | None], str] = {}
    for clave in catalogo:
        norm = normalizar_clave(clave)
        if norm:
            indexado.setdefault(norm, clave)
    cargadas = 0
    for fila in supabase.table(TABLE).select("etiqueta").eq("estado", "pendiente").execute().data or []:
        parsed = parsear_etiqueta(fila["etiqueta"])
        if not parsed:
            continue
        tipo, numero, anio = parsed
        clave = indexado.get(parsed) or (
            next((c for (t, n, _a), c in indexado.items() if t == tipo and n == numero), None) if tipo == "LEY" else None
        )
        if clave:
            supabase.table(TABLE).update({"estado": "cargada", "document_key": clave}).eq("etiqueta", fila["etiqueta"]).execute()
            cargadas += 1
    return cargadas
