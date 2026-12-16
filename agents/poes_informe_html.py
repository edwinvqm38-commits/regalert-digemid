"""Informe HTML del estado de un POES, pensado para IMPRIMIR EN A4 y tambien
para leerse en celular y PC.

Funcion pura (sin red ni Supabase): recibe los reportes ya guardados y el
detalle de las normas, y devuelve un unico HTML autocontenido (sin recursos
externos). Estructura de papel:

  1. Encabezado con datos del documento y ESTADO GENERAL (semaforo con texto).
  2. Checklist de levantamiento de observaciones (A: contenido segun IA,
     N: citas normativas, E: estructura del documento, R: revision incompleta),
     con casillas Levantada / Por confirmar / No aplica, responsable y fecha.
  3. Anexo de referencias normativas: cada norma lleva un numero [n] y su URL
     impresa en texto (en papel un hipervinculo no se puede tocar).
  4. Bloque de validacion y firma (Director Tecnico) y limitaciones.

Todo texto dinamico (IA, PDF del usuario, base de normas) se escapa; los
enlaces solo se aceptan si son http(s).
"""

from __future__ import annotations

import html
import re
from dataclasses import dataclass, field
from datetime import datetime
from difflib import SequenceMatcher
from urllib.parse import quote_plus

from agents.poes_analisis import extraer_citas, normalizar_clave
from agents.poes_revision_ia import _normalizar

ORDEN_SEV = {"alta": 0, "media": 1, "baja": 2}
ETIQUETA_TIPO = {
    "falta": "Falta en el POES",
    "desactualizado": "Desactualizado",
    "inconsistente": "Inconsistente con la norma",
}
ACCION_TIPO = {
    "falta": "Agregar esta sección o paso al procedimiento.",
    "desactualizado": "Actualizar el texto del procedimiento según la norma vigente.",
    "inconsistente": "Corregir el procedimiento para que no contradiga la norma.",
}
ETIQUETA_VIGENCIA = {
    "vigente": ("Vigente", "ok"),
    "modificada": ("Modificada", "warn"),
    "derogada": ("Derogada", "bad"),
}
ESTADO_CITA = {
    # estado -> (prioridad, descripcion, accion)
    "derogada": ("alta", "norma DEROGADA: ya no rige", "Reemplazar la cita por la norma que la sustituye."),
    "modificada": ("media", "norma MODIFICADA", "Verificar el texto vigente y ajustar lo que cite."),
    "otro_estado": ("media", "estado de vigencia sin confirmar", "Verificar su estado en la fuente oficial."),
    "no_esta_en_base": ("baja", "norma que no está en la base de RegAlert", "Verificar manualmente su vigencia."),
}
ETIQUETA_SEV = {"alta": "ALTA", "media": "MEDIA", "baja": "BAJA"}


def _e(valor) -> str:
    return html.escape("" if valor is None else str(valor), quote=True)


def _url(valor) -> str | None:
    texto = valor.strip() if isinstance(valor, str) else ""
    return texto if re.match(r"^https?://", texto, re.I) else None


def _enlace(texto: str, url: str | None) -> str:
    if not url:
        return _e(texto)
    return f'<a href="{_e(url)}" target="_blank" rel="noopener noreferrer">{_e(texto)}</a>'


def _insignia_vigencia(vigencia: str | None) -> str:
    etiqueta, clase = ETIQUETA_VIGENCIA.get((vigencia or "").lower(), ("Estado no determinado", "muted"))
    return f'<span class="badge {clase}">{_e(etiqueta)}</span>'


def _insignia_sev(sev: str) -> str:
    return f'<span class="badge sev-{_e(sev)}">{_e(ETIQUETA_SEV.get(sev, sev.upper()))}</span>'


def _enlace_ok(url: str | None, enlaces_ok: dict[str, bool] | None) -> str | None:
    """None si no es http(s) o si la verificacion previa dijo que NO abre."""
    url = _url(url)
    if not url:
        return None
    if enlaces_ok is not None and enlaces_ok.get(url) is False:
        return None
    return url


_ETIQUETA_NORMALIZADA = re.compile(r"^\s*(DS|RM|RD|LEY|DU|DL)\s+0*(\d+)(?:\s*-\s*(\d{2,4}))?\s*$", re.I)


def _citas_de_etiqueta(etiqueta: str) -> list[tuple[str, int, int | None]]:
    """Las etiquetas que produce analizar_poes ('DS 14-2011', 'LEY 29459') se
    leen directo; extraer_citas solo entiende el texto libre ('D.S. N° 14-2011')."""
    m = _ETIQUETA_NORMALIZADA.match(etiqueta)
    if m:
        anio = int(m.group(3)) if m.group(3) else None
        if anio is not None and anio < 100:
            anio += 1900 if anio >= 30 else 2000
        tipo = m.group(1).upper()
        return [(tipo, int(m.group(2)), anio if tipo != "LEY" else None)]
    return extraer_citas(etiqueta)


def _indexar_normas(normas: dict[str, dict]) -> dict[tuple[str, int, int | None], str]:
    indice: dict[tuple[str, int, int | None], str] = {}
    for clave in normas:
        norm = normalizar_clave(clave)
        if norm:
            indice.setdefault(norm, clave)
    return indice


def _resolver_cita(etiqueta: str, indice: dict) -> str | None:
    """'DS 15-2009' -> document_key de la base, o None si no esta."""
    for tipo, num, anio in _citas_de_etiqueta(etiqueta):
        hallado = indice.get((tipo, num, anio))
        if not hallado and tipo == "LEY":
            hallado = next((c for (t, n, _a), c in indice.items() if t == "LEY" and n == num), None)
        if hallado:
            return hallado
    return None


class _Referencias:
    """Numera las normas [n] en orden de aparicion para el anexo."""

    def __init__(self) -> None:
        self.orden: dict[str, int] = {}
        self.obs: dict[str, list[str]] = {}

    def numero(self, clave: str, codigo: str) -> int:
        n = self.orden.setdefault(clave, len(self.orden) + 1)
        self.obs.setdefault(clave, []).append(codigo)
        return n


def _chips_ref(nums: list[int]) -> str:
    return " ".join(f'<a class="ref" href="#ref-{n}">[{n}]</a>' for n in nums)


@dataclass
class Fila:
    origen: str  # A contenido (IA) · N citas · E estructura · R revision incompleta
    grupo: str
    sev: str
    titulo: str
    texto: str
    accion: str
    refs: list[int] = field(default_factory=list)
    banderas: list[str] = field(default_factory=list)
    articulo: str | None = None
    cita: str | None = None
    aplica_a: list[str] = field(default_factory=list)
    huellas: list[tuple] = field(default_factory=list)
    comparacion: str | None = None  # 'nueva' | 'persistente' (si hay revision anterior)
    levantada_antes: bool = False
    codigo: str = ""


def _huella(h: dict) -> tuple:
    return (h.get("numero"), h.get("norma_ref"), h.get("tipo"))


def _etiqueta_poe(h: dict) -> str:
    if h.get("numero") is not None:
        return f"POE {int(h['numero']):03d}"
    return h.get("procedimiento") or "Manual completo"


def _agrupar_hallazgos(hallazgos: list[dict]) -> list[list[dict]]:
    """Une observaciones casi identicas (misma norma y tipo, texto parecido) que la
    IA repite en varios procedimientos: una sola fila con 'aplica a ...'."""
    grupos: list[tuple[tuple, str, list[dict]]] = []
    for h in sorted(hallazgos, key=lambda x: ORDEN_SEV.get(x.get("severidad"), 3)):
        clave = (h.get("norma_ref"), h.get("tipo"))
        texto = _normalizar(h.get("descripcion", ""))
        for gclave, gtexto, items in grupos:
            if gclave == clave and SequenceMatcher(None, gtexto, texto).ratio() >= 0.8:
                items.append(h)
                break
        else:
            grupos.append((clave, texto, [h]))
    return [items for _c, _t, items in grupos]


def construir_filas(mec: dict, ia: dict, normas: dict[str, dict], refs: _Referencias) -> list[Fila]:
    """Filas del checklist, deterministas: la misma entrada da los mismos codigos
    (A-01, N-02...), asi el avance que el usuario reporta se puede mapear despues."""
    indice = _indexar_normas(normas)
    citadas = mec.get("normas", {}) or {}
    errores_ia = [e for e in ia.get("errores", []) if e]
    filas: list[Fila] = []

    # A: contenido segun IA. Primero lo que aplica a varios procedimientos, luego por POE.
    hallazgos = [dict(h) for h in ia.get("hallazgos", []) if isinstance(h, dict)]
    grupos = _agrupar_hallazgos(hallazgos)

    def _fila_a(items: list[dict], grupo: str) -> Fila:
        principal = items[0]
        clave = principal.get("norma_ref", "")
        norma = normas.get(clave)
        banderas = []
        if norma and (norma.get("estado_vigencia") or "").lower() != "vigente":
            banderas.append("Verificar vigencia de la norma")
        elif not norma:
            banderas.append("Norma fuera de la base: confirmar")
        con_cita = next((i for i in items if i.get("cita")), None) or principal
        aplica = []
        for i in items:
            et = _etiqueta_poe(i)
            if et not in aplica:
                aplica.append(et)
        return Fila(
            origen="A", grupo=grupo, sev=principal.get("severidad", "baja"),
            titulo=ETIQUETA_TIPO.get(principal.get("tipo", ""), principal.get("tipo", "")),
            texto=principal.get("descripcion", ""),
            accion=ACCION_TIPO.get(principal.get("tipo", ""), "Revisar este punto."),
            banderas=banderas, articulo=con_cita.get("articulo"), cita=con_cita.get("cita"),
            aplica_a=aplica if len(aplica) > 1 else [], huellas=[_huella(i) for i in items],
            refs=[0] if clave else [],  # se numera al ordenar (abajo)
        )

    generales = [g for g in grupos if len({_etiqueta_poe(i) for i in g}) >= 2]
    por_poe: dict[tuple, list[list[dict]]] = {}
    for g in grupos:
        if g in generales:
            continue
        i0 = g[0]
        clave_poe = (i0.get("numero") if i0.get("numero") is not None else 10**6, _etiqueta_poe(i0), i0.get("pagina_inicio"))
        por_poe.setdefault(clave_poe, []).append(g)
    ordenadas: list[tuple[str, list[dict]]] = []
    for g in sorted(generales, key=lambda g: ORDEN_SEV.get(g[0].get("severidad"), 3)):
        ordenadas.append(("Observaciones que aplican a varios procedimientos", g))
    for (num, et, pag), gs in sorted(por_poe.items(), key=lambda kv: kv[0][:2]):
        etiqueta = et
        if num != 10**6:
            etiqueta = f"{et} — {gs[0][0].get('procedimiento', '')}"
            if pag:
                etiqueta += f" · desde la pág. {int(pag)}"
        for g in sorted(gs, key=lambda g: ORDEN_SEV.get(g[0].get("severidad"), 3)):
            ordenadas.append((etiqueta, g))
    for i, (grupo, items) in enumerate(ordenadas, 1):
        f = _fila_a(items, grupo)
        f.codigo = f"A-{i:02d}"
        if f.refs:
            f.refs = [refs.numero(items[0].get("norma_ref", ""), f.codigo)]
        filas.append(f)

    # N: citas normativas del documento
    n_idx = 0
    for estado in ("derogada", "modificada", "otro_estado", "no_esta_en_base"):
        for cita in citadas.get(estado, []):
            n_idx += 1
            codigo = f"N-{n_idx:02d}"
            clave = _resolver_cita(cita, indice)
            n = refs.numero(clave or f"cita:{cita}", codigo)
            sev, desc, accion = ESTADO_CITA[estado]
            filas.append(Fila(
                origen="N", grupo="Citas normativas del documento", sev=sev, titulo=f"Cita a {cita}",
                texto=f"El POES cita {cita}: {desc}.", accion=accion, refs=[n], codigo=codigo,
                banderas=["Verificar con la fuente oficial"] if estado != "derogada" else [],
                huellas=[("cita", cita)],
            ))

    # E: estructura del documento
    e_idx = 0
    for sev, titulo, items in (
        ("alta", "Páginas faltantes", mec.get("incompletos", [])),
        ("media", "Índice contra cuerpo", mec.get("indice_inconsistente", [])),
        ("media", "Fecha de vigencia vencida", mec.get("vigencia_vencida", [])),
        ("baja", "Aviso del análisis", mec.get("avisos", [])),
    ):
        for item in items:
            e_idx += 1
            filas.append(Fila(
                origen="E", grupo="Estructura y vigencia del documento", sev=sev, titulo=titulo, texto=str(item),
                accion="Completar o corregir el documento." if titulo != "Fecha de vigencia vencida"
                else "Actualizar la fecha de vigencia / revisión y registrar la nueva versión.",
                codigo=f"E-{e_idx:02d}", huellas=[("estructura", titulo, str(item))],
            ))
    if mec.get("paginas_sin_texto"):
        e_idx += 1
        filas.append(Fila(
            origen="E", grupo="Estructura y vigencia del documento", sev="media", titulo="Páginas sin texto legible",
            texto="Páginas: " + ", ".join(str(p) for p in mec["paginas_sin_texto"]),
            accion="Revisar manualmente estas páginas (escaneo ilegible).", codigo=f"E-{e_idx:02d}",
        ))

    # R: revision con IA incompleta
    for r_idx, err in enumerate(errores_ia, 1):
        filas.append(Fila(
            origen="R", grupo="Revisión con IA no realizada", sev="media", titulo="No se pudo revisar",
            texto=str(err), accion="Revisar manualmente este procedimiento o tema.", codigo=f"R-{r_idx:02d}",
        ))
    return filas


def codigos_a_huellas(reporte_mecanico: dict | None, reporte_ia: dict | None, normas: dict[str, dict]) -> dict[str, list[tuple]]:
    """{codigo de fila: huellas} para mapear el avance guardado a las observaciones."""
    filas = construir_filas(reporte_mecanico or {}, reporte_ia or {}, normas, _Referencias())
    return {f.codigo: f.huellas for f in filas}


def _comparar(filas: list[Fila], anterior: dict | None, normas: dict[str, dict]) -> dict | None:
    """Marca cada fila como nueva/persistente frente a la revision anterior y arma
    la lista de observaciones resueltas. None si no hay revision anterior."""
    if not anterior:
        return None
    ia_ant = anterior.get("reporte_ia") or {}
    hall_ant = [h for h in ia_ant.get("hallazgos", []) if isinstance(h, dict)]
    huellas_ant = {_huella(h) for h in hall_ant}
    mapa = codigos_a_huellas(anterior.get("reporte_mecanico"), ia_ant, normas)
    avance = anterior.get("avance") or {}
    lev_ant: set[tuple] = set()
    for codigo in avance.get("lev", []):
        lev_ant.update(mapa.get(codigo, []))
    actuales: set[tuple] = set()
    nuevas = persistentes = 0
    for f in filas:
        if f.origen != "A":
            continue
        actuales.update(f.huellas)
        if any(h in huellas_ant for h in f.huellas):
            f.comparacion = "persistente"
            f.levantada_antes = any(h in lev_ant for h in f.huellas)
            persistentes += 1
        else:
            f.comparacion = "nueva"
            nuevas += 1
    resueltas = [h for h in hall_ant if _huella(h) not in actuales]
    return {"fecha": anterior.get("fecha"), "nuevas": nuevas, "persistentes": persistentes, "resueltas": resueltas}


def construir_informe_html(
    *,
    file_name: str,
    generado_en: datetime,
    reporte_mecanico: dict | None,
    reporte_ia: dict | None,
    procedimientos_meta: list[dict] | None,
    procedimiento_titulos: list[str] | None,
    normas: dict[str, dict],
    informe_id: str | None = None,
    enlaces_ok: dict[str, bool] | None = None,
    revision_anterior: dict | None = None,
) -> str:
    mec = reporte_mecanico or {}
    ia = reporte_ia or {}
    metas = procedimientos_meta or []
    errores_ia = [e for e in ia.get("errores", []) if e]
    citadas = mec.get("normas", {}) or {}
    refs = _Referencias()
    filas = construir_filas(mec, ia, normas, refs)
    comparacion = _comparar(filas, revision_anterior, normas)

    conteo = {s: sum(1 for f in filas if f.origen == "A" and f.sev == s) for s in ORDEN_SEV}
    n_obs_a = sum(1 for f in filas if f.origen == "A")
    n_estructura = sum(1 for f in filas if f.origen == "E")

    hay_derogada = bool(citadas.get("derogada"))
    hay_incompleto = bool(mec.get("incompletos"))
    if hay_derogada or conteo["alta"] or hay_incompleto:
        estado = ("REQUIERE ACTUALIZACIÓN", "rojo", "Hay observaciones de prioridad alta, citas derogadas o páginas faltantes.")
    elif errores_ia:
        estado = ("REVISIÓN INCOMPLETA", "ambar", "La IA no pudo revisar parte del manual: la ausencia de observaciones NO significa conformidad.")
    elif filas:
        estado = ("OBSERVADO", "ambar", "Hay observaciones de prioridad media o baja por levantar.")
    else:
        estado = ("SIN OBSERVACIONES RELEVANTES", "verde", "No se detectaron observaciones. Valídalo igualmente con el Director Técnico.")

    total_pag = mec.get("total_paginas")
    n_proc = len(mec.get("procedimientos", []) or metas)
    lectura = mec.get("lectura_pct")
    otras_vigentes = citadas.get("vigente", [])

    out: list[str] = []
    w = out.append
    w('<!DOCTYPE html><html lang="es"><head><meta charset="utf-8">')
    w('<meta name="viewport" content="width=device-width, initial-scale=1">')
    w(f"<title>Informe de estado del POES — {_e(file_name)}</title><style>{_CSS}</style></head><body>")
    w('<nav class="nav-pantalla"><a href="#estado">Estado</a><a href="#checklist">Checklist</a>'
      '<a href="#anexo">Referencias</a><a href="#validacion">Validación</a>'
      '<button type="button" id="copiar">Copiar avance</button>'
      '<button type="button" onclick="window.print()">Imprimir / PDF</button></nav>')
    w('<main class="hoja">')

    w('<header class="cab"><div><p class="marca">RegAlert DIGEMID</p><h1>Informe de estado del POES</h1></div>')
    w(f'<p class="n-informe">{("Informe N° " + _e(informe_id)) if informe_id else ""}</p></header>')
    w('<table class="datos"><tbody>')
    w(f'<tr><th>Documento</th><td>{_e(file_name)}</td><th>Emitido</th><td>{_e(generado_en.strftime("%d/%m/%Y %H:%M"))} UTC</td></tr>')
    w(f'<tr><th>Páginas</th><td>{_e(total_pag) if total_pag is not None else "—"}</td>'
      f'<th>Procedimientos</th><td>{n_proc if n_proc else "—"}</td></tr>')
    if lectura is not None:
        w(f'<tr><th>Texto leído</th><td>{_e(lectura)}%</td><th>Base normativa</th><td>RegAlert DIGEMID</td></tr>')
    w("</tbody></table>")

    w(f'<section id="estado" class="estado-general {estado[1]}"><p class="etq">Estado general</p>'
      f'<p class="veredicto">{_e(estado[0])}</p><p>{_e(estado[2])}</p></section>')
    if errores_ia:
        w('<p class="aviso-ia"><b>Revisión con IA incompleta:</b> '
          f"{len(errores_ia)} procedimiento(s) o tema(s) no se pudieron revisar (filas R-). "
          "La ausencia de observaciones en ellos NO significa conformidad.</p>")
    w('<div class="tarjetas">')
    w(f'<div class="tarjeta"><b>{conteo["alta"]}</b><span>Obs. prioridad alta</span></div>')
    w(f'<div class="tarjeta"><b>{conteo["media"]}</b><span>Obs. prioridad media</span></div>')
    w(f'<div class="tarjeta"><b>{conteo["baja"]}</b><span>Obs. prioridad baja</span></div>')
    w(f'<div class="tarjeta"><b>{len(citadas.get("derogada", []))}</b><span>Citas derogadas</span></div>')
    w(f'<div class="tarjeta"><b>{n_estructura}</b><span>Hallazgos de estructura</span></div></div>')

    if comparacion:
        fecha = _e(str(comparacion["fecha"])[:10]) if comparacion.get("fecha") else "anterior"
        w(f'<section class="cmp"><h3>Comparación con la revisión del {fecha}</h3>'
          f'<p><b>{len(comparacion["resueltas"])}</b> resueltas · <b>{comparacion["persistentes"]}</b> persisten · '
          f'<b>{comparacion["nuevas"]}</b> nuevas (observaciones de contenido).</p>')
        if comparacion["resueltas"]:
            w('<details><summary>Ver observaciones resueltas</summary><ul>' + "".join(
                f"<li>{_e(_etiqueta_poe(h))}: {_e(str(h.get('descripcion', ''))[:200])}</li>"
                for h in comparacion["resueltas"][:25]) + "</ul></details>")
        w("</section>")

    w('<p class="progreso pantalla">Avance: <b id="lev">0</b> levantadas · <b id="conf">0</b> por confirmar · '
      f'<b id="tot">{len(filas)}</b> en total.</p>')

    w('<section id="checklist"><h2>1. Checklist de levantamiento de observaciones</h2>')
    w('<div class="filtros pantalla"><span>Mostrar:</span><button type="button" data-f="todas" class="on">Todas</button>'
      '<button type="button" data-f="alta">Solo alta</button><button type="button" data-f="media">Alta y media</button></div>')
    w('<p class="nota">Marca una opción por fila: <b>Levantada</b> (ya corregida en el manual), '
      '<b>Por confirmar</b> (requiere validación del Director Técnico o de la fuente oficial) o '
      '<b>No aplica</b> (con justificación). Los números [n] remiten al Anexo de referencias.</p>')
    if not filas:
        w("<p>Sin observaciones.</p>")
    else:
        w('<table class="check"><thead><tr><th class="c-cod">N°</th><th class="c-pri">Prioridad</th>'
          '<th class="c-obs">Observación</th><th class="c-acc">Acción requerida</th>'
          '<th class="c-est">Estado</th><th class="c-res">Responsable / fecha</th></tr></thead><tbody>')
        grupo_actual = None
        for f in filas:
            if f.grupo != grupo_actual:
                grupo_actual = f.grupo
                w(f'<tr class="grupo" data-grupo="{_e(grupo_actual)}"><th colspan="6">{_e(grupo_actual)}</th></tr>')
            banderas = "".join(f'<span class="flag">{_e(b)}</span> ' for b in f.banderas)
            if f.comparacion == "nueva":
                banderas += '<span class="flag nueva">NUEVA</span> '
            elif f.comparacion == "persistente":
                banderas += '<span class="flag persiste">PERSISTE</span> '
                if f.levantada_antes:
                    banderas += '<span class="flag persiste">La marcaste como levantada y sigue apareciendo</span> '
            refs_html = f' <span class="refs">Base: {_chips_ref(f.refs)}</span>' if f.refs else ""
            aplica = (f'<p class="aplica">Aplica a: {_e(", ".join(f.aplica_a))}</p>' if f.aplica_a else "")
            if f.cita and f.articulo:
                detalle = f'<p class="cita"><b>{_e(f.articulo)}</b> — «{_e(f.cita)}»</p>'
            elif f.cita:
                detalle = f'<p class="cita">«{_e(f.cita)}»</p>'
            elif f.origen == "A" and f.refs:
                detalle = f'<p class="cita sin">Artículo no determinado con certeza: ubícalo en la norma {_chips_ref(f.refs)}.</p>'
            else:
                detalle = ""
            cid = _e(f.codigo)
            w(f'<tr id="obs-{cid}" class="fila sev-{_e(f.sev)}" data-sev="{_e(f.sev)}" data-grupo="{_e(f.grupo)}">'
              f'<td data-label="N°" class="cod">{cid}</td>'
              f'<td data-label="Prioridad">{_insignia_sev(f.sev)}</td>'
              f'<td data-label="Observación"><b>{_e(f.titulo)}</b>{refs_html}<p class="txt">{_e(f.texto)}</p>'
              f'{detalle}{aplica}{banderas}</td>'
              f'<td data-label="Acción requerida">{_e(f.accion)}</td>'
              f'<td data-label="Estado" class="est-col">'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="lev"><i></i>Levantada</label>'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="conf"><i></i>Por confirmar</label>'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="na"><i></i>No aplica</label></td>'
              f'<td data-label="Responsable / fecha"><input class="campo" type="text" placeholder="Responsable">'
              f'<input class="campo" type="text" placeholder="Fecha"></td></tr>')
        w("</tbody></table>")
    if otras_vigentes:
        w(f'<p class="nota">Citas vigentes, sin acción requerida: {_e(", ".join(otras_vigentes))}.</p>')
    w("</section>")

    w('<section id="anexo"><h2>2. Anexo: referencias normativas</h2>')
    if not refs.orden:
        w("<p>No hay referencias normativas.</p>")
    else:
        w('<table class="anexo"><thead><tr><th>N°</th><th>Norma</th><th>Estado</th><th>Enlaces</th><th>Obs.</th></tr></thead><tbody>')
        for clave, n in refs.orden.items():
            norma = normas.get(clave)
            codigos = " ".join(f'<a href="#obs-{_e(c)}">{_e(c)}</a>' for c in refs.obs.get(clave, []))
            if clave.startswith("cita:"):
                cita = clave[5:]
                buscar = "https://www.google.com/search?q=" + quote_plus(f"{cita} Perú norma")
                w(f'<tr id="ref-{n}"><td class="cod">[{n}]</td><td>{_e(cita)}</td>'
                  '<td><span class="badge muted">No está en la base</span></td>'
                  f'<td>No hay enlace en la base: verificar en la fuente oficial. '
                  f'<span class="pantalla-inline">{_enlace("Buscar en Google", buscar)}</span></td><td>{codigos}</td></tr>')
                continue
            titulo = (norma or {}).get("titulo") or clave
            pdf = _enlace_ok((norma or {}).get("pdf_url"), enlaces_ok)
            ficha = _enlace_ok((norma or {}).get("source_url"), enlaces_ok)
            enlaces = []
            if pdf:
                enlaces.append(f'{_enlace("PDF oficial", pdf)}<br><span class="url">{_e(pdf)}</span>')
            if ficha:
                enlaces.append(f'{_enlace("Ficha en DIGEMID", ficha)}<br><span class="url">{_e(ficha)}</span>')
            if not enlaces:
                buscar = "https://www.google.com/search?q=" + quote_plus(f"{titulo} Perú norma")
                enlaces.append(f'Sin enlace disponible. {_enlace("Buscar en Google", buscar)}')
            fecha = f" · publicada {_e(norma['fecha_publicacion'])}" if norma and norma.get("fecha_publicacion") else ""
            w(f'<tr id="ref-{n}"><td class="cod">[{n}]</td><td><b>{_e(titulo)}</b><br><span class="meta">{_e(clave)}{fecha}</span></td>'
              f'<td>{_insignia_vigencia((norma or {}).get("estado_vigencia"))}</td>'
              f'<td>{"<br>".join(enlaces)}</td><td>{codigos}</td></tr>')
        w("</tbody></table>")
    w("</section>")

    w('<section id="validacion" class="validacion"><h2>3. Validación</h2>')
    w('<table class="firmas"><tbody>'
      '<tr><th>Revisado por (Director Técnico)</th><td></td><th>CQFP N°</th><td></td></tr>'
      '<tr><th>Fecha de revisión</th><td></td><th>Firma y sello</th><td class="firma"></td></tr>'
      '<tr><th>Observaciones adicionales</th><td colspan="3" class="lineas"></td></tr></tbody></table>')
    w('<p class="nota"><b>Alcance y limitaciones.</b> Este informe es <b>orientativo</b>: lo genera un análisis '
      'automático y una revisión con IA que solo compara contra los extractos de normas disponibles en la base de '
      'RegAlert. No reemplaza la validación del Director Técnico ni la lectura de la norma oficial. '
      'Una observación sin norma citada en la base no se reporta. Las citas textuales y artículos mostrados se '
      'verificaron literalmente contra el extracto de la norma; si no se pudo verificar, se indica.')
    if ia.get("descartados"):
        w(f' {int(ia["descartados"])} observación(es) de la IA se descartaron por no citar una norma de la base.')
    w("</p></section></main>")
    w(f'<div class="pie-impresion">RegAlert DIGEMID · {_e(file_name)}{(" · Informe " + _e(informe_id)) if informe_id else ""} · Orientativo</div>')
    w(f"<script>{_JS}</script></body></html>")
    return "".join(out)


_CSS = """
:root{--ink:#1b2430;--mut:#5b6675;--line:#d5dae1;--bg:#e9ecf0;--azul:#0b3d63;--alta:#b42318;--media:#b54708;--baja:#175cd3;--ok:#067647}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,Arial,sans-serif}
.nav-pantalla{max-width:210mm;margin:0 auto;padding:10px 12px;display:flex;gap:8px;flex-wrap:wrap;align-items:center;position:sticky;top:0;background:var(--bg);z-index:5}
.nav-pantalla a,.nav-pantalla button{padding:6px 12px;border:1px solid var(--line);border-radius:999px;text-decoration:none;color:var(--ink);background:#fff;font:13px system-ui;cursor:pointer}
.nav-pantalla button{margin-left:auto;background:var(--azul);color:#fff;border-color:var(--azul)}
.hoja{max-width:210mm;margin:0 auto 24px;background:#fff;padding:14mm 14mm 16mm;box-shadow:0 2px 14px rgba(20,30,50,.18)}
.cab{display:flex;justify-content:space-between;align-items:flex-end;border-bottom:3px solid var(--azul);padding-bottom:8px;margin-bottom:10px}
.marca{margin:0;font-size:12px;letter-spacing:.08em;text-transform:uppercase;color:var(--mut)}h1{margin:2px 0 0;font-size:24px;color:var(--azul)}
.n-informe{margin:0;color:var(--mut);font-size:12px}
h2{margin:0 0 8px;font-size:17px;color:var(--azul);border-bottom:1px solid var(--line);padding-bottom:4px;break-after:avoid}
section{margin-top:18px}.nota{color:var(--mut);font-size:13px;margin:6px 0}.meta{color:var(--mut);font-size:12px}
table{width:100%;border-collapse:collapse}th,td{padding:6px 8px;vertical-align:top;text-align:left}
.datos th{width:15%;color:var(--mut);font-weight:600;font-size:12px;text-transform:uppercase}.datos td{width:35%;border-bottom:1px solid var(--line)}
.estado-general{border:2px solid;border-radius:10px;padding:10px 14px;margin:14px 0 10px;break-inside:avoid}
.estado-general p{margin:2px 0}.estado-general .etq{font-size:11px;text-transform:uppercase;letter-spacing:.08em;color:var(--mut)}
.veredicto{font-size:21px;font-weight:800}
.estado-general.rojo{border-color:var(--alta);background:#fef3f2}.estado-general.rojo .veredicto{color:var(--alta)}
.estado-general.ambar{border-color:var(--media);background:#fffaeb}.estado-general.ambar .veredicto{color:var(--media)}
.estado-general.verde{border-color:var(--ok);background:#ecfdf3}.estado-general.verde .veredicto{color:var(--ok)}
.aviso-ia{border:1px solid var(--alta);background:#fef3f2;border-radius:8px;padding:8px 12px;margin:8px 0;break-inside:avoid}.tarjetas{display:flex;gap:8px;flex-wrap:wrap}.tarjeta{flex:1 1 110px;border:1px solid var(--line);border-radius:8px;padding:8px;text-align:center}
.tarjeta b{display:block;font-size:22px}.tarjeta span{color:var(--mut);font-size:11px}.progreso{margin:10px 0 0;font-size:13px}
.badge{display:inline-block;padding:1px 8px;border-radius:999px;font-size:11px;font-weight:700;border:1px solid var(--line);background:#f2f4f7;color:var(--mut);white-space:nowrap}
.badge.sev-alta,.badge.bad{background:#fef3f2;color:var(--alta);border-color:#fecdca}.badge.sev-media,.badge.warn{background:#fffaeb;color:var(--media);border-color:#fedf89}
.badge.sev-baja{background:#eff8ff;color:var(--baja);border-color:#b2ddff}.badge.ok{background:#ecfdf3;color:var(--ok);border-color:#abefc6}
table.check{font-size:13px}table.check th{background:var(--azul);color:#fff;font-size:12px}
table.check td{border-bottom:1px solid var(--line)}tr.grupo th{background:#eef2f6;color:var(--azul);font-size:13px;border-top:2px solid var(--azul)}
.c-cod{width:7%}.c-pri{width:9%}.c-obs{width:33%}.c-acc{width:19%}.c-est{width:18%}.c-res{width:14%}
.cod{font-weight:700;white-space:nowrap}.cita{margin:3px 0;font-size:12px;border-left:3px solid #b2ddff;padding-left:6px;color:#344054}.cita.sin{border-color:#fedf89;color:var(--mut)}.aplica{margin:3px 0;font-size:12px;color:var(--mut)}.flag.nueva{background:#eff8ff;border-color:#b2ddff;color:var(--baja)}.flag.persiste{background:#fef3f2;border-color:#fecdca;color:var(--alta)}.cmp{margin:10px 0;border:1px solid var(--line);border-radius:8px;padding:6px 12px;break-inside:avoid}.cmp h3{margin:4px 0}.cmp li{font-size:12px}.filtros{display:flex;gap:6px;align-items:center;margin:6px 0;font-size:13px}.filtros button{border:1px solid var(--line);background:#fff;border-radius:999px;padding:4px 12px;cursor:pointer}.filtros button.on{background:var(--azul);color:#fff;border-color:var(--azul)}tr.oculta{display:none!important}.txt{margin:3px 0}.flag{display:inline-block;font-size:11px;background:#fff7e6;border:1px solid #fedf89;border-radius:4px;padding:0 5px;color:var(--media)}
.refs{font-size:12px;color:var(--mut)}a{color:#175cd3}a.ref{font-weight:700;text-decoration:none}
.est-col label{display:flex;align-items:center;gap:6px;margin:2px 0;font-size:12px;cursor:pointer}
.est-col input{position:absolute;opacity:0;pointer-events:none}
.est-col i{width:4.2mm;height:4.2mm;min-width:4.2mm;border:1.4px solid #444;border-radius:2px;display:inline-block;position:relative;background:#fff}
.est-col input:checked+i::after{content:"✓";position:absolute;left:0;top:-2px;font-style:normal;font-weight:800;font-size:15px;line-height:1}
.campo{display:block;width:100%;border:0;border-bottom:1px solid #8a94a3;margin:2px 0 6px;padding:2px 0;font:12px system-ui;background:transparent}
table.check tr.hecho td:not(.est-col):not(.cod){opacity:.55}
table.anexo{font-size:12px}table.anexo th{background:#eef2f6;color:var(--azul);font-size:11px;text-transform:uppercase}table.anexo td{border-bottom:1px solid var(--line)}
.url{font-size:10.5px;color:var(--mut);word-break:break-all}
table.firmas th{width:22%;background:#eef2f6;color:var(--azul);font-size:12px;border:1px solid var(--line)}table.firmas td{border:1px solid var(--line);height:11mm}
table.firmas td.firma{height:22mm}table.firmas td.lineas{height:26mm}
.pantalla-inline{display:inline}.validacion{break-inside:avoid}.pie-impresion{display:none}.pantalla{display:block}
@media screen and (max-width:720px){
 .nav-pantalla{flex-wrap:nowrap;overflow-x:auto}.nav-pantalla a,.nav-pantalla button{white-space:nowrap}.nav-pantalla button{margin-left:0}
 .hoja{padding:12px;margin:0 0 16px;box-shadow:none}h1{font-size:20px}.datos th,.datos td{display:block;width:100%}
 table.check thead{display:none}table.check,table.check tbody,table.check tr,table.check td{display:block;width:100%}
 table.check tr.fila{border:1px solid var(--line);border-radius:8px;margin:8px 0;padding:4px 8px}
 table.check td{border:0;padding:4px 0}table.check td::before{content:attr(data-label);display:block;font-size:11px;color:var(--mut);text-transform:uppercase}
 table.check td.cod::before{display:none}tr.grupo{display:block}tr.grupo th{display:block;border-radius:6px}
 table.anexo thead{display:none}table.anexo,table.anexo tbody,table.anexo tr,table.anexo td{display:block;width:100%}table.anexo tr{border:1px solid var(--line);border-radius:8px;margin:8px 0;padding:6px 8px}
 table.anexo td{border:0;padding:2px 0}
}
@page{size:A4;margin:12mm 11mm 16mm;@bottom-right{content:"Pág. " counter(page) " de " counter(pages);font:8pt system-ui;color:#555}}
@media print{
 *{-webkit-print-color-adjust:exact;print-color-adjust:exact}
 body{background:#fff;font-size:9.5pt;line-height:1.35}.nav-pantalla,.pantalla,.pantalla-inline,.progreso,.filtros{display:none!important}
 .hoja{max-width:none;margin:0;padding:0;box-shadow:none}h1{font-size:19pt}h2{font-size:12pt}
 table.check{font-size:8.6pt}table.check thead{display:table-header-group}table.check tr,table.anexo tr,table.firmas tr{break-inside:avoid}
 tr.grupo{break-after:avoid}.estado-general,.tarjetas,.validacion{break-inside:avoid}
 a{color:inherit;text-decoration:none}a.ref{color:#000}.campo{border-bottom:1px solid #555}.campo::placeholder{color:transparent}
 .pie-impresion{display:block;position:fixed;bottom:0;left:0;right:0;font-size:7.5pt;color:#555;border-top:1px solid #bbb;padding-top:2px}
 section{margin-top:12px}
}
"""

_JS = """
(function(){
var est=document.querySelectorAll('input.est');
function filas(){return document.querySelectorAll('tr.fila')}
function resumen(){var l=0,c=0;filas().forEach(function(tr){
 var a=tr.querySelector('input[data-v=lev]'),b=tr.querySelector('input[data-v=conf]'),d=tr.querySelector('input[data-v=na]');
 if(a&&a.checked){l++}if(b&&b.checked){c++}tr.classList.toggle('hecho',!!((a&&a.checked)||(d&&d.checked)))});
 var x=document.getElementById('lev'),y=document.getElementById('conf');if(x)x.textContent=l;if(y)y.textContent=c}
est.forEach(function(x){x.addEventListener('change',function(){
 if(x.checked){document.querySelectorAll('input.est[data-fila="'+x.dataset.fila+'"]').forEach(function(y){if(y!==x)y.checked=false})}resumen()})});
document.querySelectorAll('.filtros button').forEach(function(bt){bt.addEventListener('click',function(){
 document.querySelectorAll('.filtros button').forEach(function(o){o.classList.remove('on')});bt.classList.add('on');
 var f=bt.dataset.f;filas().forEach(function(tr){var s=tr.dataset.sev;var ver=f==='todas'||(f==='alta'&&s==='alta')||(f==='media'&&(s==='alta'||s==='media'));tr.classList.toggle('oculta',!ver)});
 document.querySelectorAll('tr.grupo').forEach(function(g){var hay=false;filas().forEach(function(tr){if(tr.dataset.grupo===g.dataset.grupo&&!tr.classList.contains('oculta'))hay=true});g.classList.toggle('oculta',!hay)})})});
var cp=document.getElementById('copiar');if(cp)cp.addEventListener('click',function(){
 var L=[],C=[],N=[];filas().forEach(function(tr){var id=tr.id.replace('obs-','');
  if(tr.querySelector('input[data-v=lev]').checked)L.push(id);if(tr.querySelector('input[data-v=conf]').checked)C.push(id);if(tr.querySelector('input[data-v=na]').checked)N.push(id)});
 var t='/poesavance L:'+(L.join(',')||'-')+' C:'+(C.join(',')||'-')+' N:'+(N.join(',')||'-');
 function ok(){cp.textContent='¡Copiado! Pégalo en el bot'}
 if(navigator.clipboard&&navigator.clipboard.writeText){navigator.clipboard.writeText(t).then(ok,function(){window.prompt('Copia este texto y pégalo en el bot:',t)})}else{window.prompt('Copia este texto y pégalo en el bot:',t)}});
resumen()})();
"""
