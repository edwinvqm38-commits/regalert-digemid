"""Informe HTML de la revision de un POES, pensado como PLAN DE ACTUALIZACION.

Funcion pura (sin red ni Supabase): recibe los reportes ya guardados y el
detalle de las normas, y devuelve un unico HTML autocontenido (sin recursos
externos) que se puede abrir en el celular, imprimir o guardar como PDF.

Estructura: resumen y prioridades -> plan por norma (con casillas para marcar
lo ya actualizado) -> detalle por procedimiento -> normas citadas con enlaces
-> problemas de estructura del documento. Todo texto dinamico (IA, PDF del
usuario, base de normas) se escapa; los enlaces solo se aceptan http(s).
"""

from __future__ import annotations

import html
import re
from datetime import datetime
from urllib.parse import quote_plus

from agents.poes_analisis import extraer_citas, normalizar_clave

ORDEN_SEV = {"alta": 0, "media": 1, "baja": 2}
ETIQUETA_TIPO = {
    "falta": "Falta en tu POES",
    "desactualizado": "Desactualizado",
    "inconsistente": "Inconsistente con la norma",
}
ACCION_TIPO = {
    "falta": "Agrega esta sección o paso al procedimiento.",
    "desactualizado": "Actualiza el texto del procedimiento según la norma vigente.",
    "inconsistente": "Corrige el procedimiento para que no contradiga la norma.",
}
ETIQUETA_VIGENCIA = {
    "vigente": ("Vigente", "ok"),
    "modificada": ("Modificada", "warn"),
    "derogada": ("Derogada", "bad"),
}


def _e(valor) -> str:
    return html.escape("" if valor is None else str(valor), quote=True)


def _url(valor) -> str | None:
    texto = (valor or "").strip() if isinstance(valor, str) else ""
    return texto if re.match(r"^https?://", texto, re.I) else None


def _enlace(texto: str, url: str | None) -> str:
    if not url:
        return _e(texto)
    return f'<a href="{_e(url)}" target="_blank" rel="noopener noreferrer">{_e(texto)}</a>'


def _insignia(vigencia: str | None) -> str:
    etiqueta, clase = ETIQUETA_VIGENCIA.get((vigencia or "").lower(), ("Estado no determinado", "muted"))
    return f'<span class="badge {clase}">{_e(etiqueta)}</span>'


def _enlaces_norma(norma: dict | None) -> str:
    if not norma:
        return ""
    partes = []
    if _url(norma.get("pdf_url")):
        partes.append(_enlace("PDF oficial", norma["pdf_url"]))
    if _url(norma.get("source_url")):
        partes.append(_enlace("Ficha en DIGEMID", norma["source_url"]))
    return " · ".join(partes)


def _titulo_norma(clave: str, norma: dict | None) -> str:
    if norma and norma.get("titulo"):
        return str(norma["titulo"])
    return clave


def _indexar_normas(normas: dict[str, dict]) -> dict[tuple[str, int, int | None], str]:
    indice: dict[tuple[str, int, int | None], str] = {}
    for clave in normas:
        norm = normalizar_clave(clave)
        if norm:
            indice.setdefault(norm, clave)
    return indice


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


def _resolver_cita(etiqueta: str, indice: dict) -> str | None:
    """'DS 15-2009' -> document_key de la base, o None si no esta."""
    for tipo, num, anio in _citas_de_etiqueta(etiqueta):
        hallado = indice.get((tipo, num, anio))
        if not hallado and tipo == "LEY":
            hallado = next((c for (t, n, _a), c in indice.items() if t == "LEY" and n == num), None)
        if hallado:
            return hallado
    return None


def _ancla(numero, titulo: str) -> str:
    if numero is not None:
        return f"poe-{int(numero)}"
    if titulo == "Manual completo":
        return "poe-manual"
    return "poe-" + re.sub(r"[^a-z0-9]+", "-", titulo.lower()).strip("-")[:40]


def _hallazgo_html(h: dict, normas: dict[str, dict], con_procedimiento: bool, con_norma: bool, idx: int) -> str:
    sev = h.get("severidad", "baja")
    tipo = h.get("tipo", "")
    clave = h.get("norma_ref", "")
    norma = normas.get(clave)
    partes = [
        f'<li class="hallazgo sev-{_e(sev)}">',
        f'<label><input type="checkbox" class="hecho" data-id="h{idx}"> ',
        f'<span class="badge sev-{_e(sev)}">{_e(sev.upper())}</span> ',
        f'<strong>{_e(ETIQUETA_TIPO.get(tipo, tipo))}</strong></label>',
    ]
    if con_procedimiento:
        etiqueta = h.get("procedimiento", "")
        if h.get("numero") is not None:
            etiqueta = f"POE {int(h['numero']):03d} — {etiqueta}"
        partes.append(
            f' <a class="chip" href="#{_e(_ancla(h.get("numero"), h.get("procedimiento", "")))}">{_e(etiqueta)}</a>'
        )
    partes.append(f'<p class="desc">{_e(h.get("descripcion", ""))}</p>')
    partes.append(f'<p class="accion"><b>Qué hacer:</b> {_e(ACCION_TIPO.get(tipo, "Revisa este punto."))}')
    if con_norma:
        partes.append(
            f' Base: {_enlace(_titulo_norma(clave, norma), _url((norma or {}).get("pdf_url")) or _url((norma or {}).get("source_url")))}'
        )
    partes.append("</p></li>")
    return "".join(partes)


def construir_informe_html(
    *,
    file_name: str,
    generado_en: datetime,
    reporte_mecanico: dict | None,
    reporte_ia: dict | None,
    procedimientos_meta: list[dict] | None,
    procedimiento_titulos: list[str] | None,
    normas: dict[str, dict],
) -> str:
    mec = reporte_mecanico or {}
    ia = reporte_ia or {}
    metas = procedimientos_meta or []
    titulos = procedimiento_titulos or []
    hallazgos = sorted(
        [dict(h) for h in ia.get("hallazgos", []) if isinstance(h, dict)],
        key=lambda h: (ORDEN_SEV.get(h.get("severidad"), 3), str(h.get("norma_ref", ""))),
    )
    for i, h in enumerate(hallazgos):
        h["_idx"] = i
    indice = _indexar_normas(normas)
    citadas = mec.get("normas", {}) or {}

    conteo = {s: sum(1 for h in hallazgos if h.get("severidad") == s) for s in ORDEN_SEV}
    derogadas = citadas.get("derogada", [])
    modificadas = citadas.get("modificada", [])
    no_en_base = citadas.get("no_esta_en_base", [])
    estructura = (
        len(mec.get("incompletos", []))
        + len(mec.get("indice_inconsistente", []))
        + len(mec.get("vigencia_vencida", []))
        + len(mec.get("paginas_sin_texto", []))
    )

    errores_ia = [e for e in ia.get("errores", []) if e]

    out: list[str] = []
    w = out.append
    w("<!DOCTYPE html><html lang=\"es\"><head><meta charset=\"utf-8\">")
    w('<meta name="viewport" content="width=device-width, initial-scale=1">')
    w(f"<title>Informe de revisión de POES — {_e(file_name)}</title><style>{_CSS}</style></head><body>")
    w('<header class="cab"><h1>Informe de revisión de POES</h1>')
    w(f'<p class="sub">{_e(file_name)} · generado el {_e(generado_en.strftime("%d/%m/%Y %H:%M"))} UTC</p>')
    w('<p class="aviso">Orientativo: lo valida el Director Técnico. Revisa cada punto contra la norma antes de cambiar tu manual.</p></header>')
    w("<nav><a href=\"#resumen\">Resumen</a><a href=\"#plan\">Plan por norma</a>"
      "<a href=\"#procedimientos\">Por procedimiento</a><a href=\"#normas\">Normas citadas</a>"
      "<a href=\"#estructura\">Estructura</a></nav>")

    # --- Resumen
    w('<section id="resumen"><h2>Resumen</h2><div class="tarjetas">')
    w(f'<div class="tarjeta sev-alta"><b>{conteo["alta"]}</b><span>Prioridad alta</span></div>')
    w(f'<div class="tarjeta sev-media"><b>{conteo["media"]}</b><span>Prioridad media</span></div>')
    w(f'<div class="tarjeta sev-baja"><b>{conteo["baja"]}</b><span>Prioridad baja</span></div>')
    w(f'<div class="tarjeta"><b>{len(derogadas)}</b><span>Citas a normas derogadas</span></div>')
    w(f'<div class="tarjeta"><b>{estructura}</b><span>Problemas de estructura</span></div>')
    w("</div>")
    if errores_ia:
        w('<p class="aviso alerta"><b>Revisión con IA incompleta:</b> '
          f"{len(errores_ia)} procedimiento(s) o temas no se pudieron revisar (ver «Estructura y vigencia»). "
          "La ausencia de observaciones NO significa que el manual esté conforme.</p>")
    w('<p class="progreso">Avance: <b id="hechos">0</b> de <b id="total">0</b> puntos marcados como actualizados.</p>')
    prioridades = []
    if derogadas:
        prioridades.append(f"Reemplaza las citas a normas <b>derogadas</b>: {_e(', '.join(derogadas))}.")
    if conteo["alta"]:
        prioridades.append(f"Atiende primero los <b>{conteo['alta']}</b> puntos de prioridad alta del plan por norma.")
    if modificadas:
        prioridades.append(f"Verifica el texto vigente de normas <b>modificadas</b> que citas: {_e(', '.join(modificadas))}.")
    if estructura:
        prioridades.append("Corrige los problemas de <b>estructura</b> del documento (páginas faltantes, índice, vigencias vencidas).")
    if prioridades:
        w("<h3>Empieza por aquí</h3><ol>" + "".join(f"<li>{p}</li>" for p in prioridades) + "</ol>")
    elif not hallazgos and not errores_ia:
        w("<p>No se encontraron observaciones. Aun así, valida el manual con tu Director Técnico.</p>")
    w("</section>")

    # --- Plan por norma
    w('<section id="plan"><h2>Plan de actualización por norma</h2>')
    por_norma: dict[str, list[dict]] = {}
    for h in hallazgos:
        por_norma.setdefault(h.get("norma_ref", "sin norma"), []).append(h)
    if not por_norma:
        w("<p>La revisión con IA no devolvió observaciones" + (" y quedó incompleta (ver abajo)." if errores_ia else ".") + "</p>")
    for clave, items in sorted(por_norma.items(), key=lambda kv: min(ORDEN_SEV.get(h.get("severidad"), 3) for h in kv[1])):
        norma = normas.get(clave)
        w('<article class="norma">')
        w(f"<h3>{_enlace(_titulo_norma(clave, norma), _url((norma or {}).get('pdf_url')) or _url((norma or {}).get('source_url')))} "
          f"{_insignia((norma or {}).get('estado_vigencia'))}</h3>")
        meta = [clave]
        if norma and norma.get("fecha_publicacion"):
            meta.append(f"publicada {norma['fecha_publicacion']}")
        enlaces = _enlaces_norma(norma)
        w(f'<p class="meta">{_e(" · ".join(meta))}{(" · " + enlaces) if enlaces else ""}</p>')
        w('<ul class="lista">' + "".join(_hallazgo_html(h, normas, True, False, h["_idx"]) for h in items) + "</ul></article>")
    w("</section>")

    # --- Por procedimiento
    w('<section id="procedimientos"><h2>Detalle por procedimiento</h2>')
    grupos: dict[str, dict] = {}
    for i, meta in enumerate(metas):
        titulo = titulos[i] if i < len(titulos) else f"Procedimiento {meta.get('numero', i + 1)}"
        grupos[_ancla(meta.get("numero"), titulo)] = {"meta": meta, "titulo": titulo, "items": []}
    for h in hallazgos:
        clave_g = _ancla(h.get("numero"), h.get("procedimiento", ""))
        if clave_g not in grupos:
            clave_g = next((k for k, g in grupos.items() if g["titulo"] == h.get("procedimiento")), clave_g)
        grupos.setdefault(clave_g, {"meta": {}, "titulo": h.get("procedimiento", "Manual completo"), "items": []})["items"].append(h)
    incompletos = " ".join(mec.get("incompletos", []))
    for ancla, g in grupos.items():
        meta = g["meta"]
        rotulo = f"POE {int(meta['numero']):03d} — " if meta.get("numero") is not None else ""
        pag = f" · desde la pág. {int(meta['pagina_inicio'])}" if meta.get("pagina_inicio") else ""
        marca = ""
        if meta.get("numero") is not None and re.search(rf"POE\s*0*{int(meta['numero'])}\b", incompletos):
            marca = ' <span class="badge bad">Páginas incompletas</span>'
        w(f'<details id="{_e(ancla)}"{" open" if g["items"] else ""}><summary>{_e(rotulo + g["titulo"])}{_e(pag)}'
          f' <span class="badge muted">{len(g["items"])} obs.</span>{marca}</summary>')
        if g["items"]:
            w('<ul class="lista">' + "".join(_hallazgo_html(h, normas, False, True, h["_idx"]) for h in g["items"]) + "</ul>")
        else:
            w("<p>Sin observaciones.</p>")
        w("</details>")
    if not grupos:
        w("<p>No se detectaron procedimientos individuales.</p>")
    w("</section>")

    # --- Normas citadas
    w('<section id="normas"><h2>Normas citadas en tu POES</h2>')
    acciones = {
        "derogada": "Reemplaza esta cita: la norma ya no rige.",
        "modificada": "Verifica el texto vigente: la norma fue modificada.",
        "vigente": "Sin acción: vigente.",
        "otro_estado": "Verifica su estado en la fuente oficial.",
        "no_esta_en_base": "No está en la base de RegAlert: verifícala manualmente.",
    }
    etiquetas = {"derogada": "Derogadas", "modificada": "Modificadas", "vigente": "Vigentes",
                 "otro_estado": "Otro estado", "no_esta_en_base": "No están en la base"}
    if not citadas:
        w("<p>No se detectaron citas de normas en el documento.</p>")
    w('<table><thead><tr><th>Cita</th><th>Estado</th><th>Enlaces</th><th>Acción</th></tr></thead><tbody>')
    for estado in ("derogada", "modificada", "otro_estado", "no_esta_en_base", "vigente"):
        for cita in citadas.get(estado, []):
            clave = _resolver_cita(cita, indice)
            norma = normas.get(clave) if clave else None
            if norma:
                nombre = _enlace(f"{cita} — {_titulo_norma(clave, norma)}", _url(norma.get("pdf_url")) or _url(norma.get("source_url")))
                enlaces = _enlaces_norma(norma)
            else:
                nombre = _e(cita)
                enlaces = _enlace("Buscar en Google", "https://www.google.com/search?q=" + quote_plus(f"{cita} Perú norma"))
            insignia = _insignia(estado) if estado in ETIQUETA_VIGENCIA else f'<span class="badge muted">{_e(etiquetas[estado])}</span>'
            w(f"<tr class=\"est-{estado}\"><td>{nombre}</td><td>{insignia}</td><td>{enlaces}</td><td>{_e(acciones[estado])}</td></tr>")
    w("</tbody></table></section>")

    # --- Estructura
    w('<section id="estructura"><h2>Estructura y vigencia del documento</h2>')
    bloques = (
        ("Páginas faltantes", mec.get("incompletos", [])),
        ("Índice contra cuerpo", mec.get("indice_inconsistente", [])),
        ("Fechas de vigencia vencidas", mec.get("vigencia_vencida", [])),
        ("Avisos", mec.get("avisos", [])),
    )
    hay = False
    for titulo, items in bloques:
        if items:
            hay = True
            w(f"<h3>{_e(titulo)}</h3><ul>" + "".join(f"<li>{_e(i)}</li>" for i in items) + "</ul>")
    if mec.get("paginas_sin_texto"):
        hay = True
        w(f"<h3>Páginas sin texto legible</h3><p>{_e(', '.join(str(p) for p in mec['paginas_sin_texto']))}</p>")
    if not hay:
        w("<p>Sin problemas de estructura detectados.</p>")
    errores = errores_ia
    if errores:
        w("<h3>No se pudo revisar con IA</h3><ul>" + "".join(f"<li>{_e(x)}</li>" for x in errores) + "</ul>")
    if ia.get("descartados"):
        w(f'<p class="meta">{int(ia["descartados"])} observación(es) de la IA se descartaron por no citar una norma de la base.</p>')
    w("</section>")
    w('<footer>Informe generado por RegAlert DIGEMID. Contrasta con la norma oficial antes de modificar tu manual.</footer>')
    w(f"<script>{_JS}</script></body></html>")
    return "".join(out)


_CSS = """
:root{--ink:#1d2430;--mut:#667085;--line:#e4e7ec;--bg:#f7f8fa;--alta:#b42318;--media:#b54708;--baja:#175cd3;--ok:#067647}
*{box-sizing:border-box}body{margin:0;font:15px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;color:var(--ink);background:var(--bg)}
header.cab,section,footer,nav{max-width:920px;margin:0 auto;padding:16px}header.cab{padding-top:28px}
h1{margin:0;font-size:24px}h2{margin:0 0 12px;font-size:20px;border-bottom:2px solid var(--line);padding-bottom:6px}h3{margin:16px 0 6px;font-size:16px}
.sub,.meta{color:var(--mut);margin:4px 0}.aviso.alerta{background:#fef3f2;border-color:#fecdca}.aviso{background:#fffaeb;border:1px solid #fedf89;border-radius:8px;padding:8px 12px}
nav{display:flex;gap:8px;flex-wrap:wrap;position:sticky;top:0;background:var(--bg);z-index:5}nav a{padding:6px 10px;border:1px solid var(--line);border-radius:999px;text-decoration:none;color:var(--ink);background:#fff;font-size:13px}
section{background:#fff;border:1px solid var(--line);border-radius:12px;margin-bottom:14px}
.tarjetas{display:flex;gap:10px;flex-wrap:wrap}.tarjeta{flex:1 1 130px;border:1px solid var(--line);border-radius:10px;padding:10px;text-align:center}
.tarjeta b{display:block;font-size:26px}.tarjeta span{color:var(--mut);font-size:12px}
.tarjeta.sev-alta b{color:var(--alta)}.tarjeta.sev-media b{color:var(--media)}.tarjeta.sev-baja b{color:var(--baja)}
.badge{display:inline-block;padding:1px 8px;border-radius:999px;font-size:11px;font-weight:700;border:1px solid var(--line);background:#f2f4f7;color:var(--mut)}
.badge.sev-alta,.badge.bad{background:#fef3f2;color:var(--alta);border-color:#fecdca}.badge.sev-media,.badge.warn{background:#fffaeb;color:var(--media);border-color:#fedf89}
.badge.sev-baja{background:#eff8ff;color:var(--baja);border-color:#b2ddff}.badge.ok{background:#ecfdf3;color:var(--ok);border-color:#abefc6}
.norma{border:1px solid var(--line);border-radius:10px;padding:4px 12px;margin:10px 0}.lista{list-style:none;padding:0;margin:6px 0}
.hallazgo{border-top:1px solid var(--line);padding:8px 0}.hallazgo:first-child{border-top:0}.hallazgo.hecho-ok .desc,.hallazgo.hecho-ok .accion{opacity:.5;text-decoration:line-through}
.desc{margin:4px 0}.accion{margin:2px 0;color:var(--mut);font-size:13px}.chip{font-size:12px;background:#f2f4f7;border-radius:6px;padding:1px 6px;text-decoration:none;color:var(--ink)}
details{border:1px solid var(--line);border-radius:8px;margin:8px 0;padding:6px 10px}summary{cursor:pointer;font-weight:600}
table{width:100%;border-collapse:collapse;font-size:13px}th,td{border-bottom:1px solid var(--line);padding:6px;text-align:left;vertical-align:top}
tr.est-derogada td{background:#fef3f2}a{color:#175cd3}footer{color:var(--mut);font-size:12px;text-align:center}
@media print{nav{display:none}body{background:#fff}section{border:0;page-break-inside:auto}details{page-break-inside:avoid}details>*{display:block}}
"""

_JS = """
(function(){var c=document.querySelectorAll('input.hecho');var t=document.getElementById('total'),h=document.getElementById('hechos');
function u(){var n=0;c.forEach(function(x){var li=x.closest('li');if(x.checked){n++;li&&li.classList.add('hecho-ok')}else{li&&li.classList.remove('hecho-ok')}});
if(t)t.textContent=new Set([].map.call(c,function(x){return x.dataset.id})).size;if(h)h.textContent=new Set([].filter.call(c,function(x){return x.checked}).map(function(x){return x.dataset.id})).size}
window.addEventListener("beforeprint",function(){document.querySelectorAll("details").forEach(function(d){d.open=true})});
c.forEach(function(x){x.addEventListener('change',function(){c.forEach(function(y){if(y.dataset.id===x.dataset.id)y.checked=x.checked});u()})});u()})();
"""
