"""Informe HTML del estado de un POES, pensado para IMPRIMIR EN A4 y tambien
para leerse en celular y PC.

Funcion pura (sin red ni Supabase): recibe los reportes ya guardados y el
detalle de las normas, y devuelve un unico HTML autocontenido (sin recursos
externos). Estructura de papel:

  0. Portada con indice y cuadro de observaciones por prioridad (solo en papel/PDF,
     clase `solo-papel`; en pantalla se conserva la version interactiva).
  1. Encabezado con datos del documento y ESTADO GENERAL (semaforo con texto).
  2. Hoja de levantamiento de observaciones (A: contenido segun IA,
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
from datetime import datetime, timedelta, timezone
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
    "derogada_parcialmente": ("Derogada en parte", "warn"),
    "suspendida": ("Suspendida", "bad"),
    "proyecto": ("Proyecto: no obliga", "bad"),
    "sin_verificar": ("Vigencia sin verificar", "warn"),
}
ESTADO_CITA = {
    # estado -> (prioridad, descripcion, accion)
    "derogada": ("alta", "norma DEROGADA: ya no rige", "Reemplazar la cita por la norma que la sustituye."),
    "modificada": ("media", "norma MODIFICADA", "Verificar el texto vigente y ajustar lo que cite."),
    "otro_estado": ("media", "estado de vigencia sin confirmar", "Verificar su estado en la fuente oficial."),
    "no_esta_en_base": ("baja", "norma que no está en la base de RegAlert", "Verificar manualmente su vigencia."),
}
ETIQUETA_SEV = {"alta": "ALTA", "media": "MEDIA", "baja": "BAJA"}
# Plazos: propuesta interna de RegAlert para ordenar el trabajo, no un plazo oficial.
PLAZO_SEV = {"alta": "Corregir de inmediato", "media": "Dentro de 30 días", "baja": "En la próxima revisión anual"}


def _e(valor) -> str:
    return html.escape("" if valor is None else str(valor), quote=True)


HORA_LIMA = timezone(timedelta(hours=-5))


def _hora_lima(momento: datetime) -> str:
    """Fecha y hora de Lima (UTC-5 todo el ano). Sin zona horaria se asume UTC."""
    if momento.tzinfo is None:
        momento = momento.replace(tzinfo=timezone.utc)
    return momento.astimezone(HORA_LIMA).strftime("%d/%m/%Y %H:%M")


def _fecha(valor) -> str:
    """'2022-07-27...' -> '27/07/2022'; si no es una fecha ISO se deja como vino."""
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", str(valor or ""))
    return f"{m.group(3)}/{m.group(2)}/{m.group(1)}" if m else str(valor or "")


def nombre_legible(file_name: str | None) -> str:
    """Nombre del archivo para titulos: sin extension, guiones bajos ni codigos de
    descarga ('manual_poes_7e8524fb....pdf' -> 'manual poes'). El original va en la ficha."""
    base = re.sub(r"\.(pdf|docx?)$", "", (file_name or "").strip(), flags=re.I)
    base = re.sub(r"[_\s]+", " ", base)
    base = re.sub(r"\s*\b(?=[0-9a-f]*\d)[0-9a-f]{16,}\b", "", base, flags=re.I).strip(" -")
    return base or (file_name or "").strip() or "POES"


def _corto(texto: str, limite: int) -> str:
    """Recorta en un espacio, nunca a media palabra."""
    texto = " ".join((texto or "").split())
    if len(texto) <= limite:
        return texto
    return texto[:limite].rsplit(" ", 1)[0].rstrip(" ,;:.") + "…"


def _fragmento(texto: str, limite: int) -> str:
    """Marca con […] los textos que llegaron cortados por el limite de longitud."""
    texto = (texto or "").strip()
    return texto + " […]" if len(texto) >= limite and texto[-1] not in ".;:!?»)" else texto


def _norma_corta(clave: str, norma: dict | None) -> str:
    """'RM-554-2022-MINSA' -> 'RM 554-2022-MINSA'; claves sin numero de norma usan el titulo."""
    m = re.match(r"^(DS|RM|RD|LEY|DU|DL)-0*(\d.*)$", clave, re.I)
    if m:
        return f"{m.group(1).upper()} {m.group(2)}"
    return _corto((norma or {}).get("titulo") or clave.removeprefix("cita:"), 40)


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
    # Guia de levantamiento (IA): pagina del POES, que dice, redaccion propuesta, documentos.
    pagina: str = ""  # texto listo para mostrar: "pág. 21" o "desde la pág. 21"
    pagina_num: int | None = None
    en_poes: str | None = None
    texto_actual: str | None = None  # frase literal verificada del POES
    texto_sugerido: str | None = None
    evidencia: list[str] = field(default_factory=list)
    referencia: str = ""  # norma, vigencia y fecha de publicacion (de la base, no de la IA)
    confianza: str = ""  # alta | media | baja (calculada por codigo, no por la IA)
    confianza_motivo: str = ""
    # 1 = respaldado por un requisito de la matriz (o citas/estructura del documento); 2 = sugerencia de la IA.
    nivel: int = 1



def calcular_confianza(cita: str | None, norma: dict | None, validado: bool, revisado_ia: bool = False) -> tuple[str, str]:
    """Confianza de una observacion, calculada con reglas (nunca decidida por la IA).
    Mide el respaldo documental, no que la interpretacion sea juridicamente correcta.
    `validado`: una persona valido el requisito. `revisado_ia`: solo lo reviso una IA."""
    sin_persona = "; el requisito lo revisó una IA y falta que lo valide una persona" if revisado_ia and not validado else ""
    if not cita:
        return "baja", "sin cita literal verificable en la norma: confirma el artículo con el Director Técnico"
    if not norma:
        return "baja", "la norma citada no está en la base: no se pudo comprobar su vigencia"
    vig = (norma.get("estado_vigencia") or "").lower()
    if vig == "derogada":
        return "baja", "la norma citada figura como derogada: verifica qué la reemplaza antes de actuar"
    if vig == "proyecto":
        return "baja", "la norma citada es solo un proyecto para comentarios: no obliga"
    if vig not in ("vigente", "modificada", "derogada_parcialmente"):
        return "baja", "no se pudo confirmar la vigencia de la norma citada: verifícala antes de actuar"
    if vig != "vigente":
        aviso = "la norma citada tuvo cambios: comprueba que el artículo siga vigente"
        return ("alta", f"cita literal verificada y requisito validado por una persona; {aviso}") if validado else ("media", f"cita literal verificada; {aviso}{sin_persona}")
    if validado:
        return "alta", "cita literal verificada en una norma vigente y requisito validado por una persona"
    return "media", "cita literal verificada en una norma vigente" + (sin_persona or "; la interpretación es de la IA")


def _huella(h: dict) -> tuple:
    return (h.get("numero"), h.get("norma_ref"), h.get("tipo"))


def _etiqueta_poe(h: dict) -> str:
    if h.get("numero") is not None:
        return f"{'Sección' if h.get('inferido') else 'POE'} {int(h['numero']):03d}"
    return h.get("procedimiento") or "Manual completo"


def _agrupar_hallazgos(hallazgos: list[dict]) -> list[list[dict]]:
    """Une observaciones casi identicas (misma norma y tipo, texto parecido) que la
    IA repite en varios procedimientos: una sola fila con 'aplica a ...'."""
    grupos: list[tuple[tuple, str, list[dict]]] = []
    for h in sorted(hallazgos, key=lambda x: ORDEN_SEV.get(x.get("severidad"), 3)):
        clave = (h.get("norma_ref"), h.get("tipo"))
        if h.get("tipo") == "desactualizado" and not h.get("cita"):
            # "Vigente hasta ... vencido": es un solo problema del manual, aunque la IA lo atribuya
            # a una norma distinta en cada procedimiento.
            clave = ("*", "desactualizado")
        texto = _normalizar(h.get("descripcion", ""))
        for gclave, gtexto, items in grupos:
            if gclave == clave and SequenceMatcher(None, gtexto, texto).ratio() >= 0.8:
                items.append(h)
                break
        else:
            grupos.append((clave, texto, [h]))
    return [items for _c, _t, items in grupos]


def construir_filas(mec: dict, ia: dict, normas: dict[str, dict], refs: _Referencias, hoy: datetime | None = None) -> list[Fila]:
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
        if len({i.get("norma_ref") for i in items}) > 1 and not any(i.get("cita") for i in items):
            clave = ""  # observacion unificada sin norma propia: no se atribuye a una norma al azar
        norma = normas.get(clave)
        banderas = []
        if norma and (norma.get("estado_vigencia") or "").lower() not in ("vigente", "modificada", "derogada_parcialmente"):
            banderas.append("Verificar vigencia de la norma")
        elif not norma and clave:
            banderas.append("Norma fuera de la base: confirmar")
        con_cita = next((i for i in items if i.get("cita")), None) or principal
        aplica = []
        for i in items:
            et = _etiqueta_poe(i)
            if et not in aplica:
                aplica.append(et)
        guia = next((i for i in items if i.get("accion")), principal)
        evidencia: list[str] = []
        for i in items:
            for e in i.get("evidencia") or []:
                if isinstance(e, str) and e.strip() and e.strip() not in evidencia:
                    evidencia.append(e.strip())
        paginas = []
        for i in items:
            exacta = i.get("pagina")
            ini = i.get("pagina_inicio")
            if exacta:
                paginas.append(f"pág. {int(exacta)}")
            elif ini:
                paginas.append(f"desde la pág. {int(ini)}")
        pagina_txt = ", ".join(dict.fromkeys(paginas))
        nums = [int(i.get("pagina") or i.get("pagina_inicio")) for i in items if i.get("pagina") or i.get("pagina_inicio")]
        conf, conf_motivo = calcular_confianza(
            con_cita.get("cita"), norma, con_cita.get("validado_por_persona") is True,
            revisado_ia=con_cita.get("origen") == "requisito_validado",
        )
        return Fila(
            origen="A", grupo=grupo, confianza=conf, confianza_motivo=conf_motivo, sev=principal.get("severidad", "baja"),
            titulo=ETIQUETA_TIPO.get(principal.get("tipo", ""), principal.get("tipo", "")),
            texto=principal.get("descripcion", ""),
            accion=guia.get("accion") or ACCION_TIPO.get(principal.get("tipo", ""), "Revisar este punto."),
            pagina=pagina_txt, pagina_num=min(nums) if nums else None,
            en_poes=guia.get("en_poes") or None, texto_actual=guia.get("texto_actual") or None,
            texto_sugerido=guia.get("texto_sugerido") or None, referencia=_describir_referencia(norma, hoy),
            evidencia=evidencia[:4],
            banderas=banderas, articulo=con_cita.get("articulo"), cita=con_cita.get("cita"),
            aplica_a=aplica if len(aplica) > 1 else [], huellas=[_huella(i) for i in items],
            refs=[0] if clave else [],  # se numera al ordenar (abajo)
            nivel=1 if any(i.get("origen") == "requisito_validado" or i.get("cita") for i in items) else 2,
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
            nombre = str(gs[0][0].get("procedimiento") or "")
            # "Procedimiento 004" es un nombre automatico: repetirlo junto a "Sección 004" no aporta.
            etiqueta = et if re.fullmatch(r"Procedimiento \d+", nombre) else f"{et} — {nombre}"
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
    # La web guarda el estado por la posicion de la observacion en `hallazgos`.
    for posicion, estado in (avance.get("web") or {}).items():
        if estado == "levantada" and str(posicion).isdigit() and int(posicion) < len(ia_ant.get("hallazgos", [])):
            hallazgo = ia_ant["hallazgos"][int(posicion)]
            if isinstance(hallazgo, dict):
                lev_ant.add(_huella(hallazgo))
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


def _describir_referencia(norma: dict | None, hoy: datetime | None) -> str:
    """Titulo, vigencia y fecha de publicacion tomados de la base de normas. Marca
    como reciente la norma publicada en los ultimos 12 meses."""
    if not norma:
        return ""
    partes = [str(norma.get("titulo") or "").strip()]
    vig = (norma.get("estado_vigencia") or "").strip().lower()
    if vig:
        partes.append(ETIQUETA_VIGENCIA.get(vig, (vig.capitalize(), ""))[0])
    fecha = str(norma.get("fecha_publicacion") or "")[:10]
    if fecha:
        partes.append(f"publicada {_fecha(fecha)}")
        try:
            dias = (hoy.replace(tzinfo=None) - datetime.strptime(fecha, "%Y-%m-%d")).days if hoy else None
        except ValueError:
            dias = None
        if dias is not None and 0 <= dias <= 365:
            partes.append("norma reciente: revisa si su POES ya la incorpora")
    return " · ".join(p for p in partes if p)


def _ruta(filas: list[Fila]) -> list[dict]:
    """Resumen por procedimiento/tema, ordenado por pagina del POES."""
    grupos: dict[str, dict] = {}
    for f in filas:
        g = grupos.setdefault(f.grupo, {"nombre": f.grupo, "paginas": [], "codigos": [], "alta": 0, "media": 0, "baja": 0, "origen": f.origen})
        if f.pagina_num:
            g["paginas"].append(f.pagina_num)
        g["codigos"].append(f.codigo)
        g[f.sev if f.sev in ORDEN_SEV else "baja"] += 1
    filas_ruta = []
    for g in grupos.values():
        pag = min(g["paginas"]) if g["paginas"] else None
        g["donde"] = f"pág. {pag}" if pag else ("Todo el manual" if g["origen"] == "A" else "Documento")
        g["orden"] = (0 if pag else 1, pag or 0)
        filas_ruta.append(g)
    return sorted(filas_ruta, key=lambda g: g["orden"])


def _expediente(filas: list[Fila]) -> list[tuple[str, list[str]]]:
    """Documentos de sustento sugeridos, sin repetir, con las observaciones que los piden."""
    vistos: dict[str, tuple[str, list[str]]] = {}
    for f in filas:
        for doc in f.evidencia:
            clave = _normalizar(doc)
            if clave not in vistos:
                vistos[clave] = (doc, [])
            if f.codigo not in vistos[clave][1]:
                vistos[clave][1].append(f.codigo)
    return sorted(vistos.values(), key=lambda t: (-len(t[1]), t[0].lower()))


def _pie_pagina(informe_id: str | None) -> str:
    """Pie al imprimir desde el navegador, en el margen de la hoja para no tapar el texto."""
    numero = re.sub(r"[^A-Za-z0-9-]", "", str(informe_id or ""))
    texto = "RegAlert DIGEMID" + (f" · Informe N° {numero}" if numero else "") + " · Orientativo"
    return f'@page{{@bottom-left{{content:"{texto}";font:7.5pt Arial,sans-serif;color:#555}}}}'


def _portada(
    *, file_name: str, informe_id: str | None, emitido: str, estado: tuple[str, str, str], total_pag, n_proc: int,
    lectura, n_normas: int, n_obs: int, con_sugerencias: bool, con_expediente: bool,
) -> str:
    """Primera hoja del documento impreso: que es, de que manual, resultado e indice."""
    datos = [("Archivo revisado", file_name), ("Emitido", emitido)]
    if total_pag is not None:
        datos.append(("Páginas revisadas", f"{total_pag}{f' (texto leído: {lectura}%)' if lectura is not None else ''}"))
    if n_proc:
        datos.append(("Procedimientos o secciones", n_proc))
    datos += [("Normas referidas", n_normas), ("Base normativa", "RegAlert DIGEMID")]
    indice = [
        ("estado", "Resumen ejecutivo"), ("ruta", "1. Qué corregir primero"), ("cuadro", "Cuadro de observaciones por prioridad"),
        ("checklist", "2. Observaciones y levantamiento"),
    ]
    if not n_obs:
        indice.remove(("cuadro", "Cuadro de observaciones por prioridad"))
    if con_sugerencias:
        indice.append(("sugerencias", "3. Sugerencias de la IA"))
    if con_expediente:
        indice.append(("expediente", "4. Expediente de sustento"))
    indice += [("anexo", "5. Referencias normativas"), ("validacion", "6. Validación y firma")]
    filas = "".join(f"<tr><th>{_e(k)}</th><td>{_e(v)}</td></tr>" for k, v in datos)
    enlaces = "".join(f'<li><a href="#{destino}">{_e(t)}</a></li>' for destino, t in indice)
    numero = f"<p>Informe N° {_e(informe_id)}</p>" if informe_id else ""
    observaciones = "1 observación por levantar" if n_obs == 1 else f"{n_obs} observaciones por levantar"
    return (
        '<section class="portada solo-papel">'
        f'<div class="p-banda"><p class="p-marca">RegAlert DIGEMID</p><p class="p-titulo">Informe de estado del POES</p>'
        f'<p class="p-sub">Procedimientos Operativos Estándar</p>{numero}</div>'
        f'<p class="p-doc">{_e(nombre_legible(file_name))}</p>'
        f'<div class="p-estado {estado[1]}"><span>Resultado de la revisión</span><b>{_e(estado[0])}</b>'
        f'<span>{observaciones if n_obs else "Sin observaciones por levantar"}</span></div>'
        f'<div class="p-cols"><div><p class="p-h">Datos del documento</p><table><tbody>{filas}</tbody></table></div>'
        f'<div><p class="p-h">Contenido</p><ul>{enlaces}</ul></div></div>'
        '<p class="p-nota">Informe orientativo elaborado con análisis automático e inteligencia artificial. '
        "Requiere la validación del Director Técnico antes de modificar el manual.</p></section>"
    )


def _cuadro_prioridades(filas: list[Fila], refs: _Referencias, normas: dict[str, dict]) -> str:
    """Cuadro impreso con todas las observaciones, de mayor a menor prioridad."""
    if not filas:
        return ""
    claves = {n: clave for clave, n in refs.orden.items()}
    partes = ['<div id="cuadro" class="solo-papel"><h3 class="t-cuadro">Cuadro de observaciones por prioridad</h3>']
    # Mismos numeros que las tarjetas del resumen: por prioridad solo el contenido (A);
    # las citas, la estructura y lo no revisado van en su propia tabla.
    tablas = [
        (sev, f"Prioridad {ETIQUETA_SEV[sev].lower()}", f" · {PLAZO_SEV[sev]}", "Página", [f for f in filas if f.origen == "A" and f.sev == sev])
        for sev in ORDEN_SEV
    ]
    tablas.append(("doc", "Citas normativas y estructura del documento", "", "Prioridad", [f for f in filas if f.origen != "A"]))
    for clase, titulo, plazo, columna, grupo in tablas:
        if not grupo:
            continue
        propias = sorted(grupo, key=lambda f: (f.pagina_num or 10**6, f.codigo)) if clase != "doc" else grupo
        partes.append(
            f'<table class="cuadro c-{clase}"><colgroup><col style="width:9%"><col style="width:9%"><col><col style="width:23%"></colgroup>'
            f'<thead><tr class="c-tit"><th colspan="4">{_e(titulo)}: {len(propias)}{_e(plazo)}</th></tr>'
            f"<tr><th>Código</th><th>{columna}</th><th>Observación</th><th>Norma</th></tr></thead><tbody>"
        )
        for f in propias:
            norma = "<br>".join(
                f"{_e(_norma_corta(claves[n], normas.get(claves[n])))} {_chips_ref([n])}" for n in f.refs if n in claves
            ) or "—"
            segunda = ETIQUETA_SEV.get(f.sev, f.sev).capitalize() if clase == "doc" else (f.pagina_num or "—")
            partes.append(
                f'<tr><td class="cod"><a href="#obs-{_e(f.codigo)}">{_e(f.codigo)}</a></td><td>{_e(segunda)}</td>'
                f"<td>{_e(_corto(f.texto, 145))}</td><td>{norma}</td></tr>"
            )
        partes.append("</tbody></table>")
    partes.append("</div>")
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
    filas = construir_filas(mec, ia, normas, refs, generado_en)
    comparacion = _comparar(filas, revision_anterior, normas)

    conteo = {s: sum(1 for f in filas if f.origen == "A" and f.sev == s) for s in ORDEN_SEV}
    filas_n1 = [f for f in filas if f.nivel == 1]
    filas_n2 = [f for f in filas if f.nivel == 2]
    conteo1 = {s: sum(1 for f in filas_n1 if f.origen == "A" and f.sev == s) for s in ORDEN_SEV}
    n_obs_a = sum(1 for f in filas if f.origen == "A")
    n_estructura = sum(1 for f in filas if f.origen == "E")

    # Sin procedimientos revisados ni observaciones, la IA no evaluo el contenido:
    # no debe leerse como "sin observaciones de contenido".
    sin_revision_contenido = not (procedimiento_titulos or metas) and not ia.get("hallazgos")
    hay_derogada = bool(citadas.get("derogada"))
    hay_incompleto = bool(mec.get("incompletos"))
    if hay_derogada or conteo["alta"] or hay_incompleto:
        estado = ("REQUIERE ACTUALIZACIÓN", "rojo", "Hay observaciones de prioridad alta, citas derogadas o páginas faltantes.")
    elif errores_ia:
        estado = ("REVISIÓN INCOMPLETA", "ambar", "La IA no pudo revisar parte del manual: la ausencia de observaciones NO significa conformidad.")
    elif sin_revision_contenido:
        estado = ("REVISIÓN INCOMPLETA", "ambar", "No se revisó el contenido de ningún procedimiento con IA: la ausencia de observaciones NO significa conformidad.")
    elif filas:
        estado = ("OBSERVADO", "ambar", "Hay observaciones de prioridad media o baja por levantar.")
    else:
        estado = ("SIN OBSERVACIONES RELEVANTES", "verde", "No se detectaron observaciones. Valídalo igualmente con el Director Técnico.")

    total_pag = mec.get("total_paginas")
    n_proc = len(mec.get("procedimientos", []) or metas)
    lectura = mec.get("lectura_pct")
    otras_vigentes = citadas.get("vigente", [])

    emitido = f"{_hora_lima(generado_en)} (hora de Lima)"
    expediente = _expediente(filas_n1)[:20]

    out: list[str] = []
    w = out.append
    w('<!DOCTYPE html><html lang="es"><head><meta charset="utf-8">')
    w('<meta name="viewport" content="width=device-width, initial-scale=1">')
    w(f"<title>Informe de estado del POES — {_e(file_name)}</title><style>{_CSS}{_pie_pagina(informe_id)}</style></head><body>")
    w('<nav class="nav-pantalla"><a href="#estado">Estado</a><a href="#resumen">Resumen</a><a href="#ruta">Ruta</a><a href="#checklist">Observaciones</a>'
      '<a href="#expediente">Expediente</a><a href="#anexo">Referencias</a><a href="#validacion">Validación</a>'
      '<button type="button" id="copiar">Copiar avance</button>'
      '<button type="button" onclick="window.print()">Imprimir / PDF</button></nav>')
    w(f'<main class="hoja" id="hoja" data-informe="{_e(informe_id)}">')

    w(_portada(
        file_name=file_name, informe_id=informe_id, emitido=emitido, estado=estado, total_pag=total_pag, n_proc=n_proc,
        lectura=lectura, n_normas=len(refs.orden), n_obs=len(filas_n1), con_sugerencias=bool(filas_n2),
        con_expediente=bool(expediente),
    ))
    w('<h2 class="solo-papel t-resumen">Resumen ejecutivo</h2>')
    w('<header class="cab no-papel"><div><p class="marca">RegAlert DIGEMID</p><h1>Informe de estado del POES</h1></div>')
    w(f'<p class="n-informe">{("Informe N° " + _e(informe_id)) if informe_id else ""}</p></header>')
    w('<table class="datos no-papel"><tbody>')
    w(f'<tr><th>Documento</th><td>{_e(file_name)}</td><th>Emitido</th><td>{_e(emitido)}</td></tr>')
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
    if sin_revision_contenido and not errores_ia:
        w('<p class="aviso-ia"><b>Contenido no revisado con IA:</b> el análisis no identificó procedimientos para '
          "revisar, por eso no hay observaciones de contenido. Solo se muestran las citas normativas y la estructura. "
          "Vuelve a subir el POES para que se revise por secciones.</p>")
    w('<div class="tarjetas">')
    w(f'<div class="tarjeta"><b>{conteo1["alta"]}</b><span>Prioridad alta</span></div>')
    w(f'<div class="tarjeta"><b>{conteo1["media"]}</b><span>Prioridad media</span></div>')
    w(f'<div class="tarjeta"><b>{conteo1["baja"]}</b><span>Prioridad baja</span></div>')
    w(f'<div class="tarjeta"><b>{len(citadas.get("derogada", []))}</b><span>Citas derogadas</span></div>')
    w(f'<div class="tarjeta"><b>{n_estructura}</b><span>Hallazgos de estructura</span></div></div>')
    if filas_n2:
        w(f'<p class="nota">Además hay <b>{len(filas_n2)}</b> sugerencias de la IA sin respaldo verificado en la norma; '
          'están al final (sección 3) y son opcionales.</p>')

    if comparacion:
        fecha = _e(_fecha(comparacion["fecha"])) if comparacion.get("fecha") else "anterior"
        w(f'<section class="cmp"><h3>Comparación con la revisión {"del " + fecha if comparacion.get("fecha") else fecha}</h3>'
          f'<p><b>{len(comparacion["resueltas"])}</b> resueltas · <b>{comparacion["persistentes"]}</b> persisten · '
          f'<b>{comparacion["nuevas"]}</b> nuevas (observaciones de contenido).</p>')
        if comparacion["resueltas"]:
            w('<details><summary>Ver observaciones resueltas</summary><ul>' + "".join(
                f"<li>{_e(_etiqueta_poe(h))}: {_e(str(h.get('descripcion', ''))[:200])}</li>"
                for h in comparacion["resueltas"][:25]) + "</ul></details>")
        w("</section>")

    # Resumen para quien actualiza el POES: las acciones que mas importan, en lenguaje simple.
    prioritarias = sorted(
        (f for f in filas_n1 if f.sev == "alta"),
        key=lambda f: (f.origen != "E", f.pagina_num if f.pagina_num else 10**6, f.codigo),
    )[:5]
    if prioritarias:
        w('<section id="resumen" class="resumen"><h2>Resumen: por dónde empezar</h2><ol>')
        for f in prioritarias:
            donde = f" ({_e(f.pagina)})" if f.pagina else ""
            w(f'<li><a href="#obs-{_e(f.codigo)}"><b>{_e(f.codigo)}</b></a> {_e(_corto(f.texto, 150))}{donde}</li>')
        w("</ol>")
        w(f'<p class="nota">En total hay {len(filas_n1)} observaciones respaldadas por la norma'
          f'{f" y {len(filas_n2)} sugerencias opcionales de la IA" if filas_n2 else ""}. '
          'Empieza por las de prioridad alta; el detalle de cada una está más abajo.</p></section>')
    w('<div class="progreso pantalla"><div class="barra"><i id="barra"></i></div>'
      '<p>Avance: <b id="lev">0</b> levantadas · <b id="conf">0</b> por confirmar · <b id="nap">0</b> no aplican · '
      f'<b id="tot">{len(filas)}</b> en total · <b id="pct">0</b>% resuelto.</p>'
      '<div class="herr"><input type="search" id="buscar" placeholder="Buscar en las observaciones…">'
      '<span class="est-f"><button type="button" data-e="todas" class="on">Todas</button>'
      '<button type="button" data-e="pend">Pendientes</button><button type="button" data-e="conf">Por confirmar</button>'
      '<button type="button" data-e="lev">Levantadas</button></span>'
      '<button type="button" id="siguiente">Ir a la siguiente pendiente ↓</button></div></div>')

    # --- Ruta de actualizacion: que paginas del POES tocar, en orden
    w('<section id="ruta"><h2>1. Qué corregir primero: ruta por páginas</h2>')
    w('<p class="nota">Orden sugerido para corregir el manual: de la página más baja a la más alta. '
      'Cada código lleva al detalle de la observación. Plazos sugeridos por prioridad (propuesta de RegAlert, '
      f'no un plazo oficial): alta = {_e(PLAZO_SEV["alta"].lower())}; media = {_e(PLAZO_SEV["media"].lower())}; '
      f'baja = {_e(PLAZO_SEV["baja"].lower())}.</p>')
    ruta = _ruta(filas_n1)
    if not ruta:
        w("<p>Sin observaciones.</p>")
    else:
        w('<table class="ruta"><thead><tr><th>Dónde</th><th>Procedimiento / tema</th><th>Alta</th><th>Media</th><th>Baja</th>'
          '<th>Observaciones</th></tr></thead><tbody>')
        for r in ruta:
            cods = " ".join(f'<a href="#obs-{_e(c)}">{_e(c)}</a>' for c in r["codigos"])
            conteos = "".join(
                f'<td data-label="{et}">{r[k]}</td>' if r[k] else f'<td class="vacio" data-label="{et}"></td>'
                for k, et in (("alta", "Alta"), ("media", "Media"), ("baja", "Baja"))
            )
            w(f'<tr><td class="cod">{_e(r["donde"])}</td><td>{_e(r["nombre"])}</td>{conteos}<td>{cods}</td></tr>')
        w("</tbody></table>")
    w(_cuadro_prioridades(filas_n1, refs, normas))
    w("</section>")

    w('<section id="checklist"><h2>2. Observaciones respaldadas por la norma</h2>')
    w('<div class="filtros pantalla"><span>Mostrar:</span><button type="button" data-f="todas" class="on">Todas</button>'
      '<button type="button" data-f="alta">Solo alta</button><button type="button" data-f="media">Alta y media</button></div>')
    w('<p class="nota">Cada observación indica <b>dónde</b> corregir (página del POES), <b>qué exige la norma</b>, '
      '<b>qué hacer</b> y <b>qué documentos</b> lo sustentan. Marca una opción por observación: '
      '<b>Levantada</b> (ya corregida en el manual), <b>Por confirmar</b> (requiere validación del Director '
      'Técnico o de la fuente oficial) o <b>No aplica</b> (con justificación). Los números [n] remiten al Anexo de '
      'referencias. Las <i>redacciones propuestas</i> y los documentos sugeridos son ayudas de la IA: valídalas '
      'antes de incorporarlas.</p>')
    if filas_n1:
        grupo_actual = None
        for f in filas_n1:
            if f.grupo != grupo_actual:
                grupo_actual = f.grupo
                w(f'<h3 class="grupo" data-grupo="{_e(grupo_actual)}">{_e(grupo_actual)}</h3>')
            # La vigencia dudosa ya se explica en la nota de confianza: en papel no se repite.
            banderas = "".join(
                f'<span class="flag{" no-papel" if f.origen == "A" and b.startswith("Verificar vigencia") else ""}">{_e(b)}</span> '
                for b in f.banderas)
            if f.comparacion == "nueva":
                banderas += '<span class="flag nueva">NUEVA</span> '
            elif f.comparacion == "persistente":
                banderas += '<span class="flag persiste">PERSISTE</span> '
                if f.levantada_antes:
                    banderas += '<span class="flag persiste">La marcaste como levantada y sigue apareciendo</span> '
            if f.origen == "A":
                etiqueta = {"alta": "ALTA", "media": "MEDIA", "baja": "BAJA"}.get(f.confianza, "BAJA")
                clase = "flag ok" if f.confianza == "alta" else "flag"
                banderas += (f'<span class="{clase}">Confianza {etiqueta}</span> '
                             f'<span class="meta">{_e(f.confianza_motivo)}</span> ')
            refs_html = f' <span class="refs">Base: {_chips_ref(f.refs)}</span>' if f.refs else ""
            if f.cita and f.articulo:
                norma_html = f'<p class="cita"><b>{_e(f.articulo)}</b> — «{_e(_fragmento(f.cita, 240))}»</p>'
            elif f.cita:
                norma_html = f'<p class="cita">«{_e(_fragmento(f.cita, 240))}»</p>'
            elif f.origen == "A" and f.refs:
                norma_html = f'<p class="cita sin">Artículo no determinado con certeza: ubícalo en la norma {_chips_ref(f.refs)}.</p>'
            else:
                norma_html = ""
            if f.refs and norma_html and f.origen == "A":
                referencia = f"Referencia: {_e(f.referencia)}. " if f.referencia else ""
                norma_html += f'<p class="meta">{referencia}<span class="no-papel">Norma completa: {_chips_ref(f.refs)} (ver Anexo)</span></p>'
            aplica = (f'<p class="aplica">Aplica a: {_e(", ".join(f.aplica_a))}</p>' if f.aplica_a else "")
            bloques = []
            if f.en_poes:
                bloques.append(f'<div class="o-bl"><h4>Qué dice su POES</h4><p>{_e(f.en_poes)}</p></div>')
            if norma_html:
                bloques.append(f'<div class="o-bl{"" if f.en_poes else " o-solo"}"><h4>Qué exige la norma</h4>{norma_html}</div>')
            hacer = f"<p>{_e(f.accion)}</p>"
            if f.texto_sugerido:
                num = f.pagina_num if f.pagina.startswith("pág.") else None
                if f.texto_actual:
                    donde_txt = f" (pág. {num})" if num else ""
                    hacer += (f'<p class="antes"><b>Texto actual en su POES{donde_txt}:</b> «{_e(f.texto_actual)}»</p>'
                              f'<p class="sug"><b>Redacción propuesta (reemplaza el texto actual):</b> «{_e(_fragmento(f.texto_sugerido, 400))}»</p>')
                else:
                    donde_txt = f" en la pág. {num}" if num else " en el procedimiento"
                    hacer += f'<p class="sug"><b>Redacción propuesta (agregar{donde_txt}):</b> «{_e(_fragmento(f.texto_sugerido, 400))}»</p>'
                hacer += '<p class="meta no-papel">Borrador de la IA: valídalo con el Director Técnico contra la norma antes de incorporarlo.</p>'
            bloques.append(f'<div class="o-bl o-full"><h4>Qué hacer</h4>{hacer}</div>')
            if f.evidencia:
                items = "".join(f"<li>{_e(e)}</li>" for e in f.evidencia)
                bloques.append(f'<div class="o-bl o-full"><h4>Documentos que lo sustentan</h4><ul>{items}</ul></div>')
            donde = f' <span class="pag">{"Pág. " + _e(f.pagina.replace("pág. ", "")) if f.pagina.startswith("pág.") else _e(f.pagina)}</span>' if f.pagina else ""
            cid = _e(f.codigo)
            w(f'<article id="obs-{cid}" class="fila sev-{_e(f.sev)}" data-sev="{_e(f.sev)}" data-grupo="{_e(f.grupo)}">'
              f'<header class="o-cab"><span class="cod">{cid}</span> {_insignia_sev(f.sev)} <b>{_e(f.titulo)}</b>{donde}{refs_html}'
              f'<span class="plazo">Plazo sugerido: {_e(PLAZO_SEV.get(f.sev, ""))}</span></header>'
              f'<p class="txt">{_e(f.texto)}</p>{aplica}<p>{banderas}</p>'
              f'<div class="o-cuerpo">{"".join(bloques)}</div>'
              f'<footer class="o-pie"><span class="est-col">'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="lev"><i></i>Levantada</label>'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="conf"><i></i>Por confirmar</label>'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="na"><i></i>No aplica</label></span>'
              f'<label class="dato"><span>Responsable</span><input class="campo" type="text" placeholder="Responsable"></label>'
              f'<label class="dato corto"><span>Fecha</span><input class="campo" type="text" placeholder="Fecha"></label>'
              f'<label class="dato"><span>Documento / folio</span><input class="campo" type="text" placeholder="Documento / folio que lo acredita"></label>'
              f'</footer></article>')
    if otras_vigentes:
        w(f'<p class="nota">Citas vigentes, sin acción requerida: {_e(", ".join(otras_vigentes))}.</p>')
    w("</section>")

    if filas_n2:
        w('<section id="sugerencias"><h2>3. Sugerencias de la IA (sin cita verificable en la norma)</h2>')
        w('<p class="nota">Son opiniones de la IA que <b>no</b> se pudieron respaldar con una cita de la norma. '
          'Úsalas solo como ayuda y confirma con tu Director Técnico antes de cambiar el POES.</p>')
        for f in filas_n2:
            cid = _e(f.codigo)
            pag = f' <span class="pag">{_e(f.pagina)}</span>' if f.pagina else ""
            sug = f'<p class="sug"><b>Redacción propuesta:</b> «{_e(_fragmento(f.texto_sugerido, 400))}»</p>' if f.texto_sugerido else ""
            w(f'<details id="obs-{cid}" class="fila sev-{_e(f.sev)} compacta" data-sev="{_e(f.sev)}">'
              f'<summary><span class="cod">{cid}</span> <b>{_e(f.titulo)}</b>{pag} — <span class="no-papel">{_e(_corto(f.texto, 160))}</span>'
              f'<span class="solo-papel">{_e(f.texto)} <b>Sugerencia:</b> {_e(f.accion)}</span></summary>'
              f'<p class="txt">{_e(f.texto)}</p><p>{_e(f.accion)}</p>{sug}'
              f'<footer class="o-pie"><span class="est-col">'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="lev"><i></i>Levantada</label>'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="conf"><i></i>Por confirmar</label>'
              f'<label><input type="checkbox" class="est" data-fila="{cid}" data-v="na"><i></i>No aplica</label></span></footer>'
              f'</details>')
        w("</section>")

    if expediente:
        w('<section id="expediente"><h2>4. Expediente de sustento sugerido</h2>')
        w('<p class="nota">Documentos y registros que sustentarían el levantamiento, los 20 más pedidos por las observaciones respaldadas. '
          ' Es una sugerencia de la IA: confirma con tu Director Técnico cuáles aplican a tu establecimiento.</p>'
          '<table class="expe"><thead><tr><th class="c-tengo">Lo tengo</th><th>Documento o registro</th><th>Para las observaciones</th></tr></thead><tbody>')
        for doc, cods in expediente:
            enlaces = " ".join(f'<a href="#obs-{_e(c)}">{_e(c)}</a>' for c in cods)
            w(f'<tr><td class="c-tengo"><span class="caja"></span></td><td>{_e(doc)}</td><td>{enlaces}</td></tr>')
        w("</tbody></table></section>")

    w('<section id="anexo"><h2>5. Anexo: referencias normativas</h2>')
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
            fecha = f" · publicada {_e(_fecha(norma['fecha_publicacion']))}" if norma and norma.get("fecha_publicacion") else ""
            w(f'<tr id="ref-{n}"><td class="cod">[{n}]</td><td><b>{_e(titulo)}</b><br><span class="meta">{_e(clave)}{fecha}</span></td>'
              f'<td>{_insignia_vigencia((norma or {}).get("estado_vigencia"))}</td>'
              f'<td>{"<br>".join(enlaces)}</td><td>{codigos}</td></tr>')
        w("</tbody></table>")
    w("</section>")

    w('<section id="validacion" class="validacion"><h2>6. Validación</h2>')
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
    w(f"<script>{_JS}</script></body></html>")
    return "".join(out)


_CSS = """
.resumen{border:1px solid var(--line);border-left:5px solid var(--alta);border-radius:8px;padding:8px 14px;margin:12px 0;break-inside:avoid}
.resumen h2{border:0;margin:0 0 4px;font-size:15px}.resumen ol{margin:4px 0;padding-left:20px;font-size:13px}.resumen li{margin:3px 0}
.barra{height:10px;background:#e4e7ec;border-radius:999px;overflow:hidden}.barra i{display:block;height:100%;width:0;background:var(--ok);transition:width .3s}
.herr{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-top:6px}.herr input[type=search]{flex:1 1 200px;border:1px solid var(--line);border-radius:999px;padding:6px 12px;font:13px system-ui}
.herr button{border:1px solid var(--line);background:#fff;border-radius:999px;padding:5px 12px;cursor:pointer;font:13px system-ui}.herr button.on{background:var(--azul);color:#fff;border-color:var(--azul)}.est-f{display:flex;gap:4px;flex-wrap:wrap}
.fila.foco{outline:3px solid var(--baja)}details.compacta summary{cursor:pointer;font-size:13px}details.compacta[open] summary{margin-bottom:4px}
@media print{.resumen{break-after:avoid}}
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
.datos th{width:15%;color:var(--mut);font-weight:600;font-size:12px;text-transform:uppercase}.datos td{width:35%;overflow-wrap:anywhere;border-bottom:1px solid var(--line)}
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
h3.grupo{margin:16px 0 6px;padding:5px 10px;background:#eef2f6;color:var(--azul);font-size:14px;border-left:4px solid var(--azul);break-after:avoid}
.fila{border:1px solid var(--line);border-left:5px solid var(--baja);border-radius:6px;padding:8px 10px;margin:8px 0;break-inside:avoid;font-size:13px}
.fila.sev-alta{border-left-color:var(--alta)}.fila.sev-media{border-left-color:var(--media)}
.o-cab{display:flex;flex-wrap:wrap;gap:6px 8px;align-items:center}.o-cab .pag{font-weight:700;color:var(--azul);background:#eef2f6;border-radius:4px;padding:0 6px}
.o-cab .plazo{margin-left:auto;font-size:11px;color:var(--mut)}.fila .txt{margin:6px 0 2px;font-weight:600}
.fila p{margin:3px 0}.o-cuerpo{display:grid;grid-template-columns:1fr 1fr;gap:4px 14px;margin-top:4px}
.o-bl h4{margin:4px 0 1px;font-size:11px;text-transform:uppercase;letter-spacing:.05em;color:var(--mut)}.o-bl p,.o-bl ul{margin:2px 0}.o-bl ul{padding-left:18px}.o-full{grid-column:1/-1}
.antes{background:#fff5f5;border:1px dashed #e4a5a0;border-radius:4px;padding:4px 8px}.sug{background:#f4f8fc;border:1px dashed #9db8d2;border-radius:4px;padding:4px 8px}
.o-pie{display:flex;flex-wrap:wrap;gap:6px 14px;align-items:flex-end;margin-top:8px;padding-top:6px;border-top:1px solid var(--line)}.o-pie .est-col{display:flex;gap:4px 14px;flex-wrap:wrap}.o-pie .est-col label{margin:0}.o-pie .campo{flex:1 1 120px;width:auto;margin-bottom:2px}
.flag.ok{background:#ecfdf3;border-color:#abefc6;color:var(--ok)}
table.ruta,table.expe{font-size:12.5px}table.ruta th,table.expe th{background:#eef2f6;color:var(--azul);font-size:11px;text-transform:uppercase}
table.ruta td,table.expe td{border-bottom:1px solid var(--line)}table.ruta td:nth-child(n+3):nth-child(-n+5){text-align:center;font-weight:700}
.c-tengo{width:12%;text-align:center}.caja{display:inline-block;width:4.2mm;height:4.2mm;border:1.4px solid #444;border-radius:2px}
.cod{font-weight:700;white-space:nowrap}.cita{margin:3px 0;font-size:12px;border-left:3px solid #b2ddff;padding-left:6px;color:#344054}.cita.sin{border-color:#fedf89;color:var(--mut)}.aplica{margin:3px 0;font-size:12px;color:var(--mut)}.flag.nueva{background:#eff8ff;border-color:#b2ddff;color:var(--baja)}.flag.persiste{background:#fef3f2;border-color:#fecdca;color:var(--alta)}.cmp{margin:10px 0;border:1px solid var(--line);border-radius:8px;padding:6px 12px;break-inside:avoid}.cmp h3{margin:4px 0}.cmp li{font-size:12px}.filtros{display:flex;gap:6px;align-items:center;margin:6px 0;font-size:13px}.filtros button{border:1px solid var(--line);background:#fff;border-radius:999px;padding:4px 12px;cursor:pointer}.filtros button.on{background:var(--azul);color:#fff;border-color:var(--azul)}.oculta{display:none!important}.txt{margin:3px 0}.flag{display:inline-block;font-size:11px;background:#fff7e6;border:1px solid #fedf89;border-radius:4px;padding:0 5px;color:var(--media)}
.refs{font-size:12px;color:var(--mut)}a{color:#175cd3}a.ref{font-weight:700;text-decoration:none}
.est-col label{display:flex;align-items:center;gap:6px;margin:2px 0;font-size:12px;cursor:pointer}
.est-col input{position:absolute;opacity:0;pointer-events:none}
.est-col i{width:4.2mm;height:4.2mm;min-width:4.2mm;border:1.4px solid #444;border-radius:2px;display:inline-block;position:relative;background:#fff}
.est-col input:checked+i::after{content:"✓";position:absolute;left:0;top:-2px;font-style:normal;font-weight:800;font-size:15px;line-height:1}
.campo{display:block;width:100%;border:0;border-bottom:1px solid #8a94a3;margin:2px 0 6px;padding:2px 0;font:12px system-ui;background:transparent}
.fila.hecho .o-cuerpo,.fila.hecho .txt{opacity:.55}
table.anexo{font-size:12px}table.anexo th{background:#eef2f6;color:var(--azul);font-size:11px;text-transform:uppercase}table.anexo td{border-bottom:1px solid var(--line)}
.url{font-size:10.5px;color:var(--mut);word-break:break-all}
table.firmas th{width:22%;background:#eef2f6;color:var(--azul);font-size:12px;border:1px solid var(--line)}table.firmas td{border:1px solid var(--line);height:11mm}
table.firmas td.firma{height:22mm}table.firmas td.lineas{height:26mm}
.solo-papel{display:none}.o-pie .dato{display:contents}.o-pie .dato span{display:none}
.pantalla-inline{display:inline}.validacion{break-inside:avoid}.pantalla{display:block}
@media screen and (max-width:720px){
 .nav-pantalla{flex-wrap:nowrap;overflow-x:auto}.nav-pantalla a,.nav-pantalla button{white-space:nowrap}.nav-pantalla button{margin-left:0}
 .hoja{padding:12px;margin:0 0 16px;box-shadow:none}h1{font-size:20px}.datos th,.datos td{display:block;width:100%}
 .o-cuerpo{grid-template-columns:1fr}.o-cab .plazo{margin-left:0;width:100%}table.ruta thead{display:none}table.ruta,table.ruta tbody,table.ruta tr,table.ruta td{display:block;width:100%}table.ruta tr{border:1px solid var(--line);border-radius:8px;margin:6px 0;padding:4px 8px}table.ruta td{border:0!important;text-align:left!important}table.ruta td[data-label]::before{content:attr(data-label) ": ";color:var(--mut);font-weight:400}table.ruta td.vacio{display:none}
 table.anexo thead{display:none}table.anexo,table.anexo tbody,table.anexo tr,table.anexo td{display:block;width:100%}table.anexo tr{border:1px solid var(--line);border-radius:8px;margin:8px 0;padding:6px 8px}
 table.anexo td{border:0;padding:2px 0}
}
@page{size:A4;margin:12mm 11mm 16mm;@bottom-right{content:"Pág. " counter(page) " de " counter(pages);font:8pt system-ui;color:#555}}
@media print{
 *{-webkit-print-color-adjust:exact;print-color-adjust:exact}
 body{background:#fff;font:9.5pt/1.4 Arial,"Liberation Sans",Roboto,sans-serif}
 .nav-pantalla,.pantalla,.pantalla-inline,.progreso,.filtros,.no-papel{display:none!important}
 .solo-papel{display:block}span.solo-papel{display:inline}
 .hoja{max-width:none;margin:0;padding:0;box-shadow:none}section{margin-top:14px}
 a{color:inherit;text-decoration:none}a.ref{color:var(--azul)}.nota,.meta{font-size:8pt}
 h2{font-size:14pt;border-bottom:2px solid var(--azul);padding-bottom:4px;margin-bottom:8px}

 /* Portada: alto fijo que cabe en A4 y en Carta */
 .portada{display:flex;flex-direction:column;height:246mm;margin:0;break-after:page;break-inside:avoid}
 .portada p{margin:0}.p-banda{background:var(--azul);color:#fff;padding:16mm 12mm 14mm;border-radius:3mm}
 .p-marca{font-size:10pt;font-weight:700;letter-spacing:.14em;text-transform:uppercase;color:#cfe0ee}
 .portada .p-titulo{font-size:30pt;line-height:1.12;font-weight:700;margin:14mm 0 2mm}.portada .p-sub{font-size:12pt;color:#cfe0ee;margin-bottom:8mm}
 .portada .p-doc{font-size:16pt;line-height:1.25;font-weight:700;color:var(--azul);margin:10mm 0 6mm;overflow-wrap:anywhere}
 .p-estado{border-left:2mm solid;padding:4mm 6mm;border-radius:1mm}.p-estado span{display:block;color:var(--ink)}.p-estado b{display:block;font-size:17pt;line-height:1.3}
 .p-estado.rojo{color:var(--alta);background:#fef3f2}.p-estado.ambar{color:var(--media);background:#fffaeb}.p-estado.verde{color:var(--ok);background:#ecfdf3}
 .p-cols{display:grid;grid-template-columns:1.25fr 1fr;gap:10mm;margin-top:9mm}.portada .p-h{font-weight:700;color:var(--azul);border-bottom:1.5px solid var(--azul);padding-bottom:1.5mm}
 .p-cols th,.p-cols td{padding:1.6mm 0;border-bottom:1px solid var(--line);font-size:9pt;overflow-wrap:anywhere}.p-cols th{width:40%;padding-right:3mm;font-weight:400;color:var(--mut)}
 .p-cols ul{list-style:none;margin:0;padding:0}.p-cols li{padding:1.6mm 0;border-bottom:1px solid var(--line);font-size:9pt}
 .portada .p-nota{margin-top:auto;font-size:8pt;color:var(--mut)}

 /* Resumen, ruta y cuadro por prioridad */
 .estado-general{border-width:0 0 0 2mm;border-radius:1mm;margin-top:8px}.veredicto{font-size:16pt}.tarjeta b{font-size:18pt}
 .tarjeta:nth-child(1) b{color:var(--alta)}.tarjeta:nth-child(2) b{color:var(--media)}.tarjeta:nth-child(3) b{color:var(--baja)}
 .estado-general,.tarjetas,.validacion{break-inside:avoid}.resumen{border-left-width:2mm;border-radius:1mm}.resumen h2{font-size:11pt}.resumen ol{font-size:9pt}
 #checklist,#sugerencias,#anexo{break-before:page;margin-top:0}
 table.ruta,table.expe,table.anexo,table.cuadro{font-size:8.3pt}table.ruta th,table.expe th,table.anexo th,table.cuadro th{font-size:7.5pt;text-transform:none}
 table.ruta td,table.ruta th,table.expe td,table.expe th{padding:3px 6px}table.ruta td:first-child{width:12%}table.ruta td:nth-child(2){width:32%}
 table.ruta tr,table.expe tr,table.anexo tr,table.firmas tr,table.cuadro tr{break-inside:avoid}
 table.anexo td{padding:5px 6px}table.anexo tr>:nth-child(1){width:6%}table.anexo tr>:nth-child(2){width:25%}table.anexo tr>:nth-child(3){width:20%}table.anexo tr>:nth-child(4){width:33%}
 .url{font-size:7pt}table.ruta a,table.expe a,table.anexo td:last-child a{white-space:nowrap}table.anexo{table-layout:fixed}
 .t-cuadro{font-size:12pt;color:var(--azul);margin:18px 0 6px;break-after:avoid}
 table.cuadro{margin-bottom:12px;table-layout:fixed}table.cuadro td{padding:3px 6px;border-bottom:1px solid var(--line)}
 table.cuadro th{padding:3px 6px;background:#eef2f6;color:var(--azul)}table.cuadro .c-tit th{color:#fff;font-size:9pt;padding:5px 6px}
 .c-alta .c-tit th{background:var(--alta)}.c-media .c-tit th{background:var(--media)}.c-baja .c-tit th{background:var(--baja)}.c-doc .c-tit th{background:var(--azul)}

 /* Fichas de observacion */
 h3.grupo{break-after:avoid;font-size:10.5pt;margin:12px 0 5px}
 .fila{font-size:8.3pt;line-height:1.28;padding:6px 9px 5px;margin:6px 0;border-left-width:1.5mm;border-radius:1mm}.fila p{margin:2px 0}
 .o-cuerpo{gap:2px 14px;margin-top:2px}.o-bl h4{font-size:7.5pt;text-transform:none;letter-spacing:0;color:var(--azul);margin-top:3px}
 .cita,.aplica,.o-cab .plazo{font-size:8pt}.fila .meta{font-size:7.5pt}.o-bl ul{padding:0;list-style:none}.o-bl li{display:inline}.o-bl li:not(:last-child)::after{content:" · "}
 .o-solo{grid-column:1/-1}
 .o-full>h4,.o-full>h4+p,.o-full>ul{display:inline}.o-full>h4{font-size:8pt}.o-full>h4::after{content:": "}
 .antes,.sug{border-style:solid;border-width:0 0 0 2px;border-radius:0}
 .o-pie{flex-wrap:nowrap;gap:12px;margin-top:5px;padding-top:5px}.o-pie .est-col{flex-wrap:nowrap;gap:10px}.est-col label{font-size:8pt;gap:4px;white-space:nowrap}.est-col i{width:3.4mm;height:3.4mm;min-width:3.4mm}
 .o-pie .dato{display:flex;flex:1.3 1 0;align-items:flex-end;gap:4px;min-width:0}.o-pie .dato.corto{flex:.7 1 0}.o-pie .dato span{display:inline;font-size:7.5pt;color:var(--mut);white-space:nowrap}
 .o-pie .campo{flex:1 1 0;min-width:0;margin:0;padding:0;font:8pt Arial,sans-serif;border-bottom:1px solid #555}.campo::placeholder{color:transparent}
 details.compacta summary{list-style:none;font-size:8.5pt}details.compacta summary::-webkit-details-marker{display:none}
}
"""

_JS = """
(function(){
var hoja=document.getElementById('hoja');
var KEY='regalert-poes:'+(document.title||'')+':'+(hoja&&hoja.dataset.informe||'');
function filas(){return document.querySelectorAll('.fila')}
function val(tr,v){var x=tr.querySelector('input[data-v='+v+']');return !!(x&&x.checked)}
var estado={};try{estado=JSON.parse(localStorage.getItem(KEY)||'{}')}catch(e){}
function guardar(){var o={};filas().forEach(function(tr){var id=tr.id.replace('obs-','');
 var e=val(tr,'lev')?'lev':val(tr,'conf')?'conf':val(tr,'na')?'na':'';
 var c=[].map.call(tr.querySelectorAll('input.campo'),function(i){return i.value});
 if(e||c.some(function(v){return v}))o[id]={e:e,c:c}});
 try{localStorage.setItem(KEY,JSON.stringify(o))}catch(e){}}
function restaurar(){filas().forEach(function(tr){var s=estado[tr.id.replace('obs-','')];if(!s)return;
 if(s.e){var x=tr.querySelector('input[data-v='+s.e+']');if(x)x.checked=true}
 var cs=tr.querySelectorAll('input.campo');(s.c||[]).forEach(function(v,i){if(cs[i])cs[i].value=v})})}
var filtroE='todas',filtroS='todas',q='';
function aplicar(){var L=0,C=0,N=0,T=0;filas().forEach(function(tr){
 T++;var a=val(tr,'lev'),b=val(tr,'conf'),d=val(tr,'na');if(a)L++;if(b)C++;if(d)N++;
 tr.classList.toggle('hecho',a||d);
 var s=tr.dataset.sev,okS=filtroS==='todas'||(filtroS==='alta'&&s==='alta')||(filtroS==='media'&&(s==='alta'||s==='media'));
 var okE=filtroE==='todas'||(filtroE==='pend'&&!(a||b||d))||(filtroE==='conf'&&b)||(filtroE==='lev'&&a);
 var okQ=!q||tr.textContent.toLowerCase().indexOf(q)>=0;
 tr.classList.toggle('oculta',!(okS&&okE&&okQ))});
 document.querySelectorAll('h3.grupo').forEach(function(g){var hay=false;filas().forEach(function(tr){if(tr.dataset.grupo===g.dataset.grupo&&!tr.classList.contains('oculta'))hay=true});g.classList.toggle('oculta',!hay)});
 function set(id,v){var x=document.getElementById(id);if(x)x.textContent=v}
 var res=L+N,pct=T?Math.round(res*100/T):0;set('lev',L);set('conf',C);set('nap',N);set('pct',pct);
 var br=document.getElementById('barra');if(br)br.style.width=pct+'%'}
function cambio(){guardar();aplicar()}
document.querySelectorAll('input.est').forEach(function(x){x.addEventListener('change',function(){
 if(x.checked){document.querySelectorAll('input.est[data-fila="'+x.dataset.fila+'"]').forEach(function(y){if(y!==x)y.checked=false})}cambio()})});
document.querySelectorAll('input.campo').forEach(function(i){i.addEventListener('input',guardar)});
document.querySelectorAll('.filtros button').forEach(function(bt){bt.addEventListener('click',function(){
 document.querySelectorAll('.filtros button').forEach(function(o){o.classList.remove('on')});bt.classList.add('on');filtroS=bt.dataset.f;aplicar()})});
document.querySelectorAll('.est-f button').forEach(function(bt){bt.addEventListener('click',function(){
 document.querySelectorAll('.est-f button').forEach(function(o){o.classList.remove('on')});bt.classList.add('on');filtroE=bt.dataset.e;aplicar()})});
var b=document.getElementById('buscar');if(b)b.addEventListener('input',function(){q=b.value.trim().toLowerCase();aplicar()});
var sg=document.getElementById('siguiente');if(sg)sg.addEventListener('click',function(){
 var t=[].filter.call(filas(),function(tr){return !tr.classList.contains('oculta')&&!(val(tr,'lev')||val(tr,'conf')||val(tr,'na'))})[0];
 if(t){t.scrollIntoView({behavior:'smooth',block:'start'});t.classList.add('foco');setTimeout(function(){t.classList.remove('foco')},1800)}else{sg.textContent='¡No quedan pendientes!'}});
var cp=document.getElementById('copiar');if(cp)cp.addEventListener('click',function(){
 var L=[],C=[],N=[];filas().forEach(function(tr){var id=tr.id.replace('obs-','');
  if(val(tr,'lev'))L.push(id);if(val(tr,'conf'))C.push(id);if(val(tr,'na'))N.push(id)});
 var t='/poesavance L:'+(L.join(',')||'-')+' C:'+(C.join(',')||'-')+' N:'+(N.join(',')||'-');
 function ok(){cp.textContent='¡Copiado! Pégalo en el bot'}
 if(navigator.clipboard&&navigator.clipboard.writeText){navigator.clipboard.writeText(t).then(ok,function(){window.prompt('Copia este texto y pégalo en el bot:',t)})}else{window.prompt('Copia este texto y pégalo en el bot:',t)}});
restaurar();aplicar()})();
"""
