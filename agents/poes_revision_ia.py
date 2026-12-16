"""Revision de un POES CON IA, contrastada contra la base de normas.

Solo orquesta: la llamada al modelo y la busqueda de normas se inyectan
(`llm`, `buscar_normas`), asi no hay claves aqui y las pruebas no cobran.

Anti-invencion: toda observacion debe citar una `norma_ref` que este en el
contexto entregado al modelo; las que no, se descartan. Es orientativo: lo
valida el Director Tecnico.
"""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass, field
from typing import Callable

from agents.poes_analisis import ProcedimientoPoes

EXTRACTO_MAX = 1400
TIPOS = {"falta", "desactualizado", "inconsistente"}
SEVERIDADES = {"alta", "media", "baja"}

SYSTEM = (
    "Eres revisor de POES (procedimientos operativos estándar) de establecimientos farmacéuticos de Perú. "
    "Compara el procedimiento con las NORMAS DEL CONTEXTO y nada más. No inventes normas ni artículos: "
    "cada observación debe citar una norma_ref que aparezca en el contexto. Si no hay base, no la incluyas. "
    "Devuelve como máximo 4 observaciones, las más relevantes para este procedimiento; no repitas observaciones "
    "genéricas que aplican a todo el manual. Cuando el texto del contexto lo permita, indica el artículo o numeral "
    "(\"articulo\") y copia una CITA TEXTUAL corta (\"cita\", máx. 200 caracteres) tomada literalmente del contexto "
    "que respalda la observación; si no puedes citar literalmente, deja ambos vacíos. "
    'Responde SOLO JSON: {"hallazgos":[{"tipo":"falta|desactualizado|inconsistente",'
    '"severidad":"alta|media|baja","descripcion":"...","norma_ref":"<clave del contexto>",'
    '"articulo":"Art. 12 | Numeral 5.2 | ","cita":"<texto literal del contexto o vacío>"}]}'
)

_PALABRA_ARTICULO = re.compile(r"(art[ií]culo|art\.?|numeral|cap[ií]tulo|inciso|literal|anexo|disposici[oó]n)", re.I)


def _normalizar(texto: str) -> str:
    """Minusculas, sin tildes ni signos, espacios colapsados: para comparar citas."""
    sin_tildes = unicodedata.normalize("NFKD", texto or "").encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", " ", sin_tildes.lower()).strip()


def verificar_cita(cita: str, extracto: str) -> bool:
    """La cita textual debe aparecer literalmente (normalizada) en el extracto de la norma."""
    c = _normalizar(cita)
    return len(c) >= 15 and c in _normalizar(extracto)


def verificar_articulo(articulo: str, extracto: str, cita: str = "") -> bool:
    """El articulo/numeral solo se acepta si nombra un articulo y su numero aparece
    en el extracto (o en la cita ya verificada); nunca se confia en el modelo."""
    if not articulo or not _PALABRA_ARTICULO.search(articulo):
        return False
    numeros = re.findall(r"\d+(?:\.\d+)*", articulo)
    if not numeros:
        return False
    fuente = _normalizar(extracto + " " + cita)
    return all(re.search(rf"(?<!\d){re.escape(n.replace('.', ' '))}(?!\d)", fuente) for n in numeros)


@dataclass
class Hallazgo:
    procedimiento: str
    tipo: str
    severidad: str
    descripcion: str
    norma_ref: str
    # Numero y pagina del procedimiento revisado (None en observaciones del
    # manual completo o en reportes guardados antes de este campo).
    numero: int | None = None
    pagina_inicio: int | None = None
    # Solo se llenan si la cita textual / el articulo se verificaron contra el
    # extracto de la norma entregado al modelo (anti-invencion).
    articulo: str | None = None
    cita: str | None = None


@dataclass
class ReporteIA:
    hallazgos: list[Hallazgo] = field(default_factory=list)
    descartados: int = 0
    errores: list[str] = field(default_factory=list)


NormasFn = Callable[[str], list[dict]]  # texto -> [{"document_key","titulo","extracto","estado_vigencia"}]
LlmFn = Callable[[str, str], str]  # (system, user) -> texto JSON


def texto_de_procedimiento(paginas: list[str], proc: ProcedimientoPoes) -> str:
    ini = proc.pagina_inicio - 1
    return "\n".join(paginas[ini: ini + max(proc.paginas_fisicas, 1)])


def titulo_de(texto: str, numero: int) -> str:
    for linea in texto.splitlines()[:12]:
        limpia = linea.strip()
        if len(limpia) > 12 and limpia.upper() == limpia and not re.search(r"P[ÁA]G|N[°º]|POE|BOTICA", limpia):
            return limpia[:120]
    return f"Procedimiento {numero:03d}"


def _contexto(normas: list[dict], limite: int = 8) -> str:
    return "\n".join(
        f"[{n['document_key']}] ({n.get('estado_vigencia') or 'estado desconocido'}) {n.get('titulo', '')}\n"
        f"{(n.get('extracto') or '')[:EXTRACTO_MAX]}"
        for n in normas[:limite]
    )


def parsear_hallazgos(
    respuesta: str,
    claves_validas: set[str],
    procedimiento: str,
    extractos: dict[str, str] | None = None,
) -> tuple[list[Hallazgo], int]:
    try:
        data = json.loads(re.sub(r"^```(?:json)?\s*|\s*```$", "", respuesta.strip()))
        items = data["hallazgos"]
        assert isinstance(items, list)
    except Exception:
        return [], 0
    ok, descartados = [], 0
    for it in items:
        if not isinstance(it, dict):
            descartados += 1
            continue
        tipo, sev = it.get("tipo"), it.get("severidad")
        desc, ref = str(it.get("descripcion", "")).strip(), it.get("norma_ref")
        if tipo in TIPOS and sev in SEVERIDADES and desc and ref in claves_validas:
            extracto = (extractos or {}).get(ref, "")[:EXTRACTO_MAX]
            cita = str(it.get("cita") or "").strip()[:240]
            cita_ok = verificar_cita(cita, extracto) if extractos is not None else False
            articulo = str(it.get("articulo") or "").strip()[:60]
            art_ok = extractos is not None and verificar_articulo(articulo, extracto, cita if cita_ok else "")
            ok.append(Hallazgo(
                procedimiento, tipo, sev, desc[:400], ref,
                articulo=articulo if art_ok else None,
                cita=cita if cita_ok else None,
            ))
        else:
            descartados += 1
    return ok, descartados


def revisar_poes(
    paginas: list[str],
    procedimientos: list[ProcedimientoPoes],
    buscar_normas: NormasFn,
    llm: LlmFn,
    normas_recientes: Callable[[], list[dict]] | None = None,
    titulos_existentes: list[str] | None = None,
) -> ReporteIA:
    """`titulos_existentes` permite correr SOLO el chequeo de "normas_recientes"
    (monitoreo diario de un POES ya revisado antes) sin repetir la revision
    completa: se pasa `procedimientos=[]` y la lista de titulos que ya se
    guardo de una revision anterior, en vez de reconstruirla desde cero."""
    rep = ReporteIA()
    titulos: list[str] = list(titulos_existentes or [])
    for proc in procedimientos:
        texto = texto_de_procedimiento(paginas, proc)
        titulo = titulo_de(texto, proc.numero)
        titulos.append(titulo)
        normas = buscar_normas(titulo + "\n" + texto[:1500])
        if not normas:
            rep.errores.append(f"{titulo}: sin normas relacionadas en la base; no se revisó")
            continue
        usuario = f"NORMAS DEL CONTEXTO:\n{_contexto(normas)}\n\nPROCEDIMIENTO ({titulo}):\n{texto[:12000]}"
        try:
            respuesta = llm(SYSTEM, usuario)
        except Exception as exc:  # un procedimiento fallido no tumba la revision
            rep.errores.append(f"{titulo}: falló la IA ({type(exc).__name__})")
            continue
        h, d = parsear_hallazgos(
            respuesta, {n["document_key"] for n in normas[:8]}, titulo,
            {n["document_key"]: n.get("extracto") or "" for n in normas[:8]},
        )
        for hallazgo in h:
            hallazgo.numero = proc.numero
            hallazgo.pagina_inicio = proc.pagina_inicio
        rep.hallazgos += h
        rep.descartados += d

    if normas_recientes and titulos:
        recientes = normas_recientes()
        if recientes:
            usuario = (
                f"NORMAS DEL CONTEXTO (las más recientes):\n{_contexto(recientes, 12)}\n\n"
                "PROCEDIMIENTOS EXISTENTES:\n- " + "\n- ".join(titulos) + "\n\n"
                "Indica SOLO procedimientos o temas que faltan en este manual por lo que exigen esas normas "
                "(tipo=falta)."
            )
            try:
                h, d = parsear_hallazgos(
                    llm(SYSTEM, usuario), {n["document_key"] for n in recientes[:12]}, "Manual completo",
                    {n["document_key"]: n.get("extracto") or "" for n in recientes[:12]},
                )
                rep.hallazgos += h
                rep.descartados += d
            except Exception as exc:
                rep.errores.append(f"Revisión de faltantes: falló la IA ({type(exc).__name__})")
    return rep


def formatear_reporte_ia(rep: ReporteIA) -> str:
    orden = {"alta": 0, "media": 1, "baja": 2}
    lineas = []
    for h in sorted(rep.hallazgos, key=lambda x: orden[x.severidad]):
        lineas.append(f"[{h.severidad.upper()}] {h.procedimiento} — {h.tipo}: {h.descripcion} (base: {h.norma_ref})")
    lineas += [f"[No revisado] {e}" for e in rep.errores]
    if rep.descartados:
        lineas.append(f"({rep.descartados} observaciones de la IA se descartaron por no citar una norma de la base)")
    lineas.append("Orientativo: lo valida el Director Técnico.")
    return "\n".join(lineas)
