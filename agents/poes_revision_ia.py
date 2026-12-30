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
from datetime import datetime, timezone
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
    "El procedimiento trae marcas [[Página N]]; indica en \"pagina\" la página del POES donde se debe corregir. "
    "Escribe cada observación como la redactaría un supervisor de la DIRIS al levantar un acta: "
    "\"en_poes\" = qué dice (o qué omite) el POES, \"texto_actual\" = copia LITERAL (máx. 200 caracteres) de la frase del POES que debe reemplazarse, vacía si es una omisión, \"accion\" = qué debe corregir el establecimiento, "
    "\"texto_sugerido\" = redacción propuesta para insertar en el POES (máx. 350 caracteres), "
    "\"evidencia\" = hasta 3 documentos o registros que sustentan el cumplimiento "
    "(p. ej. acta de capacitación, registro de temperatura, resolución de autorización). "
    "No inventes números de resolución ni formatos oficiales. "
    'Responde SOLO JSON: {"hallazgos":[{"tipo":"falta|desactualizado|inconsistente",'
    '"severidad":"alta|media|baja","descripcion":"...","norma_ref":"<clave del contexto>",'
    '"articulo":"Art. 12 | Numeral 5.2 | ","cita":"<texto literal del contexto o vacío>",'
    '"pagina":0,"en_poes":"...","texto_actual":"<frase literal del POES o vacío>","accion":"...","texto_sugerido":"...","evidencia":["..."]}]}'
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


class IaSinServicio(Exception):
    """La cuenta de IA no puede responder (sin saldo o clave invalida): seguir con los
    demas procedimientos solo produciria un informe vacio."""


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
    # True si el procedimiento es una seccion inferida (manual sin codigos de POE).
    inferido: bool = False
    # Solo se llenan si la cita textual / el articulo se verificaron contra el
    # extracto de la norma entregado al modelo (anti-invencion).
    articulo: str | None = None
    cita: str | None = None
    # Guia de levantamiento (sugerencias de la IA, no citas): pagina exacta del
    # POES (validada dentro del rango del procedimiento), que dice el POES, que
    # corregir, redaccion propuesta y documentos que sustentan.
    pagina: int | None = None
    en_poes: str | None = None
    # Frase literal del POES a reemplazar: solo se guarda si aparece (normalizada)
    # en el texto de una pagina del procedimiento; esa pagina fija `pagina`.
    texto_actual: str | None = None
    accion: str | None = None
    texto_sugerido: str | None = None
    evidencia: list[str] = field(default_factory=list)
    # "ia" (observacion propuesta por el modelo) o "requisito_validado" (nace de un requisito aprobado
    # de la matriz). `validado_por_persona` dice si lo aprobo una persona o solo una IA.
    origen: str = "ia"
    validado_por_persona: bool = False


@dataclass
class ReporteIA:
    hallazgos: list[Hallazgo] = field(default_factory=list)
    descartados: int = 0
    errores: list[str] = field(default_factory=list)
    # Consultas a la IA que fallaron: con alguna, el informe no esta completo.
    fallos_ia: int = 0


NormasFn = Callable[[str], list[dict]]  # texto -> [{"document_key","titulo","extracto","estado_vigencia"}]
LlmFn = Callable[[str, str], str]  # (system, user) -> texto JSON


def texto_de_procedimiento(paginas: list[str], proc: ProcedimientoPoes) -> str:
    ini = proc.pagina_inicio - 1
    return "\n".join(paginas[ini: ini + max(proc.paginas_fisicas, 1)])


def texto_con_paginas(paginas: list[str], proc: ProcedimientoPoes) -> str:
    """Como `texto_de_procedimiento`, pero con marcas [[Página N]] para que la IA
    pueda indicar en que pagina del POES esta cada observacion."""
    ini = proc.pagina_inicio - 1
    return "\n".join(
        f"[[Página {ini + i + 1}]]\n{t}" for i, t in enumerate(paginas[ini: ini + max(proc.paginas_fisicas, 1)])
    )


# La IA suele pasarse de los 350 caracteres que se le piden. Es un freno contra respuestas
# desbordadas, no un recorte: a 400 dejaba la redaccion propuesta sin su final.
TEXTO_MAX = 2000


def _texto_corto(valor, limite: int) -> str | None:
    texto = re.sub(r"\s+", " ", str(valor or "")).strip()
    if len(texto) > limite:
        # Corta en el limite de una palabra para no dejar frases a medias ("...notificacion obli").
        corte = texto[:limite].rsplit(" ", 1)[0] if " " in texto[:limite] else texto[:limite]
        texto = corte.rstrip(" ,;:.") + "…"
    return texto or None


def _pagina_valida(valor, rango: tuple[int, int] | None) -> int | None:
    try:
        pagina = int(valor)
    except (TypeError, ValueError):
        return None
    if rango and rango[0] <= pagina <= rango[1]:
        return pagina
    return None


def _pagina_de_cita(cita: str, textos_paginas: dict[int, str] | None) -> int | None:
    """Pagina cuyo texto contiene la frase literal (normalizada), o None si no aparece."""
    c = _normalizar(cita)
    if len(c) < 15 or not textos_paginas:
        return None
    for pagina in sorted(textos_paginas):
        if c in _normalizar(textos_paginas[pagina]):
            return pagina
    return None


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
    rango_paginas: tuple[int, int] | None = None,
    textos_paginas: dict[int, str] | None = None,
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
            evidencia_raw = it.get("evidencia")
            evidencia = [
                e for e in (_texto_corto(x, 120) for x in (evidencia_raw if isinstance(evidencia_raw, list) else []))
                if e
            ][:3]
            pagina = _pagina_valida(it.get("pagina"), rango_paginas)
            actual = _texto_corto(it.get("texto_actual"), TEXTO_MAX)
            pagina_actual = _pagina_de_cita(actual, textos_paginas) if actual else None
            if pagina_actual is None:
                actual = None
            else:
                pagina = pagina_actual  # la pagina donde se encontro la frase manda sobre la del modelo
            ok.append(Hallazgo(
                procedimiento, tipo, sev, desc[:400], ref,
                articulo=articulo if art_ok else None,
                cita=cita if cita_ok else None,
                pagina=pagina,
                texto_actual=actual,
                en_poes=_texto_corto(it.get("en_poes"), TEXTO_MAX),
                accion=_texto_corto(it.get("accion"), TEXTO_MAX),
                texto_sugerido=_texto_corto(it.get("texto_sugerido"), TEXTO_MAX),
                evidencia=evidencia,
            ))
        else:
            descartados += 1
    return ok, descartados


def _consultar(llm: LlmFn, system: str, usuario: str, clave: str) -> str:
    """Respuesta de la IA que si trae la lista `clave`. Una respuesta ilegible se pide otra
    vez y despues es un error: tratarla como "sin observaciones" ocultaria el fallo."""
    for _ in range(2):
        respuesta = llm(system, usuario)
        try:
            data = json.loads(re.sub(r"^```(?:json)?\s*|\s*```$", "", respuesta.strip()))
        except ValueError:
            continue
        if isinstance(data, dict) and isinstance(data.get(clave), list):
            return respuesta
    raise ValueError(f"la IA no devolvio la lista {clave}")


# --- Cobertura de requisitos VALIDADOS (matriz) -----------------------------
MAX_REQUISITOS_POR_PROCEDIMIENTO = 6
_VACIAS = {"para", "como", "esta", "este", "estos", "estas", "debe", "deben", "sobre", "entre", "cada", "tipo",
           "todo", "toda", "todos", "todas", "tener", "contar", "segun", "mediante", "dicho", "dicha"}

SYSTEM_COBERTURA = (
    "Eres revisor de POES de establecimientos farmacéuticos de Perú. Para CADA requisito normativo validado "
    "(con su id) indica si el PROCEDIMIENTO lo cubre: \"cubre\", \"parcial\" o \"falta\". Solo juzga lo que "
    "está escrito en el procedimiento; no inventes. Si cubre o es parcial, \"poes_cita\" = frase LITERAL del "
    "procedimiento (máx. 200 caracteres) que lo respalda. Si es parcial o falta: \"pagina\" = página del POES "
    "donde corregir (marcas [[Página N]]), \"accion\" = qué debe corregir el establecimiento y "
    "\"texto_sugerido\" = redacción propuesta (máx. 350 caracteres). No inventes números de resolución. "
    'Responde SOLO JSON: {"cobertura":[{"id":"<id>","estado":"cubre|parcial|falta","poes_cita":"",'
    '"pagina":0,"accion":"","texto_sugerido":""}]}'
)


def _palabras(texto: str) -> set[str]:
    return {w for w in _normalizar(texto).split() if len(w) >= 5 and w not in _VACIAS}


# Requisitos de un tema concreto solo se contrastan con procedimientos de ese tema: evita que un
# requisito de recepcion salga como "falta" dentro de fumigacion o publicidad.
# (palabras del requisito -> palabras que debe tener el TITULO del procedimiento)
_AMBITOS = (
    (("recepcion de", "poe de recepcion"), ("recepci",)),
    (("productos expirados", "destruir", "baja o rechazados"), ("destru", "expirad", "baja", "devoluc", "canje")),
    (("sospechas de reacciones", "farmacovigilancia"), ("farmacovig", "reaccion", "notificaci")),
    (("receta medica", "dispensar", "validacion de la receta"), ("dispens", "expendio", "receta", "evaluacion de una receta")),
)


def aplica_a_titulo(requisito: dict, titulo: str | None) -> bool:
    if not titulo:
        return True
    r = _normalizar(f"{requisito.get('tema', '')} {requisito.get('requisito', '')}")
    t = _normalizar(titulo)
    for claves, titulos in _AMBITOS:
        if any(c in r for c in claves):
            return any(x in t for x in titulos)
    return True


def seleccionar_requisitos(
    texto: str, requisitos: list[dict], k: int = MAX_REQUISITOS_POR_PROCEDIMIENTO, titulo: str | None = None
) -> list[dict]:
    """Requisitos validados mas parecidos al procedimiento (por palabras en comun)."""
    base = _palabras(texto)
    puntuados = []
    for r in requisitos:
        if not aplica_a_titulo(r, titulo):
            continue
        comunes = len(base & _palabras(f"{r.get('tema', '')} {r.get('requisito', '')}"))
        if comunes >= 2:
            puntuados.append((comunes, r))
    puntuados.sort(key=lambda x: -x[0])
    return [r for _, r in puntuados[:k]]


def validado_por_persona(validado_por: object) -> bool:
    """El bot guarda el chat_id de quien valida. Cualquier otra marca (claude:, chatgpt:, vacio)
    significa que ninguna persona lo reviso."""
    return re.fullmatch(r"-?\d+", str(validado_por or "").strip()) is not None


def parsear_cobertura(
    respuesta: str,
    requisitos: list[dict],
    procedimiento: str,
    rango_paginas: tuple[int, int] | None = None,
    textos_paginas: dict[int, str] | None = None,
    ids_hallazgos: list[str] | None = None,
    cubiertos: set[str] | None = None,
) -> tuple[list[Hallazgo], int]:
    """Convierte 'parcial'/'falta' en observaciones. El respaldo (norma, articulo, cita) sale del
    requisito aprobado de la matriz, nunca del modelo; los ids desconocidos se descartan."""
    try:
        data = json.loads(re.sub(r"^```(?:json)?\s*|\s*```$", "", respuesta.strip()))
        items = data["cobertura"]
        assert isinstance(items, list)
    except Exception:
        return [], 0
    por_id = {str(r["id"]): r for r in requisitos}
    ok, descartados = [], 0
    for it in items:
        req = por_id.get(str(it.get("id"))) if isinstance(it, dict) else None
        estado = it.get("estado") if isinstance(it, dict) else None
        if req is None or estado not in {"cubre", "parcial", "falta"}:
            descartados += 1
            continue
        if estado == "cubre":
            if cubiertos is not None:
                cubiertos.add(str(req["id"]))
            continue
        pagina = _pagina_valida(it.get("pagina"), rango_paginas)
        if ids_hallazgos is not None:
            ids_hallazgos.append(str(req["id"]))
        ok.append(Hallazgo(
            procedimiento, "falta", "alta" if estado == "falta" else "media",
            f"{'No se encuentra' if estado == 'falta' else 'Se cubre solo en parte'}: {req['requisito']}",
            req["norma_ref"],
            articulo=req.get("articulo") or None,
            cita=req.get("cita") or None,
            pagina=pagina,
            en_poes=_texto_corto(it.get("poes_cita"), TEXTO_MAX),
            accion=_texto_corto(it.get("accion"), TEXTO_MAX),
            texto_sugerido=_texto_corto(it.get("texto_sugerido"), TEXTO_MAX),
            origen="requisito_validado",
            validado_por_persona=validado_por_persona(req.get("validado_por")),
        ))
    return ok, descartados


def revisar_poes(
    paginas: list[str],
    procedimientos: list[ProcedimientoPoes],
    buscar_normas: NormasFn,
    llm: LlmFn,
    normas_recientes: Callable[[], list[dict]] | None = None,
    titulos_existentes: list[str] | None = None,
    requisitos: list[dict] | None = None,
    hoy: str | None = None,
) -> ReporteIA:
    """`titulos_existentes` permite correr SOLO el chequeo de "normas_recientes"
    (monitoreo diario de un POES ya revisado antes) sin repetir la revision
    completa: se pasa `procedimientos=[]` y la lista de titulos que ya se
    guardo de una revision anterior, en vez de reconstruirla desde cero."""
    rep = ReporteIA()
    titulos: list[str] = list(titulos_existentes or [])
    # La IA no sabe la fecha: sin esto asume su propio "ahora" (p. ej. dice "diciembre 2024").
    fecha_hoy = hoy or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    encabezado_fecha = f"FECHA DE HOY: {fecha_hoy} (usa esta fecha para juzgar vigencias; no supongas otra).\n\n"
    # La matriz se evalua sobre el MANUAL completo: un requisito general (p. ej. recepcion) no
    # "falta" por no estar en el procedimiento de fumigacion. Se guarda cada observacion con su
    # requisito y al final se descartan las de requisitos que algun procedimiento cubre y se
    # reporta una sola vez cada requisito que falta.
    cobertura_hallazgos: list[tuple[str, Hallazgo]] = []
    requisitos_cubiertos: set[str] = set()
    for proc in procedimientos:
        texto = texto_de_procedimiento(paginas, proc)
        titulo = titulo_de(texto, proc.numero)
        titulos.append(titulo)
        normas = buscar_normas(titulo + "\n" + texto[:1500])
        if not normas:
            rep.errores.append(f"{titulo}: sin normas relacionadas en la base; no se revisó")
            continue
        marcado = texto_con_paginas(paginas, proc)
        usuario = f"{encabezado_fecha}NORMAS DEL CONTEXTO:\n{_contexto(normas)}\n\nPROCEDIMIENTO ({titulo}):\n{marcado[:12000]}"
        try:
            respuesta = _consultar(llm, SYSTEM, usuario, "hallazgos")
        except IaSinServicio:
            raise
        except Exception as exc:  # un procedimiento fallido no tumba la revision
            rep.fallos_ia += 1
            rep.errores.append(f"{titulo}: falló la IA ({type(exc).__name__})")
            continue
        h, d = parsear_hallazgos(
            respuesta, {n["document_key"] for n in normas[:8]}, titulo,
            {n["document_key"]: n.get("extracto") or "" for n in normas[:8]},
            rango_paginas=(proc.pagina_inicio, proc.pagina_inicio + max(proc.paginas_fisicas, 1) - 1),
            textos_paginas={
                proc.pagina_inicio + i: t
                for i, t in enumerate(paginas[proc.pagina_inicio - 1: proc.pagina_inicio - 1 + max(proc.paginas_fisicas, 1)])
            },
        )
        for hallazgo in h:
            hallazgo.numero = proc.numero
            hallazgo.pagina_inicio = proc.pagina_inicio
            hallazgo.inferido = getattr(proc, "inferido", False)
        rep.hallazgos += h
        rep.descartados += d

        # Cobertura contra la matriz de requisitos validados (segunda consulta, solo si hay candidatos).
        seleccion = seleccionar_requisitos(titulo + "\n" + texto, requisitos or [], titulo=titulo)
        if seleccion:
            lista = "\n".join(f"- id={r['id']} | {r['tema']}: {r['requisito']}" for r in seleccion)
            try:
                rc = _consultar(
                    llm, SYSTEM_COBERTURA,
                    f"{encabezado_fecha}REQUISITOS VALIDADOS:\n{lista}\n\nPROCEDIMIENTO ({titulo}):\n{marcado[:12000]}",
                    "cobertura",
                )
                ids_hc: list[str] = []
                hc, dc = parsear_cobertura(
                    rc, seleccion, titulo,
                    rango_paginas=(proc.pagina_inicio, proc.pagina_inicio + max(proc.paginas_fisicas, 1) - 1),
                    ids_hallazgos=ids_hc,
                    cubiertos=requisitos_cubiertos,
                )
                for hallazgo in hc:
                    hallazgo.numero = proc.numero
                    hallazgo.pagina_inicio = proc.pagina_inicio
                    hallazgo.inferido = getattr(proc, "inferido", False)
                cobertura_hallazgos += list(zip(ids_hc, hc))
                rep.descartados += dc
            except IaSinServicio:
                raise
            except Exception as exc:
                rep.fallos_ia += 1
                rep.errores.append(f"{titulo}: falló la cobertura de requisitos ({type(exc).__name__})")

    vistos: set[str] = set()
    for req_id, hallazgo in cobertura_hallazgos:
        if req_id in requisitos_cubiertos or req_id in vistos:
            continue
        vistos.add(req_id)
        rep.hallazgos.append(hallazgo)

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
                    _consultar(llm, SYSTEM, usuario, "hallazgos"), {n["document_key"] for n in recientes[:12]}, "Manual completo",
                    {n["document_key"]: n.get("extracto") or "" for n in recientes[:12]},
                )
                rep.hallazgos += h
                rep.descartados += d
            except IaSinServicio:
                raise
            except Exception as exc:
                rep.fallos_ia += 1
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
