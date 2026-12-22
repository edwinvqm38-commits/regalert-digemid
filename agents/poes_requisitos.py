"""Matriz de requisitos normativos para POES (modelo de comparacion explicito).

Extrae de las normas YA cargadas en la base los requisitos que un POES de
botica/farmacia debe cubrir, cada uno con su articulo y una CITA LITERAL
verificada contra el texto de la pagina de la norma. Un requisito generado por
la IA nace como 'borrador': solo una persona (idealmente un quimico
farmaceutico) lo pasa a 'validado', y solo los validados se usaran para revisar
un POES. Sin red ni Supabase: el modelo (`llm`) se inyecta.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import Callable

from agents.poes_revision_ia import _normalizar, verificar_articulo, verificar_cita

TIPO_BOTICA = "botica_farmacia"
# Normas base para boticas y farmacias (document_key en digemid_normas). Se pueden
# cambiar con --normas; las que no tengan texto en la base se informan, no se inventan.
NORMAS_BOTICA = [
    "DS-014-2011-SA",
    "DS-008-2025-SA",
    "RM-554-2022-MINSA",
    "RM-810-2024-MINSA",
    "RM-1053-2020",
]
CHUNK_CHARS = 9000
MIN_CHARS_NORMA = 2000  # menos texto que esto = la norma no esta realmente cargada
MAX_REQ_POR_CHUNK = 8

SYSTEM = (
    "Eres analista regulatorio de establecimientos farmacéuticos de Perú. Del TEXTO DE LA NORMA, extrae los "
    "requisitos que un Procedimiento Operativo Estandarizado (POE) de una botica o farmacia debe cubrir "
    "(obligaciones de recepción, almacenamiento, dispensación, registros, capacitación, farmacovigilancia, "
    "control de temperatura, devoluciones, productos vencidos, etc.). Usa SOLO el texto entregado; no agregues "
    f"requisitos de memoria. Máximo {MAX_REQ_POR_CHUNK} requisitos, solo los claros y obligatorios. "
    "IGNORA las definiciones y glosarios (frases tipo «X. - Es el conjunto de...») y los títulos sueltos: un requisito es "
    "una obligación, prohibición, procedimiento exigido o punto de verificación del establecimiento. "
    'Responde SOLO JSON: {"requisitos":[{"tema":"<2-5 palabras>","requisito":"<qué debe contener o hacer el POE, '
    'máx. 220 caracteres>","articulo":"Art. 12 | Numeral 5.2 | ","cita":"<frase copiada LITERALMENTE del texto, '
    'máx. 240 caracteres>"}]}'
)


# No es requisito: una DEFINICION de glosario ("Termino. - Es el conjunto de...") ni un titulo suelto.
# Se descartan solo esos dos casos: las preguntas de autoinspeccion y las listas de POE exigidos
# SI son utiles para revisar un POES aunque no lleven "debe". Mantener igual a la consulta SQL
# de limpieza documentada en docs/ESTADO_PROYECTO.md.
_DEFINICION = re.compile(r"^\s*[^.\n]{2,70}\.\s*[-\u2013\u2014]\s+\S")
MIN_PALABRAS_CITA = 6


def es_definicion_o_titulo(cita: str) -> bool:
    texto = (cita or "").strip()
    if _DEFINICION.match(texto):
        return True
    palabras = texto.split()
    return len(palabras) < MIN_PALABRAS_CITA or (texto.upper() == texto and not texto.islower())


@dataclass
class Requisito:
    tipo_establecimiento: str
    tema: str
    requisito: str
    norma_ref: str
    articulo: str | None
    pagina_norma: int
    cita: str

    @property
    def huella(self) -> str:
        base = f"{self.tipo_establecimiento}|{self.norma_ref}|{_normalizar(self.requisito)}"
        return hashlib.sha1(base.encode()).hexdigest()[:16]

    def a_fila(self) -> dict:
        return {
            "huella": self.huella, "tipo_establecimiento": self.tipo_establecimiento, "tema": self.tema,
            "requisito": self.requisito, "norma_ref": self.norma_ref, "articulo": self.articulo,
            "pagina_norma": self.pagina_norma, "cita": self.cita, "estado": "borrador",
        }


def clave_cita(cita: str) -> str:
    """Huella de una cita para detectar la misma disposicion repetida en otra norma."""
    return _normalizar(cita)[:90]


def quitar_repetidos_de_otras_normas(filas: list[dict], existentes: list[dict]) -> tuple[list[dict], list[dict]]:
    """Separa las filas cuya cita ya esta en un requisito de OTRA norma (validado o borrador).

    Una norma modificatoria suele repetir el texto que ya cubre la norma base; guardarlo dos
    veces haria que la revision de un POE cuente el mismo requisito dos veces.
    """
    vistas = {clave_cita(e.get("cita") or ""): e.get("norma_ref") for e in existentes if e.get("cita")}
    nuevas: list[dict] = []
    repetidas: list[dict] = []
    for fila in filas:
        otra = vistas.get(clave_cita(fila.get("cita") or ""))
        if otra and otra != fila.get("norma_ref"):
            repetidas.append(fila)
        else:
            nuevas.append(fila)
    return nuevas, repetidas


LlmFn = Callable[[str, str], str]


def _trozos(paginas: dict[int, str]) -> list[tuple[list[int], str]]:
    """Agrupa paginas consecutivas hasta ~CHUNK_CHARS, conservando que paginas incluye cada trozo."""
    trozos: list[tuple[list[int], str]] = []
    nums: list[int] = []
    partes: list[str] = []
    largo = 0
    for pagina in sorted(paginas):
        texto = (paginas[pagina] or "").strip()
        if not texto:
            continue
        if partes and largo + len(texto) > CHUNK_CHARS:
            trozos.append((nums, "\n".join(partes)))
            nums, partes, largo = [], [], 0
        nums.append(pagina)
        partes.append(f"[[Página {pagina}]]\n{texto}")
        largo += len(texto)
    if partes:
        trozos.append((nums, "\n".join(partes)))
    return trozos


def _pagina_de(cita: str, paginas: dict[int, str], candidatas: list[int]) -> int | None:
    for pagina in candidatas:
        if verificar_cita(cita, paginas.get(pagina, "")):
            return pagina
    return None


def parsear_requisitos(respuesta: str, norma_ref: str, paginas: dict[int, str], candidatas: list[int],
                       tipo: str = TIPO_BOTICA) -> tuple[list[Requisito], int]:
    """Convierte la respuesta del modelo en requisitos verificados. Devuelve (validos, descartados).
    Se descarta todo requisito cuya cita no aparezca literalmente en una pagina de la norma."""
    try:
        data = json.loads(re.sub(r"^```(?:json)?\s*|\s*```$", "", respuesta.strip()))
        items = data["requisitos"]
        assert isinstance(items, list)
    except Exception:
        return [], 0
    validos: list[Requisito] = []
    descartados = 0
    for it in items[:MAX_REQ_POR_CHUNK * 2]:
        if not isinstance(it, dict):
            descartados += 1
            continue
        tema = re.sub(r"\s+", " ", str(it.get("tema") or "")).strip()[:60]
        requisito = re.sub(r"\s+", " ", str(it.get("requisito") or "")).strip()[:240]
        cita = re.sub(r"\s+", " ", str(it.get("cita") or "")).strip()[:260]
        pagina = _pagina_de(cita, paginas, candidatas) if cita else None
        if not (tema and requisito and pagina) or es_definicion_o_titulo(cita):
            descartados += 1
            continue
        articulo = str(it.get("articulo") or "").strip()[:60]
        art_ok = verificar_articulo(articulo, paginas[pagina], cita)
        validos.append(Requisito(tipo, tema, requisito, norma_ref, articulo if art_ok else None, pagina, cita))
    return validos, descartados


def _sin_duplicados(reqs: list[Requisito]) -> list[Requisito]:
    unicos: list[Requisito] = []
    for r in reqs:
        n = _normalizar(r.requisito)
        if not any(u.norma_ref == r.norma_ref and SequenceMatcher(None, n, _normalizar(u.requisito)).ratio() >= 0.85
                   for u in unicos):
            unicos.append(r)
    return unicos


@dataclass
class ResultadoNorma:
    norma_ref: str
    requisitos: list[Requisito]
    descartados: int = 0
    motivo_omitida: str | None = None


def extraer_requisitos(norma_ref: str, paginas: dict[int, str], llm: LlmFn, tipo: str = TIPO_BOTICA) -> ResultadoNorma:
    """Extrae requisitos de una norma. Si su texto en la base es insuficiente, no la usa
    (y lo dice): es preferible un hueco visible a una matriz inventada."""
    chars = sum(len((t or "").strip()) for t in paginas.values())
    if chars < MIN_CHARS_NORMA:
        return ResultadoNorma(norma_ref, [], 0, f"texto insuficiente en la base ({chars} caracteres): cargar la norma completa")
    todos: list[Requisito] = []
    descartados = 0
    for candidatas, texto in _trozos(paginas):
        try:
            respuesta = llm(SYSTEM, f"NORMA {norma_ref}\n\nTEXTO DE LA NORMA:\n{texto}")
        except Exception as exc:
            return ResultadoNorma(norma_ref, _sin_duplicados(todos), descartados, f"falló la IA ({type(exc).__name__})")
        validos, d = parsear_requisitos(respuesta, norma_ref, paginas, candidatas, tipo)
        todos += validos
        descartados += d
    return ResultadoNorma(norma_ref, _sin_duplicados(todos), descartados)
