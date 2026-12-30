/** Da forma a lo que ve la web. Solo sale lo que se nombra aquí: rutas internas
 * de archivos, costos de IA y errores técnicos nunca se envían. */
import { etiquetaVigencia } from "../_shared/vigencia.ts";
import { nombrarNormas } from "../telegram-bot/nombre_norma.ts";

// deno-lint-ignore no-explicit-any
type Fila = Record<string, any>;

export const ESTADOS_POES: Record<string, string> = {
  pendiente_analisis: "Analizando",
  cotizado: "Falta decidir la revisión",
  confirmado_ia: "En revisión",
  revisado: "Revisado",
  cancelado: "Revisión cancelada",
  error: "No se pudo procesar",
};

// El primero que coincide decide: una alerta de riesgos puede mencionar falsificados.
const TIPOS_ALERTA: [RegExp, string, string][] = [
  [/RIESGO|ACTUALIZACI[OÓ]N|RECOMENDACI/i, "seguridad", "Seguridad de uso"],
  [/FALSIFIC/i, "falsificado", "Producto falsificado"],
  [/RETIRO/i, "retiro", "Retiro del mercado"],
  [/SIN REGISTRO SANITARIO/i, "sin_registro", "Sin registro sanitario"],
  [/COMERCIALIZACI[OÓ]N/i, "venta_ilegal", "Venta ilegal"],
];

const ENCABEZADO_ALERTA =
  /ALERTA\s+(?:DIGEMID\s+)?N\S{0,2}\s*\d+\s*[-–]\s*\d+\s+([\s\S]+?)\s+La\s+Direcci[oó]n\s+General/i;

/** Asunto que DIGEMID escribe bajo el número de la alerta. El título guardado
 * solo repite el número, así que no le dice nada a quien lee la lista. */
export function asuntoAlerta(textoPagina: string | null | undefined): string | null {
  const asunto = textoPagina?.match(ENCABEZADO_ALERTA)?.[1].replace(/\s+/g, " ").trim();
  if (!asunto || asunto.length > 300) return null;
  // Con cifras o iniciales suele haber marcas, dosis o empresas: se deja como en el original.
  if (/\d|\bS\.\s?A\./.test(asunto)) return asunto;
  const minusculas = asunto.toLowerCase().replace(/\b(oms|anmat|digemid|amdaa)\b/g, (sigla) => sigla.toUpperCase());
  return minusculas[0].toUpperCase() + minusculas.slice(1);
}

const ORDEN_SEVERIDAD: Record<string, number> = { alta: 0, media: 1, baja: 2 };
const lista = (valor: unknown): unknown[] => Array.isArray(valor) ? valor : [];
const texto = (valor: unknown): string | null => typeof valor === "string" && valor.trim() ? valor : null;

/** Solo http(s): un enlace guardado con otro esquema no debe llegar al navegador. */
export function urlSegura(valor: unknown): string | null {
  const url = texto(valor)?.trim();
  return url && /^https?:\/\//i.test(url) ? url : null;
}

/** Una observación tiene respaldo si trae cita verificada o nace de un requisito validado.
 * Es la misma regla del resumen que envía el bot (_resumen_chat). */
export function tieneRespaldo(h: Fila): boolean {
  return h.origen === "requisito_validado" || Boolean(h.cita);
}

/** "pendiente" no se guarda: es lo que vale una observación sin marcar. */
export const ESTADOS_OBSERVACION = ["pendiente", "levantada", "por_confirmar", "no_aplica"];

/** Regulan otros establecimientos o actividades: lo que piden no suele tocarle a una botica.
 * Misma lista que NORMAS_NO_APLICAN_BOTICA en scripts/poes_integracion.py. */
const NORMAS_AJENAS: Record<string, string> = {
  "RM-1053-2020": "farmacovigilancia de droguerías, laboratorios y almacenes",
  "DS-21-2018": "laboratorios que fabrican productos",
  "RM-779-2019": "inspección de laboratorios que fabrican productos",
  "DS-17-2018": "laboratorios de control de calidad",
  "RM-506-2019": "inspección de laboratorios de control de calidad",
  "RM-203-2024": "mezclas parenterales en hospitales",
  "DS-21-2017": "ensayos clínicos",
  "DS-5-2019": "cannabis medicinal, solo con licencia",
  "DS-26-2019": "una obligación sobre genéricos cuya base legal ya venció",
};

/** Tener disponible el 30 % en genéricos no alcanza a las microempresas: Ley 29459, art. 27.4
 * (Ley 32033), y DS 014-2011-SA, art. 32-A (DS 020-2024-SA). Ofrecer alternativas genéricas al
 * dispensar (art. 49) sí les toca: si la observación habla de eso, no se toma como exonerada. */
function exoneraMicroempresa(h: Fila): boolean {
  if (!/^(DS-0?20-2024|DS-0?14-2011|LEY-29459|LEY-32033)\b/i.test(h.norma_ref ?? "")) return false;
  const descripcion = String(h.descripcion ?? "");
  if (/ofre(cer|zca|ce)|inducir|precios/i.test(descripcion)) return false;
  return /\b(32\s?-\s?A|27\.4)\b/i.test(h.articulo ?? "") || (/\b30\s?%/.test(descripcion) && /gen[eé]ric/i.test(descripcion));
}

/** El análisis corta los textos muy largos y termina en puntos suspensivos. */
export const textoCortado = (valor: string | null) => /(…|\.\.\.)\s*$/.test(valor ?? "");

/** Última página del procedimiento de la observación: ahí se agrega el texto nuevo. */
function ultimaPagina(h: Fila, procedimientos: Fila[]): number | null {
  const p = procedimientos.find((x) => x.numero === h.numero && x.pagina_inicio === h.pagina_inicio);
  return p && p.paginas_fisicas > 0 ? p.pagina_inicio + p.paginas_fisicas - 1 : null;
}

/** `i` es la posición en el reporte guardado: identifica la observación aunque aquí cambie el orden. */
export function vistaObservaciones(
  reporteIa: Fila | null | undefined, avance?: Fila | null, procedimientos: Fila[] = [], normas: Fila[] = [], microempresa: boolean | null = null,
) {
  const porClave = new Map(normas.map((n) => [n.document_key, n]));
  return lista(reporteIa?.hallazgos)
    .map((h) => h as Fila)
    .map((h) => ({ h, solo: microempresa !== false && exoneraMicroempresa(h) }))
    .map(({ h, solo }, i) => ({
      i,
      // Lo que la persona marcó manda sobre lo que dice su perfil.
      estado: ESTADOS_OBSERVACION.includes(avance?.web?.[i]) ? avance!.web[i] as string : solo && microempresa ? "no_aplica" : "pendiente",
      /** "exonerada": no le toca. "por_indicar": depende de un dato que falta en el perfil. */
      microempresa: solo ? microempresa ? "exonerada" : "por_indicar" : null,
      procedimiento: texto(h.procedimiento),
      severidad: h.severidad in ORDEN_SEVERIDAD ? h.severidad as string : "baja",
      descripcion: texto(h.descripcion) ?? "Observación sin descripción",
      norma: texto(h.norma_ref) && (nombrarNormas(h.norma_ref) || h.norma_ref),
      norma_estado: porClave.get(h.norma_ref)?.estado_vigencia ?? null,
      norma_enlace: urlSegura(porClave.get(h.norma_ref)?.source_url) ?? urlSegura(porClave.get(h.norma_ref)?.pdf_url),
      norma_ajena: NORMAS_AJENAS[h.norma_ref] ?? null,
      articulo: texto(h.articulo),
      cita: texto(h.cita),
      pagina: Number(h.pagina ?? h.pagina_inicio) || null,
      en_manual: texto(h.en_poes),
      texto_actual: texto(h.texto_actual),
      accion: texto(h.accion),
      texto_propuesto: texto(h.texto_sugerido),
      texto_cortado: textoCortado(texto(h.texto_sugerido)),
      /** Texto que la persona aceptó o escribió para su manual. */
      texto_aplicado: texto(avance?.textos?.[i]),
      pagina_fin: ultimaPagina(h, procedimientos),
      evidencia: lista(h.evidencia).filter((e) => texto(e)),
      respaldada: tieneRespaldo(h),
    }))
    .sort((a, b) =>
      Number(b.respaldada) - Number(a.respaldada) ||
      ORDEN_SEVERIDAD[a.severidad] - ORDEN_SEVERIDAD[b.severidad] ||
      (a.pagina ?? 1e6) - (b.pagina ?? 1e6)
    );
}

/** Cuánto falta levantar. Cuenta lo respaldado por la norma; si no hay, lo demás. */
export function resumenAvance(reporteIa: Fila | null | undefined, avance?: Fila | null, microempresa: boolean | null = null) {
  const todas = vistaObservaciones(reporteIa, avance, [], [], microempresa);
  const respaldadas = todas.filter((o) => o.respaldada);
  const cuentan = (respaldadas.length ? respaldadas : todas).filter((o) => o.estado !== "no_aplica");
  const levantadas = cuentan.filter((o) => o.estado === "levantada").length;
  return { total: cuentan.length, levantadas, pendientes: cuentan.length - levantadas };
}

/** Igual que _huella() del informe: mismo procedimiento, norma y tipo de problema. */
const huella = (h: Fila) => JSON.stringify([h.numero ?? null, h.norma_ref ?? null, h.tipo ?? null]);

/** Compara la revisión nueva con la de la versión anterior del mismo manual. */
function compararVersiones(actual: Fila, anterior: Fila) {
  const antes = lista(anterior.reporte_ia?.hallazgos) as Fila[];
  const ahora = lista(actual.reporte_ia?.hallazgos) as Fila[];
  const huellasAntes = new Set(antes.map(huella));
  const huellasAhora = new Set(ahora.map(huella));
  const levantadas = new Set(antes.filter((_, i) => anterior.avance?.web?.[i] === "levantada").map(huella));
  return {
    /** Por posición en el reporte nuevo. */
    marcas: ahora.map((h) => !huellasAntes.has(huella(h)) ? "nueva" : levantadas.has(huella(h)) ? "reaparece" : "sigue"),
    resueltas: antes.filter((h) => !huellasAhora.has(huella(h))).map((h) => texto(h.descripcion)).filter(Boolean),
  };
}

export function vistaDocumento(f: Fila) {
  return {
    id: f.id,
    nombre: f.file_name,
    estado: f.estado,
    estado_texto: f.igual_a ? "Repetido" : ESTADOS_POES[f.estado] ?? "En proceso",
    igual_a: f.igual_a ?? null,
    paginas: f.total_paginas ?? null,
    subido: f.created_at,
    revisado: f.ultima_revision_ia_en ?? null,
    /** Se guarda con cada cambio; null si aún no se marcó nada. */
    avance: f.resumen ?? f.avance?.resumen ?? null,
  };
}

/** `anterior`: la versión previa revisada, o el documento al que este es igual. */
export function vistaDetalle(f: Fila, anterior: Fila | null = null, normas: Fila[] = [], microempresa: boolean | null = null) {
  const m: Fila = f.reporte_mecanico ?? {};
  const revisado = f.estado === "revisado";
  const comparacion = revisado && anterior && !f.igual_a ? compararVersiones(f, anterior) : null;
  const observaciones = revisado
    ? vistaObservaciones(f.reporte_ia, f.avance, lista(m.procedimientos) as Fila[], normas, microempresa).map((o) => ({ ...o, comparacion: comparacion?.marcas[o.i] ?? null }))
    : [];
  return {
    ...vistaDocumento(f),
    precio: f.estado === "cotizado" ? Number(f.cotizacion?.precio_pen) || null : null,
    // Sin procedimientos reconocidos la revisión no tendría qué leer: no se cobra.
    revisable: f.estado === "cotizado" ? lista(f.procedimientos_meta).length > 0 : null,
    analisis: f.reporte_mecanico
      ? {
        lectura_pct: m.lectura_pct ?? null,
        procedimientos: lista(m.procedimientos).length,
        incompletos: lista(m.incompletos),
        indice: lista(m.indice_inconsistente),
        vigencia_vencida: lista(m.vigencia_vencida),
        avisos: lista(m.avisos),
      }
      : null,
    observaciones,
    anterior: anterior && {
      id: anterior.id,
      nombre: anterior.file_name,
      revisado: anterior.ultima_revision_ia_en ?? null,
      ...(anterior.estado === "revisado" ? resumenAvance(anterior.reporte_ia, anterior.avance, microempresa) : {}),
    },
    resueltas: comparacion?.resueltas ?? null,
    sin_revisar: revisado ? lista(f.reporte_ia?.errores).length : 0,
    informe: Boolean(f.informe_path),
  };
}

export function vistaSustento(f: Fila) {
  return { id: f.id, observacion: f.observacion, nombre: f.nombre, foto: String(f.ruta).endsWith(".jpg"), subido: f.creado_en };
}

export function vistaAlerta(f: Fila) {
  const asunto = asuntoAlerta((lista(f.digemid_documento_paginas)[0] as Fila | undefined)?.text_content);
  const tipo = TIPOS_ALERTA.find(([patron]) => asunto && patron.test(asunto));
  return {
    clave: f.document_key,
    titulo: asunto ?? f.title,
    fecha: f.published_date,
    tipo: tipo?.[1] ?? null,
    tipo_texto: tipo?.[2] ?? null,
    pdf: urlSegura(f.file_url),
    ficha: urlSegura(f.detail_url),
  };
}

export function vistaNorma(f: Fila) {
  return {
    clave: f.document_key,
    titulo: f.titulo,
    anio: f.anio ?? null,
    fecha: f.fecha_publicacion ?? null,
    estado: f.estado_vigencia ?? "sin_verificar",
    estado_texto: etiquetaVigencia(f.estado_vigencia),
    por: texto(nombrarNormas(f.vigencia_norma_fuente ?? "")),
    nota: texto(f.vigencia_observacion),
    /** Lo que respalda el estado. */
    prueba: texto(f.vigencia_cita),
    prueba_enlace: urlSegura(f.vigencia_fuente_url),
    enlace: urlSegura(f.source_url) ?? urlSegura(f.pdf_url),
  };
}

/** Deja la búsqueda en letras, números y separadores simples: así no puede
 * alterar el filtro que se envía a la base. */
export function limpiarBusqueda(valor: string | null): string {
  return (valor ?? "").normalize("NFC").replace(/[^\p{L}\p{N}\s./°-]/gu, " ").replace(/\s+/g, " ").trim().slice(0, 80);
}
