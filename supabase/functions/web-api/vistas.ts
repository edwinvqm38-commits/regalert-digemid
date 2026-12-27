/** Da forma a lo que ve la web. Solo sale lo que se nombra aquí: rutas internas
 * de archivos, costos de IA y errores técnicos nunca se envían. */
import { etiquetaVigencia } from "../_shared/vigencia.ts";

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

const TIPOS_ALERTA: Record<string, string> = {
  producto_falsificado: "Producto falsificado",
  producto_sanitario_falsificado: "Producto sanitario falsificado",
  retiro_mercado_control_calidad: "Retiro del mercado",
  comercializacion_ilegal_producto_sin_rs: "Sin registro sanitario",
};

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

export function vistaObservaciones(reporteIa: Fila | null | undefined) {
  return lista(reporteIa?.hallazgos)
    .map((h) => h as Fila)
    .map((h) => ({
      procedimiento: texto(h.procedimiento),
      severidad: h.severidad in ORDEN_SEVERIDAD ? h.severidad as string : "baja",
      descripcion: texto(h.descripcion) ?? "Observación sin descripción",
      norma: texto(h.norma_ref),
      articulo: texto(h.articulo),
      cita: texto(h.cita),
      pagina: Number(h.pagina ?? h.pagina_inicio) || null,
      en_manual: texto(h.en_poes),
      texto_actual: texto(h.texto_actual),
      accion: texto(h.accion),
      texto_propuesto: texto(h.texto_sugerido),
      evidencia: lista(h.evidencia).filter((e) => texto(e)),
      respaldada: tieneRespaldo(h),
    }))
    .sort((a, b) =>
      Number(b.respaldada) - Number(a.respaldada) ||
      ORDEN_SEVERIDAD[a.severidad] - ORDEN_SEVERIDAD[b.severidad] ||
      (a.pagina ?? 1e6) - (b.pagina ?? 1e6)
    );
}

export function vistaDocumento(f: Fila) {
  return {
    id: f.id,
    nombre: f.file_name,
    estado: f.estado,
    estado_texto: ESTADOS_POES[f.estado] ?? "En proceso",
    paginas: f.total_paginas ?? null,
    subido: f.created_at,
    revisado: f.ultima_revision_ia_en ?? null,
  };
}

export function vistaDetalle(f: Fila) {
  const m: Fila = f.reporte_mecanico ?? {};
  const revisado = f.estado === "revisado";
  const observaciones = revisado ? vistaObservaciones(f.reporte_ia) : [];
  const avance: Fila | null = f.avance ?? null;
  return {
    ...vistaDocumento(f),
    precio: f.estado === "cotizado" ? Number(f.cotizacion?.precio_pen) || null : null,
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
    sin_revisar: revisado ? lista(f.reporte_ia?.errores).length : 0,
    avance: avance
      ? {
        levantadas: lista(avance.lev).length,
        por_confirmar: lista(avance.conf).length,
        no_aplica: lista(avance.na).length,
      }
      : null,
    informe: Boolean(f.informe_path),
  };
}

export function vistaAlerta(f: Fila) {
  const tipos = lista(f.digemid_alerta_productos).map((p) => (p as Fila).alert_type);
  return {
    clave: f.document_key,
    titulo: f.title,
    fecha: f.published_date,
    tipo: TIPOS_ALERTA[tipos[0]] ?? null,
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
    por: texto(f.vigencia_norma_fuente),
    nota: texto(f.vigencia_observacion),
    enlace: urlSegura(f.source_url) ?? urlSegura(f.pdf_url),
  };
}

/** Deja la búsqueda en letras, números y separadores simples: así no puede
 * alterar el filtro que se envía a la base. */
export function limpiarBusqueda(valor: string | null): string {
  return (valor ?? "").normalize("NFC").replace(/[^\p{L}\p{N}\s./°-]/gu, " ").replace(/\s+/g, " ").trim().slice(0, 80);
}
