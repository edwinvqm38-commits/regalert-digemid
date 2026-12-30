/** Estado de la base de normas: el resumen lo ve cualquiera; lo que falta, el administrador. */
import { urlSegura } from "./vistas.ts";

// deno-lint-ignore no-explicit-any
type Fila = Record<string, any>;

const TIPOS: Record<string, string> = {
  LEY: "Leyes", DL: "Decretos legislativos", DLEY: "Decretos leyes", DU: "Decretos de urgencia", DS: "Decretos supremos",
  RS: "Resoluciones supremas", RM: "Resoluciones ministeriales", RD: "Resoluciones directorales",
  RSG: "Resoluciones andinas", DEC: "Decisiones andinas",
};
// La base guarda algunos tipos con el nombre completo.
const EQUIVALE: Record<string, string> = {
  "LEY": "LEY", "DECRETO SUPREMO": "DS", "RESOLUCIÓN MINISTERIAL": "RM", "RESOLUCION MINISTERIAL": "RM",
  "RESOLUCIÓN DIRECTORAL": "RD", "RESOLUCION DIRECTORAL": "RD",
};

export function resumenNormas(filas: Fila[]) {
  const estados: Record<string, number> = {};
  for (const f of filas) {
    const estado = f.estado_vigencia ?? "sin_verificar";
    estados[estado] = (estados[estado] ?? 0) + 1;
  }
  return { total: filas.length, estados };
}

const comprobada = (f: Fila) => (f.estado_vigencia ?? "sin_verificar") !== "sin_verificar";
const conPdf = (f: Fila) => Boolean(f.file_storage_path);
const conTexto = (f: Fila) => ["text_extracted", "text_extracted_ocr"].includes(f.process_status);
const breve = (f: Fila) => ({ titulo: f.titulo, enlace: urlSegura(f.source_url) ?? urlSegura(f.pdf_url) });

export function vistaBaseLegal(filas: Fila[], faltantes: Fila[]) {
  const porTipo = new Map<string, Fila[]>();
  for (const f of filas) {
    const crudo = String(f.tipo_norma ?? "").toUpperCase();
    const tipo = TIPOS[EQUIVALE[crudo] ?? crudo] ?? "Otros documentos";
    porTipo.set(tipo, [...(porTipo.get(tipo) ?? []), f]);
  }
  const orden = [...Object.values(TIPOS), "Otros documentos"];
  const fechas = filas.map((f) => f.vigencia_comprobada_en).filter(Boolean).sort();
  return {
    total: filas.length,
    con_pdf: filas.filter(conPdf).length,
    con_texto: filas.filter(conTexto).length,
    comprobadas: filas.filter(comprobada).length,
    ultima_comprobacion: fechas.at(-1) ?? null,
    tipos: orden.filter((t) => porTipo.has(t)).map((tipo) => {
      const suyas = porTipo.get(tipo)!;
      return {
        tipo, total: suyas.length, comprobadas: suyas.filter(comprobada).length,
        con_pdf: suyas.filter(conPdf).length, con_texto: suyas.filter(conTexto).length,
      };
    }),
    faltantes: faltantes.filter((f) => f.estado === "pendiente").map((f) => ({ titulo: f.etiqueta, veces: f.veces_citada ?? 0 })),
    sin_pdf: filas.filter((f) => !conPdf(f)).map(breve),
    sin_texto: filas.filter((f) => conPdf(f) && !conTexto(f)).map(breve),
  };
}
