import { assertEquals, assertStringIncludes } from "jsr:@std/assert@1";
import { evaluarConfianza, textoConfianza } from "./confianza.ts";

const BUENA = {
  document_key: "RM-1",
  page_number: 1,
  estado_vigencia: "vigente",
  quality_score: 0.95,
  revisado_manual: false,
  ocr_used: false,
  extraction_method: "pdfplumber",
  has_tables: false,
  posible_formula: false,
};

Deno.test("paginas buenas y vigentes dan confianza alta", () => {
  const c = evaluarConfianza([BUENA]);
  assertEquals(c.nivel, "alta");
  assertEquals(c.motivos, []);
});

Deno.test("sin fuentes la confianza es baja", () => {
  assertEquals(evaluarConfianza([]).nivel, "baja");
});

Deno.test("la peor pagina manda", () => {
  const c = evaluarConfianza([BUENA, { ...BUENA, page_number: 2, quality_score: 0.3 }]);
  assertEquals(c.nivel, "baja");
});

Deno.test("OCR, tablas y calidad media bajan a media; revisado a mano no penaliza", () => {
  assertEquals(evaluarConfianza([{ ...BUENA, ocr_used: true }]).nivel, "media");
  assertEquals(evaluarConfianza([{ ...BUENA, has_tables: true }]).nivel, "media");
  assertEquals(evaluarConfianza([{ ...BUENA, quality_score: 0.7 }]).nivel, "media");
  assertEquals(evaluarConfianza([{ ...BUENA, quality_score: 0.3, ocr_used: true, revisado_manual: true }]).nivel, "alta");
});

Deno.test("vigencia: derogada es baja, parcial es media, desconocida es media", () => {
  assertEquals(evaluarConfianza([{ ...BUENA, estado_vigencia: "derogada" }]).nivel, "baja");
  assertEquals(evaluarConfianza([{ ...BUENA, estado_vigencia: "derogada_parcialmente" }]).nivel, "media");
  assertEquals(evaluarConfianza([{ ...BUENA, estado_vigencia: null }]).nivel, "media");
});

Deno.test("el texto lleva etiqueta, motivos y descargo", () => {
  const t = textoConfianza(evaluarConfianza([{ ...BUENA, ocr_used: true }]), "html");
  assertStringIncludes(t, "MEDIA");
  assertStringIncludes(t, "OCR");
  assertStringIncludes(t, "No reemplaza la norma oficial");
  assertStringIncludes(textoConfianza(evaluarConfianza([BUENA]), "whatsapp"), "*🟢 ALTA*");
});
