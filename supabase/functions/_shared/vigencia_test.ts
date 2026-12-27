import { assert, assertEquals, assertStringIncludes } from "jsr:@std/assert@1";
import {
  advertenciaVigencia,
  avisosVigencia,
  debeCambiarEstado,
  encabezadoNoRige,
  etiquetaVigencia,
} from "./vigencia.ts";

Deno.test("una norma sin estado registrado nunca se etiqueta como vigente", () => {
  assertEquals(etiquetaVigencia(null), "SIN VERIFICAR");
  assertEquals(etiquetaVigencia("sin_verificar"), "SIN VERIFICAR");
  assertEquals(etiquetaVigencia("vigente"), "VIGENTE");
});

Deno.test("al modelo se le prohibe afirmar la vigencia de una norma sin verificar", () => {
  assertStringIncludes(advertenciaVigencia("sin_verificar")!, "No digas que está vigente");
  assertStringIncludes(advertenciaVigencia("proyecto")!, "no obliga");
  assertStringIncludes(advertenciaVigencia("derogada", "RM 633-2023")!, "RM 633-2023");
  assertEquals(advertenciaVigencia("vigente"), null);
  assertEquals(advertenciaVigencia(null), null);
});

Deno.test("el usuario ve un aviso por norma, con la norma que lo establece", () => {
  const avisos = avisosVigencia([
    { document_key: "RM-1361-2018", estado_vigencia: "derogada", vigencia_norma_fuente: "RM 633-2023" },
    { document_key: "RM-1361-2018", estado_vigencia: "derogada", vigencia_norma_fuente: "RM 633-2023" },
    { document_key: "RM-2", estado_vigencia: "vigente" },
    { document_key: "ALERTA-1", estado_vigencia: null },
  ]);
  assertEquals(avisos, ["RM-1361-2018: está derogada: ya no rige (RM 633-2023)."]);
});

Deno.test("solo lo que no rige lleva encabezado", () => {
  assertStringIncludes(encabezadoNoRige([{ document_key: "RM-1", estado_vigencia: "proyecto" }]), "no obliga");
  assertEquals(encabezadoNoRige([{ document_key: "RM-1", estado_vigencia: "sin_verificar" }]), "");
});

Deno.test("una modificacion no reemplaza una derogacion", () => {
  assert(!debeCambiarEstado("derogada", "modificada"));
  assert(!debeCambiarEstado("derogada_parcialmente", "modificada"));
  assert(!debeCambiarEstado("proyecto", "modificada"));
  assert(debeCambiarEstado("modificada", "derogada"));
  assert(debeCambiarEstado("sin_verificar", "modificada"));
  assert(debeCambiarEstado("vigente", "modificada"));
});
