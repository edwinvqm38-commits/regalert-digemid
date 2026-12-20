import assert from "node:assert/strict";
import test from "node:test";
import {
  construirArchivoExportacion,
  construirArchivoUnico,
  construirPromptNorma,
  naturalezaNorma,
  resumenPartes,
  dividirEnArchivos,
  esArchivoRevisionRequisitos,
  etiquetaPropuesta,
  evaluarDependencias,
  mensajeBloqueoDependencias,
  marcaPropuesta,
  parsearRevisionRequisitos,
} from "./requisitos_chatgpt.ts";

const ID1 = "11111111-1111-4111-8111-111111111111";
const ID2 = "22222222-2222-4222-8222-222222222222";
const ID3 = "33333333-3333-4333-8333-333333333333";

const reqs = [ID1, ID2, ID3].map((id, i) => ({
  id,
  tema: "Almacenamiento",
  requisito: `Requisito ${i + 1}`,
  norma_ref: "DS-014-2011-SA",
  articulo: "Art. 5",
  pagina_norma: 2,
  cita: `cita ${i + 1}`,
}));

test("exporta y reconoce el archivo", () => {
  const txt = construirArchivoExportacion("DS-014-2011-SA", reqs, 1, 1);
  assert.deepEqual(esArchivoRevisionRequisitos(txt), true);
  assert.deepEqual(txt.includes(`=== REQ ${ID2} ===`), true);
});

test("divide en partes", () => {
  assert.deepEqual(dividirEnArchivos([1, 2, 3, 4, 5], 2).map((p) => p.length), [2, 2, 1]);
});

test("lee veredictos, correcciones y problemas", () => {
  const txt = [
    "REGALERT-REQUISITOS v1",
    `=== REQ ${ID1} ===`,
    "REQUISITO: algo",
    "VEREDICTO: OK",
    "REQUISITO_CORREGIDO:",
    "MOTIVO: coincide con la cita",
    "",
    `=== REQ ${ID2} ===`,
    "VEREDICTO: Corregir",
    "REQUISITO_CORREGIDO: El establecimiento debe contar con un Director Técnico",
    "presente durante todo el horario de atención.",
    "MOTIVO: faltaba la presencia",
    "",
    `=== REQ ${ID3} ===`,
    "VEREDICTO:",
    "MOTIVO: sin decidir",
  ].join("\n");
  const { revisiones, problemas } = parsearRevisionRequisitos(txt);
  assert.deepEqual(revisiones.length, 2);
  assert.deepEqual(revisiones[0].veredicto, "OK");
  assert.deepEqual(revisiones[1].veredicto, "CORREGIR");
  assert.deepEqual(
    revisiones[1].requisitoCorregido,
    "El establecimiento debe contar con un Director Técnico\npresente durante todo el horario de atención.",
  );
  assert.deepEqual(problemas.length, 1);
});

test("CORREGIR sin texto es problema", () => {
  const { revisiones, problemas } = parsearRevisionRequisitos(
    `=== REQ ${ID1} ===\nVEREDICTO: CORREGIR\nREQUISITO_CORREGIDO:\nMOTIVO: x`,
  );
  assert.deepEqual(revisiones.length, 0);
  assert.deepEqual(problemas.length, 1);
});

test("marcas y etiquetas", () => {
  assert.deepEqual(marcaPropuesta("DESCARTAR"), "chatgpt:descartar");
  assert.deepEqual(etiquetaPropuesta("chatgpt:ok")?.includes("OK"), true);
  assert.deepEqual(etiquetaPropuesta("123456"), null);
});

test("el prompt trae el contexto de la norma y avisa si esta modificada", () => {
  const p = construirPromptNorma(
    { documentKey: "DS-014-2011-SA", titulo: "Reglamento de Establecimientos Farmaceuticos", estadoVigencia: "modificada" },
    150,
    4,
  );
  assert.equal(p.includes("DS-014-2011-SA"), true);
  assert.equal(p.includes("MODIFICADA"), true);
  assert.equal(p.includes("150 requisitos"), true);
});

test("el prompt cambia segun la norma: modificatoria, manual y relaciones", () => {
  assert.equal(naturalezaNorma("Decreto Supremo que modifica artículos del Reglamento"), "modificatoria");
  assert.equal(naturalezaNorma("Aprueban el Documento Técnico: Manual de Buenas Prácticas de Oficina Farmacéutica"), "manual");
  assert.equal(naturalezaNorma("Aprueban Reglamento de Establecimientos Farmacéuticos"), "reglamento");

  const dsReglamento = construirPromptNorma(
    {
      documentKey: "DS-014-2011-SA",
      titulo: "Aprueban Reglamento de Establecimientos Farmacéuticos",
      estadoVigencia: "modificada",
      afectadaPor: [{ tipo: "modifica", norma: "DS-008-2025-SA", fragmento: "Modificar los artículos 23, 94, 110" }],
      temas: [{ tema: "Director Técnico", n: 12 }],
    },
    150,
    4,
  );
  assert.equal(dsReglamento.includes("REGLAMENTO / NORMA GENERAL"), true);
  assert.equal(dsReglamento.includes("DS-008-2025-SA modifica"), true);
  assert.equal(dsReglamento.includes("Director Técnico (12)"), true);

  const manual = construirPromptNorma(
    { documentKey: "RM-554-2022-MINSA", titulo: "Manual de Buenas Prácticas de Oficina Farmacéutica" },
    88,
    3,
  );
  assert.equal(manual.includes("MANUAL / DOCUMENTO TECNICO"), true);
  assert.equal(manual.includes("OTRAS NORMAS QUE LA MODIFICAN"), false);
});

test("el prompt pide un solo archivo revisado y respuesta compacta", () => {
  const p = construirPromptNorma(
    { documentKey: "X", titulo: "Reglamento X", nombresArchivos: ["requisitos_X.txt"] },
    80,
    1,
  );
  assert.equal(p.includes("requisitos_X_REVISADO.txt"), true);
  assert.equal(p.includes("Recibido: N requisitos"), true);
  assert.equal(p.includes("no repitas TEMA, REQUISITO, NORMA ni CITA"), true);
});

test("archivo unico agrupa por tema y se lee una respuesta compacta con titulos", () => {
  const unico = construirArchivoUnico("DS-014-2011-SA", [
    ...reqs.slice(0, 2),
    { ...reqs[2], tema: "Director Técnico" },
  ]);
  assert.equal(unico.includes("TOTAL_REQUISITOS: 3"), true);
  assert.equal(unico.includes("########## TEMA: Almacenamiento (2 requisitos) ##########"), true);
  assert.equal(unico.includes("########## TEMA: Director Técnico (1 requisitos) ##########"), true);

  const respuesta = [
    "########## TEMA: Almacenamiento (2 requisitos) ##########",
    `=== REQ ${ID1} ===`,
    "VEREDICTO: OK",
    "MOTIVO: Art. 5",
    "########## TEMA: Director Técnico (1 requisitos) ##########",
    `=== REQ ${ID3} ===`,
    "VEREDICTO: DESCARTAR",
    "MOTIVO: es una definicion",
  ].join("\n");
  const { revisiones, problemas } = parsearRevisionRequisitos(respuesta);
  assert.equal(problemas.length, 0);
  assert.deepEqual(revisiones.map((r) => r.veredicto), ["OK", "DESCARTAR"]);
  assert.equal(revisiones[0].motivo, "Art. 5");
});

test("resumen de partes detecta las que faltan", () => {
  const a = construirArchivoExportacion("DS-014-2011-SA", reqs, 1, 3);
  const c = construirArchivoExportacion("DS-014-2011-SA", reqs, 3, 3);
  const r = resumenPartes([a, c]);
  assert.deepEqual(r.presentes, [1, 3]);
  assert.deepEqual(r.faltan, [2]);
  assert.equal(r.norma, "DS-014-2011-SA");
});

test("reconoce la respuesta de ChatGPT aunque no traiga la cabecera", () => {
  const sinCabecera = `=== REQ ${ID1} ===\nVEREDICTO: OK\nMOTIVO: Art. 5\n`;
  assert.equal(esArchivoRevisionRequisitos(sinCabecera), true);
  assert.equal(esArchivoRevisionRequisitos("# NORMA: RM-100-2024\n## PAGINA 1\ntexto"), false);
});

test("bloquea si hay modificaciones sin confirmar o modificatorias sin texto", () => {
  const ok = evaluarDependencias([
    { origen: "DS-008-2025-SA", estado: "confirmada", paginasOrigen: 3 },
    { origen: "DS-X", estado: "rechazada", paginasOrigen: 0 },
  ]);
  assert.equal(ok.bloqueada, false);

  const mal = evaluarDependencias([
    { origen: "DS-4-2021", estado: "pendiente", paginasOrigen: 7 },
    { origen: "DS-4-2021", estado: "pendiente", paginasOrigen: 7 },
    { origen: "DS-9-2015", estado: "confirmada", paginasOrigen: 0 },
  ]);
  assert.equal(mal.bloqueada, true);
  assert.deepEqual(mal.sinConfirmar, ["DS-4-2021"]);
  assert.deepEqual(mal.sinTexto, ["DS-9-2015"]);
  const msg = mensajeBloqueoDependencias("DS-014-2011-SA", mal);
  assert.equal(msg.includes("/derogacionespendientes DS-014-2011-SA"), true);
  assert.equal(msg.includes("/normapdf"), true);
});
