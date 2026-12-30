import assert from "node:assert/strict";
import { evaluarConfianza } from "../_shared/confianza.ts";
import {
  mensajeConsulta,
  type PartesRespuesta,
  relacionesParaMensaje,
  separarCuerpo,
  textoParaAudio,
} from "./respuesta_formato.ts";
import { formatearFecha, nombrarNormas } from "./nombre_norma.ts";
import { parrafosLegibles, textoDePagina } from "./texto_legible.ts";

const pagina = {
  document_key: "LEY-29459",
  page_number: 2,
  estado_vigencia: "modificada",
  vigencia_norma_fuente: "LEY-32033, LEY-31013-2020, LEY-32319-2025",
  quality_score: 0.95,
  ocr_used: true,
  has_tables: false,
};
const confianza = evaluarConfianza([pagina]);
const partes: PartesRespuesta = {
  cuerpo: `<b>El artículo 5 define las autoridades sanitarias: la ANS y la ANM</b>

• La <b>ANS</b> define las políticas y normas.
• La <b>ANM</b> propone políticas y controla.

⚠️ Esta norma está marcada como MODIFICADA (por LEY-32033); no debe presentarse como vigente sin esa aclaración.

📌 Fuente: <b>LEY-29459</b> — 2009-11-26, pág. 2

⚠️ Verificar con el PDF original:
el encabezado presenta una deformación OCR.`,
  relaciones: "",
  norma: { documentKey: "LEY-29459", titulo: "Ley de los productos <farmacéuticos>", fecha: "2009-11-26" },
  articulo: "5",
  paginas: [2],
};

Deno.test("cada aviso aparece una sola vez y en orden", () => {
  const m = mensajeConsulta(partes, confianza, "\n\n<i>Te quedan 4 de 5 consultas hoy.</i>");
  assert.equal(m.match(/modificada/gi)?.length, 1);
  assert.equal(m.match(/⚠️/g)?.length, 1);
  assert.equal(m.match(/escaneado/g)?.length, 1);
  assert.doesNotMatch(m, /OCR|LEY-|No la presentes|<farmacéuticos>/);
  const orden = ["📖 <b>Ley 29459 · Artículo 5</b>", "<b>El artículo 5", "📌", "⚠️", "🟡", "Te quedan"].map((t) => m.indexOf(t));
  assert.ok(orden.every((n) => n >= 0));
  assert.deepEqual(orden, [...orden].sort((a, b) => a - b));
  assert.match(m, /artículo 5, pág\. 2 \(26\/11\/2009\)/);
  assert.match(m, /Ley 32033, Ley 31013, Ley 32319/);
});

Deno.test("un aviso del modelo sobre tablas o un artículo cambiado se conserva", () => {
  const { avisos } = separarCuerpo(
    "x\n\n⚠️ Verificar con el PDF original: tabla aplanada por OCR\n\n⚠️ El artículo 6 de la norma fue modificada por otra ley",
  );
  assert.equal(avisos.length, 2);
});

Deno.test("una norma derogada abre con el aviso y no lo repite abajo", () => {
  const c = evaluarConfianza([{ ...pagina, estado_vigencia: "derogada" }]);
  const m = mensajeConsulta({ ...partes, cuerpo: "⛔ LEY-29459: está derogada: ya no rige.\n\nTexto" }, c);
  assert.equal(m.match(/derogada/g)?.length, 1);
  assert.match(m, /Confianza baja/);
});

Deno.test("un mensaje largo cabe en Telegram sin perder los avisos ni romper etiquetas", () => {
  const m = mensajeConsulta({ ...partes, cuerpo: "<b>dato</b> largo ".repeat(600), relaciones: "\nz".repeat(500) }, confianza);
  assert.ok(m.length <= 4000);
  assert.match(m, /Ten en cuenta/);
  assert.equal(m.match(/<b>/g)?.length, m.match(/<\/b>/g)?.length);
});

Deno.test("el audio dice la vigencia primero y sin etiquetas", () => {
  const t = textoParaAudio(partes, confianza);
  assert.match(t, /^Ley 29459 fue modificada; el texto citado puede no ser el actual\./);
  assert.doesNotMatch(t, /<b>|📌|⚠️|•/);
});

Deno.test("relaciones: sin rechazadas ni repetidas, confirmadas primero", () => {
  const norma = { id: "a", document_key: "LEY-29459" };
  const base = { norma_afectada_id: "a", norma_origen_id: "b" };
  const t = relacionesParaMensaje([
    { ...base, tipo_relacion: "modifica", norma_origen_document_key: "LEY-32033", estado: "pendiente" },
    { ...base, tipo_relacion: "deroga", norma_origen_document_key: "RM-1-2020", estado: "rechazada" },
    { ...base, tipo_relacion: "exonera", norma_origen_document_key: "LEY-32319-2025", estado: "confirmada", articulos_afectados: "10 y 11" },
    { ...base, tipo_relacion: "modifica", norma_origen_document_key: "LEY-32033", estado: "pendiente" },
  ], norma);
  assert.doesNotMatch(t, /Derogada/);
  assert.equal(t.match(/Ley 32033/g)?.length, 1);
  assert.ok(t.indexOf("Ley 32319</b> (arts. 10 y 11)") < t.indexOf("Ley 32033</b> — por confirmar"));
});

Deno.test("nombres y fechas legibles", () => {
  assert.equal(nombrarNormas("DS-016-2011-SA y RM-727-2025"), "DS 016-2011-SA y RM 727-2025");
  assert.equal(formatearFecha("2009-11-26"), "26/11/2009");
});

const ARTICULO_5 = `: Artículo -59.- De:la Autoridad Nacional de Salud
(ANS) y: de:+la Autoridad Nacional de Productos

Farmacéuticos, Dispositivos Médicos y Productos '

Sanitarios (ANM) <

Ea Autoridad Nacional de Salud (ANS) es la entidad
responsable. de' definir las políticas y normas referentes
a productos * farmacéuticos, dispositivos médicos y
productos sanitarios. .

La Autoridad Nacional de: Próductos Farmacéuticos,

“Dispositivos Médicos y Productos Sanitarios (ANM) es

la entidad responsable de proponer políticas y, 'dentro de
su ámbito, normar, regular, evaluar, ejecutar, controlar,
supervisar, vigilar, auditar, certificar y acreditar en
temas relacionados a lo establecido en la presente Ley,
implementando.un sistema de administración eficiente
sustentado en estándares internacionales. Asimismo,
convoca y coordina con organizaciones públicas, privadas

y comunidad en general para el efectivo cumplimiento de

lo dispuesto en la presente Ley.
] CAPÍTULO tl
DE LA CLASIFICACIÓN DE PRODUCTOS

FARMACÉUTICOS, DISPOSITIVOS MÉDICOS Y
PRODUCTOS SANITARIOS`;

Deno.test("artículo 5 de la Ley 29459: tres párrafos, número correcto y sin el capítulo siguiente", () => {
  const p = parrafosLegibles(ARTICULO_5, { ocr: true, articulo: "5", numeroRecuperado: true });
  assert.deepEqual(p.map((x) => x.texto.slice(0, 40)), [
    "Artículo 5°.- De la Autoridad Nacional d",
    "Ea Autoridad Nacional de Salud (ANS) es ",
    "La Autoridad Nacional de Próductos Farma",
  ]);
  const palabras = (t: string) => t.match(/\p{L}+/gu) ?? [];
  // No se cambia, añade ni pierde ninguna palabra del artículo.
  assert.deepEqual(
    palabras(p.map((x) => x.texto).join(" ")),
    palabras(ARTICULO_5.split("] CAPÍTULO")[0]),
  );
});

Deno.test("no altera cifras, signos de comparación, incisos ni direcciones", () => {
  const t = "Artículo 7*.- Requisitos\na) Temperatura > 30 °C y < 25%: 1.5 mg/mL\nb) Ver http://www.digemid.minsa.gob.pe\nc) Ley N* 1161";
  const p = parrafosLegibles(t, { ocr: true }).map((x) => x.texto);
  assert.deepEqual(p, [
    "Artículo 7°.- Requisitos",
    "a) Temperatura > 30 °C y < 25%: 1.5 mg/mL",
    "b) Ver http://www.digemid.minsa.gob.pe",
    "c) Ley N° 1161",
  ]);
});

Deno.test("elige text_raw solo si text_normalized quedó pegado y nadie lo revisó", () => {
  const p = {
    text_normalized: "productossanitariosdeusoenseres humanosencuantoseaaplicable a cada caso",
    text_raw: "productos sanitarios de uso en seres humanos en cuanto sea aplicable a cada caso",
  };
  assert.equal(textoDePagina(p), p.text_raw);
  assert.equal(textoDePagina({ ...p, revisado_manual: true }), p.text_normalized);
  assert.equal(textoDePagina({ text_normalized: "texto normal", text_raw: "otro" }), "texto normal");
});

Deno.test("une números de norma, direcciones y palabras cortados al final de la línea", () => {
  const t = "Que se modifica la Resolución Ministerial N* 554-\n2022/MINSA y el docu-\nmento publicado en http://www.\nminsa.gob.pe/normas";
  assert.equal(
    parrafosLegibles(t, { ocr: true }).map((x) => x.texto).join("|"),
    "Que se modifica la Resolución Ministerial N° 554-2022/MINSA y el documento publicado en http://www.minsa.gob.pe/normas",
  );
});

Deno.test("separa el título del artículo de su primer párrafo", () => {
  const t = "Artículo 10*.- Control y vigilancia sanitaria de los establecimientos no farmacéuticos\n\nEl control y vigilancia sanitaria de los almacenes aduaneros está a cargo de la Autoridad\nNacional.";
  assert.equal(parrafosLegibles(t, { ocr: true }).length, 2);
});
