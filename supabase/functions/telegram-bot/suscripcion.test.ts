import assert from "node:assert/strict";
import test from "node:test";
import {
  calcularFechaFinPago,
  conceptoPoes,
  conceptoRecarga,
  consultasDeRecarga,
  estadoVentana,
  limiteDiarioPlan,
  normalizarCodigoOperacion,
  poesIdDeConcepto,
  saldoRecarga,
  suscripcionVigente,
} from "./suscripcion.ts";

const HOY = "2026-12-27";
const activa = (nivel: string, fecha_fin: string | null) => ({ nivel, estado: "activo", fecha_fin });

test("primer pago: 30 dias desde hoy", () => {
  assert.equal(calcularFechaFinPago(null, "basico", HOY, 30), "2027-01-26");
});

test("renovar antes del vencimiento conserva los dias que quedaban", () => {
  assert.equal(calcularFechaFinPago(activa("basico", "2026-12-30"), "basico", HOY, 30), "2027-01-29");
  assert.equal(calcularFechaFinPago(activa("basico", HOY), "basico", HOY, 30), "2027-01-26");
});

test("vencido, cancelado, sin fecha o cambio de plan: cuenta desde hoy", () => {
  const esperado = "2027-01-26";
  assert.equal(calcularFechaFinPago(activa("basico", "2026-08-20"), "basico", HOY, 30), esperado);
  assert.equal(calcularFechaFinPago(activa("basico", "2027-01-10"), "consultoria", HOY, 30), esperado);
  assert.equal(calcularFechaFinPago(activa("basico", null), "basico", HOY, 30), esperado);
  assert.equal(
    calcularFechaFinPago({ nivel: "basico", estado: "cancelado", fecha_fin: "2027-01-10" }, "basico", HOY, 30),
    esperado,
  );
});

test("vigencia: el dia de fecha_fin todavia cuenta", () => {
  assert.equal(suscripcionVigente(activa("basico", HOY), HOY), true);
  assert.equal(suscripcionVigente(activa("basico", "2026-12-26"), HOY), false);
  assert.equal(suscripcionVigente(null, HOY), false);
});

test("codigo de operacion: unifica formatos y conserva ceros", () => {
  assert.equal(normalizarCodigoOperacion(" 000-123 456 "), "000123456");
  assert.equal(normalizarCodigoOperacion("<01234567>"), "01234567");
});

test("codigo de operacion: rechaza lo que no es un codigo", () => {
  for (const malo of ["codigo_de_operacion", "", "12345", "ya pague", "1".repeat(21)]) {
    assert.equal(normalizarCodigoOperacion(malo), null, malo);
  }
});

test("concepto de pago: distingue un POES de un plan", () => {
  assert.equal(poesIdDeConcepto(conceptoPoes("abc-1")), "abc-1");
  assert.equal(poesIdDeConcepto("basico"), null);
});

test("cupo diario: empresarial no tiene limite y los demas conservan el suyo", () => {
  assert.equal(limiteDiarioPlan("empresarial"), null);
  assert.equal(limiteDiarioPlan("consultoria"), 20);
  assert.equal(limiteDiarioPlan("basico"), 5);
  assert.equal(limiteDiarioPlan("gratis"), 5);
  assert.equal(limiteDiarioPlan("desconocido"), 5);
});

const AHORA = new Date("2026-12-27T20:00:00Z");
const hace = (horas: number) => new Date(AHORA.getTime() - horas * 3600_000);
const veces = (n: number, horas: number) => Array.from({ length: n }, () => hace(horas));

test("ventana: sin consultas esta completa y sin hora de liberacion", () => {
  assert.deepEqual(estadoVentana([], AHORA), { restantes: 30, tope: 30, motivo: "ventana", liberaEn: null });
});

test("ventana: empieza con la primera consulta y se libera 5 horas despues", () => {
  const estado = estadoVentana([hace(3), ...veces(29, 1)], AHORA);
  assert.equal(estado.restantes, 0);
  assert.equal(estado.motivo, "ventana");
  assert.equal(estado.liberaEn?.toISOString(), "2026-12-27T22:00:00.000Z");
});

test("ventana: a las 5 horas exactas vuelve el cupo completo", () => {
  assert.equal(estadoVentana(veces(30, 5), AHORA).restantes, 30);
  assert.equal(estadoVentana([...veces(30, 6), hace(1)], AHORA).restantes, 29);
});

test("semana: 300 en 7 dias bloquea aunque la ventana este libre", () => {
  const dias = Array.from({ length: 10 }, (_, i) => veces(30, 160 - i * 12)).flat();
  const estado = estadoVentana(dias, AHORA);
  assert.equal(estado.restantes, 0);
  assert.equal(estado.motivo, "semana");
  assert.equal(estado.liberaEn?.toISOString(), hace(160 - 168).toISOString());
  assert.equal(estadoVentana(veces(300, 169), AHORA).restantes, 30);
});

test("recarga: concepto y saldo", () => {
  assert.equal(consultasDeRecarga(conceptoRecarga(50)), 50);
  for (const otro of ["basico", "poes:1", "recarga:", "recarga:-5", "recarga:x"]) {
    assert.equal(consultasDeRecarga(otro), null, otro);
  }
  assert.equal(saldoRecarga(["recarga:50", "basico", "recarga:50"], 30), 70);
  assert.equal(saldoRecarga([], 3), 0);
});
