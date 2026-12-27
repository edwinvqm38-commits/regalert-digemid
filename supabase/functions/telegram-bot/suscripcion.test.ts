import assert from "node:assert/strict";
import test from "node:test";
import {
  calcularFechaFinPago,
  conceptoPoes,
  limiteDiarioPlan,
  normalizarCodigoOperacion,
  poesIdDeConcepto,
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
  assert.equal(limiteDiarioPlan("consultoria"), 100);
  assert.equal(limiteDiarioPlan("basico"), 30);
  assert.equal(limiteDiarioPlan("gratis"), 5);
  assert.equal(limiteDiarioPlan("desconocido"), 5);
});
