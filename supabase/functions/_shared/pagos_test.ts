import assert from "node:assert/strict";
import test from "node:test";
import { guardarPlan, resolverPago } from "./pagos.ts";

type Fila = Record<string, unknown>;

/** Base en memoria con lo que usa pagos.ts. `fallan` hace fallar las
 * escrituras de una tabla. */
function baseFalsa(tablas: Record<string, Fila[]>, fallan: string[] = []) {
  return {
    tablas,
    from(tabla: string) {
      const filtros: Array<(f: Fila) => boolean> = [];
      let cambios: Fila | null = null;
      const ejecutar = () => {
        const filas = (tablas[tabla] ??= []).filter((f) => filtros.every((ok) => ok(f)));
        if (cambios && fallan.includes(tabla)) return { data: null, error: { message: "fallo" } };
        if (cambios) filas.forEach((f) => Object.assign(f, cambios));
        return { data: filas.map((f) => ({ ...f })), error: null };
      };
      const consulta = {
        select: () => consulta,
        eq: (c: string, v: unknown) => (filtros.push((f) => f[c] === v), consulta),
        in: (c: string, v: unknown[]) => (filtros.push((f) => v.includes(f[c])), consulta),
        update: (nuevos: Fila) => ((cambios = nuevos), consulta),
        upsert: (fila: Fila) => {
          if (fallan.includes(tabla)) return Promise.resolve({ error: { message: "fallo" } });
          const filas = (tablas[tabla] ??= []);
          const previa = filas.find((f) => f.telegram_chat_id === fila.telegram_chat_id);
          previa ? Object.assign(previa, fila) : filas.push({ ...fila });
          return Promise.resolve({ error: null });
        },
        maybeSingle: () => {
          const { data, error } = ejecutar();
          return Promise.resolve({ data: data?.[0] ?? null, error });
        },
        then: (ok: (r: unknown) => unknown) => Promise.resolve(ejecutar()).then(ok),
      };
      return consulta;
    },
  };
}

const pago = (nivel: string) => ({ id: "p1", chat_id: "10", nivel, estado: "pendiente" });

async function resolver(db: ReturnType<typeof baseFalsa>, aprobar = true) {
  const avisos: string[] = [];
  let revisiones = 0;
  const resultado = await resolverPago(db, {
    pagoId: "p1",
    aprobar,
    admin: "1",
    hoy: "2026-12-30",
    soporte: "escríbenos",
    avisarCliente: (_chat, texto) => Promise.resolve(avisos.push(texto)),
    iniciarRevision: () => Promise.resolve(revisiones++),
  });
  return { resultado, avisos, revisiones };
}

test("confirmar un plan lo activa 30 dias y avisa una sola vez", async () => {
  const db = baseFalsa({ digemid_pagos_yape: [pago("basico")] });
  const { resultado, avisos } = await resolver(db);
  assert.equal(resultado.ok, true);
  assert.equal(resultado.fechaFin, "2027-01-29");
  assert.equal(db.tablas.digemid_suscripciones[0].estado, "activo");
  assert.equal(avisos.length, 1);

  const repetido = await resolver(db);
  assert.equal(repetido.resultado.ok, false);
  assert.equal(repetido.avisos.length, 0);
});

test("rechazar no activa nada", async () => {
  const db = baseFalsa({ digemid_pagos_yape: [pago("basico")] });
  const { resultado } = await resolver(db, false);
  assert.equal(resultado.estado, "rechazado");
  assert.equal(db.tablas.digemid_suscripciones, undefined);
});

test("si falla la activacion el pago vuelve a pendiente y no se avisa", async () => {
  const db = baseFalsa({ digemid_pagos_yape: [pago("basico")] }, ["digemid_suscripciones"]);
  const { resultado, avisos } = await resolver(db);
  assert.equal(resultado.ok, false);
  assert.equal(db.tablas.digemid_pagos_yape[0].estado, "pendiente");
  assert.equal(avisos.length, 0);
});

test("una recarga no toca el plan y un POES inicia su revision", async () => {
  const recarga = baseFalsa({ digemid_pagos_yape: [pago("recarga:50")] });
  assert.equal((await resolver(recarga)).resultado.ok, true);
  assert.equal(recarga.tablas.digemid_suscripciones, undefined);

  const poes = baseFalsa({
    digemid_pagos_yape: [pago("poes:a")],
    digemid_poes: [{ id: "a", chat_id: "10", estado: "cotizado" }],
  });
  assert.equal((await resolver(poes)).revisiones, 1);
});

test("plan dado a mano cuenta los dias desde hoy", async () => {
  const db = baseFalsa({});
  const { fechaFin } = await guardarPlan(db, { chatId: "10", nivel: "basico", dias: 1, hoy: "2026-12-31" });
  assert.equal(fechaFin, "2027-01-01");
});
