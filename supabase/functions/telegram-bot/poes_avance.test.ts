import assert from "node:assert/strict";
import test from "node:test";
import { parsearAvancePoes } from "./poes_avance.ts";

test("parsea levantadas, por confirmar y no aplica", () => {
  assert.deepEqual(parsearAvancePoes(" L:A-01,A-02 C:A-03 N:E-01"), {
    lev: ["A-01", "A-02"],
    conf: ["A-03"],
    na: ["E-01"],
  });
});

test("acepta grupos vacios con guion y minusculas", () => {
  assert.deepEqual(parsearAvancePoes("L:- c:a-05 N:-"), { lev: [], conf: ["A-05"], na: [] });
});

test("rechaza codigos con forma invalida", () => {
  assert.equal(parsearAvancePoes("L:A-1"), null);
  assert.equal(parsearAvancePoes("L:X-01"), null);
  assert.equal(parsearAvancePoes("L:A-01;DROP"), null);
});

test("rechaza texto sin grupos o con demasiados codigos", () => {
  assert.equal(parsearAvancePoes("hola"), null);
  assert.equal(parsearAvancePoes(""), null);
  const muchos = Array.from({ length: 301 }, (_, i) => `A-${String(i + 1).padStart(3, "0")}`).join(",");
  assert.equal(parsearAvancePoes(`L:${muchos}`), null);
});
