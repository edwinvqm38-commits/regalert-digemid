import assert from "node:assert/strict";
import test from "node:test";
import { crearZip, crc32, leerZip } from "./zip_simple.ts";

const enc = new TextEncoder();
const dec = new TextDecoder();

test("crc32 conocido", () => {
  assert.equal(crc32(enc.encode("123456789")), 0xCBF43926);
});

test("crea y lee un zip con acentos y texto repetido (deflate)", async () => {
  const largo = "Requisito de almacenamiento técnico. ".repeat(200);
  const zip = await crearZip([
    { name: "prompt_DS-014-2011-SA.txt", data: enc.encode("hola ñandú") },
    { name: "requisitos_parte1de2.txt", data: enc.encode(largo) },
  ]);
  const leidos = await leerZip(zip);
  assert.equal(leidos.length, 2);
  assert.equal(dec.decode(leidos[0].data), "hola ñandú");
  assert.equal(dec.decode(leidos[1].data), largo);
  assert.equal(leidos[1].name, "requisitos_parte1de2.txt");
});

test("lee un zip hecho por otra herramienta (python)", async () => {
  // zip generado con zipfile.ZIP_DEFLATED: a.txt = "hola\n" * 50
  const b64 =
    "UEsDBBQAAAAIAEmDlF1zRfibCgAAAPoAAAAFAAAAYS50eHTLyM9J5MoYiQQAUEsBAhQDFAAAAAgASYOUXXNF+JsKAAAA+gAAAAUAAAAAAAAAAAAAAIABAAAAAGEudHh0UEsFBgAAAAABAAEAMwAAAC0AAAAAAA==";
  const bytes = Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
  const leidos = await leerZip(bytes);
  assert.equal(leidos.length, 1);
  assert.equal(leidos[0].name, "a.txt");
  assert.equal(dec.decode(leidos[0].data), "hola\n".repeat(50));
});

test("rechaza algo que no es zip", async () => {
  await assert.rejects(() => leerZip(enc.encode("esto no es un zip, solo texto largo ........")));
});
