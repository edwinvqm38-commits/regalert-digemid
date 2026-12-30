import { strict as assert } from "node:assert";
import { createLocalJWKSet, exportJWK, generateKeyPair, SignJWT } from "npm:jose@5.9.6";
import { crearSesion, crearSesionAdmin, crearVinculo, derivarSecretoSesion, idDeGoogle, leerSesion } from "./auth.ts";
import { generarCodigoWeb, huellaCodigoWeb, mostrarCodigoWeb, normalizarCodigoWeb } from "../_shared/codigo_web.ts";
import { elegirRepetido, huellaArchivo } from "../_shared/poes_entrada.ts";
import type { DatosAdmin } from "./admin.ts";
import { atender, type Datos, type Dependencias } from "./handler.ts";
import {
  NIVEL_PRECIOS,
  NIVEL_LIMITES_DIARIOS,
  RECARGA_CONSULTAS,
  RECARGA_PRECIO,
  SEMANA_CONSULTAS,
  VENTANA_CONSULTAS,
  VENTANA_HORAS,
} from "../telegram-bot/suscripcion.ts";
import { PLANES, RECARGA } from "../../../web/planes.js";
import { rucValido } from "./perfil.ts";
import { asuntoAlerta, limpiarBusqueda, urlSegura, vistaAlerta, vistaDetalle } from "./vistas.ts";

const ORIGEN = "https://web.example";
const BASE = "https://x.supabase.co/functions/v1/web-api";
const SECRETO = "s".repeat(40);
const DOC = "11111111-1111-4111-8111-111111111111";
const FILA = {
  id: DOC, file_name: "manual.pdf", estado: "revisado", storage_path: "100/a.pdf", informe_path: "100/informe.pdf",
  cotizacion: { precio_pen: 18, costo_usd: 0.4 }, error_mensaje: "detalle interno", total_paginas: 3,
  reporte_mecanico: { lectura_pct: 98, procedimientos: [{}, {}] },
  reporte_ia: {
    errores: ["POE 3"],
    hallazgos: [
      { severidad: "alta", descripcion: "sugerencia", origen: "ia" },
      { severidad: "media", descripcion: "con cita", cita: "texto literal", pagina: 2 },
    ],
  },
};

/** Base falsa con dos personas: 100 tiene el documento, 200 no. */
function datos(cambios: Partial<Datos> = {}): Datos {
  const propio = (chat: string, id: string) => chat === "100" && id === DOC;
  return {
    usarCodigo: () => Promise.resolve(null),
    chatDeGoogle: () => Promise.resolve(null),
    vincularGoogle: () => Promise.resolve(),
    quitarGoogle: () => Promise.resolve(),
    tieneGoogle: () => Promise.resolve(false),
    usuario: (c) => Promise.resolve(["100", "200"].includes(c) ? { nombre: "Ana" } : null),
    suscripcion: () => Promise.resolve({ nivel: "basico", estado: "activo", fecha_fin: "2026-01-10" }),
    pagos: () =>
      Promise.resolve([
        { nivel: "poes:abc", monto_esperado: "18.00", estado: "confirmado" },
        { nivel: "recarga:50", monto_esperado: "10.00", estado: "pendiente" },
        { nivel: "basico", monto_esperado: "29.00", estado: "confirmado" },
      ]),
    documentos: (c) => Promise.resolve(c === "100" ? [FILA] : []),
    documento: (c, id) => Promise.resolve(propio(c, id) ? FILA : null),
    crearPago: () => Promise.resolve("pago-1"),
    guardarCaptura: () => Promise.resolve(),
    enlaceCaptura: () => Promise.resolve("https://firmado"),
    crearDocumento: () => Promise.resolve(DOC),
    repetido: () => Promise.resolve(null),
    guardarAvance: () => Promise.resolve(true),
    sustentos: () => Promise.resolve([]),
    guardarSustento: () => Promise.resolve(),
    quitarSustento: () => Promise.resolve(),
    textoPagina: (c, id, n) => Promise.resolve(propio(c, id) && n === 2 ? "texto de la página" : null),
    textoCompleto: (c, id) => Promise.resolve(propio(c, id) ? ["uno", "dos"] : null),
    perfil: () => Promise.resolve(null),
    guardarPerfil: () => Promise.resolve(),
    vigencias: () => Promise.resolve([]),
    baseLegal: () => Promise.resolve([]),
    normasFaltantes: () => Promise.resolve([]),
    enlaceArchivo: (ruta) => Promise.resolve(`https://firmado.example/${ruta}`),
    alertas: () => Promise.resolve({ filas: [], total: 0 }),
    alerta: () => Promise.resolve(null),
    normas: () => Promise.resolve({ filas: [], total: 0 }),
    ...cambios,
  };
}

const LLAVE = { id: "llave-1", clave_publica: "AAAA", contador: 0, transportes: [], nombre: "PC" };
const admin = (cambios: Partial<DatosAdmin> = {}, resolver = () => Promise.resolve({ ok: true, mensaje: "Listo", concepto: "basico", chatId: "200", fechaFin: "2026-02-04", avisado: true })) => ({
  datos: {
    llaves: () => Promise.resolve([LLAVE]),
    guardarLlave: () => Promise.resolve(),
    usarLlave: () => Promise.resolve(),
    quitarLlave: () => Promise.resolve(),
    guardarReto: () => Promise.resolve(),
    tomarReto: () => Promise.resolve(null),
    situaciones: () => Promise.resolve({ activo: 1 }),
    usuarios: () => Promise.resolve({ filas: [{ telegram_chat_id: "200", nombre: "Luis", situacion: "activo" }], total: 1 }),
    ficha: (c: string) => Promise.resolve(c === "200" ? { telegram_chat_id: "200", nombre: "Luis", situacion: "activo" } : null),
    pagosDeTodos: () => Promise.resolve({ filas: [], total: 0 }),
    totalesPagos: () => Promise.resolve({}),
    cobradoDesde: () => Promise.resolve(29),
    registro: () => Promise.resolve([]),
    anotar: () => Promise.resolve(),
    ...cambios,
  } as DatosAdmin,
  resolverPago: resolver,
  guardarPlan: () => Promise.resolve({ ok: true, mensaje: "Listo" }),
  quitarPlan: () => Promise.resolve({ ok: true, mensaje: "Listo" }),
});

const dep = (cambios: Partial<Dependencias> = {}): Dependencias => ({
  secretoSesion: SECRETO, clienteGoogle: "777", origenes: [ORIGEN], datos: datos(), admin: admin(), hoy: () => "2026-01-05", soloCuentas: null, administradores: [],
  yape: { numero: "900000000", titular: "Titular" }, avisarAdministradores: () => Promise.resolve(), avisarPersona: () => Promise.resolve(), ...cambios,
});

async function pedir(ruta: string, chat: string | null, d = dep(), init: RequestInit = {}) {
  const headers = new Headers({ Origin: ORIGEN });
  if (chat) headers.set("Authorization", `Bearer ${await crearSesion(chat, SECRETO)}`);
  const r = await atender(new Request(BASE + ruta, { headers, ...init }), d);
  return { estado: r.status, cuerpo: await r.json().catch(() => null), r };
}

Deno.test("sin sesión, con sesión alterada o de otra clave no se entrega nada", async () => {
  assert.equal((await pedir("/documentos", null)).estado, 401);
  const buena = await crearSesion("100", SECRETO);
  assert.equal((await leerSesion(`Bearer ${buena}`, SECRETO))?.sujeto, "100");
  assert.equal(await leerSesion(`Bearer ${buena.slice(0, -4)}AAAA`, SECRETO), null);
  assert.equal(await leerSesion(`Bearer ${await crearSesion("100", "z".repeat(40))}`, SECRETO), null);
});

Deno.test("una sesión vencida no sirve", async () => {
  const vencida = await new SignJWT({}).setProtectedHeader({ alg: "HS256" }).setSubject("100").setIssuer("regalert-web")
    .setExpirationTime(Math.floor(Date.now() / 1000) - 5).sign(new TextEncoder().encode(SECRETO));
  assert.equal(await leerSesion(`Bearer ${vencida}`, SECRETO), null);
});

Deno.test("nadie ve el documento, la página ni el archivo de otra persona", async () => {
  for (const sub of ["", "/paginas/2", "/archivo", "/informe"]) {
    assert.equal((await pedir(`/documentos/${DOC}${sub}`, "100")).estado, 200, sub);
    assert.equal((await pedir(`/documentos/${DOC}${sub}`, "200")).estado, 404, sub);
  }
  assert.deepEqual((await pedir("/documentos", "200")).cuerpo, { documentos: [] });
});

Deno.test("una cuenta dada de baja pierde el acceso aunque su sesión siga vigente", async () => {
  assert.equal((await pedir("/documentos", "300")).estado, 401);
});

Deno.test("el detalle no filtra rutas, costos ni errores internos", async () => {
  const { cuerpo } = await pedir(`/documentos/${DOC}`, "100");
  const texto = JSON.stringify(cuerpo);
  for (const interno of ["100/a.pdf", "100/informe.pdf", "costo_usd", "detalle interno", "storage_path"]) {
    assert.ok(!texto.includes(interno), interno);
  }
  assert.equal(cuerpo.observaciones[0].descripcion, "con cita", "primero las respaldadas por la norma");
  assert.equal(cuerpo.sin_revisar, 1);
  assert.equal(cuerpo.informe, true);
});

Deno.test("las observaciones solo se muestran cuando la revisión terminó", () => {
  assert.deepEqual(vistaDetalle({ ...FILA, estado: "confirmado_ia" }).observaciones, []);
});

Deno.test("otros sitios no pueden usar la API", async () => {
  const r = await atender(new Request(`${BASE}/documentos`, { headers: { Origin: "https://otro.example" } }), dep());
  assert.equal(r.status, 403);
  assert.equal(r.headers.get("Access-Control-Allow-Origin"), null);
  const previo = await atender(new Request(BASE, { method: "OPTIONS", headers: { Origin: ORIGEN } }), dep());
  assert.equal(previo.status, 204);
  assert.equal(previo.headers.get("Access-Control-Allow-Origin"), ORIGEN);
});

Deno.test("el estado de una observación se guarda por su posición y solo en el documento propio", async () => {
  const guardados: unknown[] = [];
  const marcar = (chat: string, observacion: unknown, estado: unknown, fila = {}) =>
    pedir(`/documentos/${DOC}/avance`, chat, dep({
      datos: datos({
        documento: (c, id) =>
          Promise.resolve(c === "100" && id === DOC ? { ...FILA, avance: { lev: ["A-01"], web: { 0: "no_aplica" } }, ...fila } : null),
        guardarAvance: (c, id, avance) => (guardados.push([c, id, avance]), Promise.resolve(true)),
      }),
    }), { method: "POST", body: JSON.stringify({ observacion, estado }) });

  assert.equal((await marcar("100", 1, "levantada")).estado, 200);
  assert.deepEqual(guardados.pop(), [
    "100", DOC, { lev: ["A-01"], web: { 0: "no_aplica", 1: "levantada" }, textos: {}, resumen: { total: 1, levantadas: 1 } },
  ]);
  assert.equal((await marcar("100", 0, "pendiente")).estado, 200);
  assert.deepEqual(guardados.pop(), ["100", DOC, { lev: ["A-01"], web: {}, textos: {}, resumen: { total: 1, levantadas: 0 } }]);

  assert.equal((await marcar("200", 1, "levantada")).estado, 404);
  assert.equal((await marcar("100", 1, "levantada", { estado: "confirmado_ia" })).estado, 404);
  for (const [i, estado] of [[2, "levantada"], [-1, "levantada"], ["1", "levantada"], ["__proto__", "levantada"], [1, "otro"]]) {
    assert.ok([400, 404].includes((await marcar("100", i, estado)).estado), `${i} ${estado}`);
  }
  assert.deepEqual(guardados, []);

  const vista = vistaDetalle({ ...FILA, avance: { web: { 1: "levantada" } } }).observaciones;
  assert.deepEqual(vista.map((o) => [o.i, o.estado]), [[1, "levantada"], [0, "pendiente"]]);
});

Deno.test("un POES se sube desde la web con los mismos límites que en el bot", async () => {
  const creados: unknown[] = [];
  const subir = (body: BodyInit, documentos: string[] = [], administradores: string[] = []) =>
    pedir("/documentos?nombre=manual%20bot%C3%ADca.pdf", "100", dep({
      administradores,
      datos: datos({
        documentos: () => Promise.resolve(documentos.map((created_at) => ({ created_at }))),
        crearDocumento: (c, nombre, pdf) => (creados.push([c, nombre, pdf.length]), Promise.resolve(DOC)),
      }),
    }), { method: "POST", body });
  const pdf = new TextEncoder().encode("%PDF-1.7");
  assert.deepEqual((await subir(pdf)).cuerpo, { id: DOC, repetido: false });
  assert.deepEqual(creados.pop(), ["100", "manual botíca.pdf", 8]);

  assert.equal((await subir(new Uint8Array([0xff, 0xd8, 0xff]))).estado, 415);
  assert.equal((await subir(new Uint8Array(15 * 1024 * 1024 + 1))).estado, 413);
  const hoy = new Date().toISOString();
  assert.equal((await subir(pdf, [hoy, hoy, hoy])).estado, 409);
  assert.deepEqual(creados, []);
  assert.equal((await subir(pdf, [hoy, hoy, "2020-01-01T00:00:00Z"])).estado, 200);
  assert.equal((await subir(pdf, [hoy, hoy, hoy], ["100"])).estado, 200, "el administrador no tiene tope");
});

Deno.test("un PDF repetido abre el que ya existe, sin crear ni gastar cupo", async () => {
  const pdf = new TextEncoder().encode("%PDF-1.7");
  const buscadas: unknown[] = [];
  const hoy = new Date().toISOString();
  const { cuerpo } = await pedir("/documentos?nombre=otro.pdf", "100", dep({
    datos: datos({
      documentos: () => Promise.resolve([hoy, hoy, hoy].map((created_at) => ({ created_at }))),
      repetido: (c, h) => (buscadas.push([c, h]), Promise.resolve({ id: DOC })),
      crearDocumento: () => Promise.reject(new Error("no debe crear")),
    }),
  }), { method: "POST", body: pdf });
  assert.deepEqual(cuerpo, { id: DOC, repetido: true });
  assert.deepEqual(buscadas, [["100", await huellaArchivo(pdf)]]);
  assert.equal(await huellaArchivo(new TextEncoder().encode("abc")), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
});

Deno.test("un pago se reporta desde la web una sola vez, con el monto cotizado", async () => {
  const creados: unknown[] = [];
  const avisos: string[] = [];
  const pagar = (operacion: unknown, { chat = "100", fila = {}, pagos = [] as Record<string, unknown>[], usado = false } = {}) =>
    pedir(`/documentos/${DOC}/pago`, chat, dep({
      datos: datos({
        documento: (c, id) =>
          Promise.resolve(c === "100" && id === DOC ? { ...FILA, file_name: "a<b.pdf", estado: "cotizado", procedimientos_meta: [{}], ...fila } : null),
        pagos: () => Promise.resolve(pagos),
        crearPago: (...x) => (creados.push(x), Promise.resolve(usado ? null : "pago-1")),
      }),
      avisarAdministradores: (texto, teclado) => (avisos.push(texto + JSON.stringify(teclado ?? "")), Promise.resolve()),
    }), { method: "POST", body: JSON.stringify({ operacion, monto: 1 }) });

  assert.equal((await pagar("000 123-456")).estado, 200);
  assert.deepEqual(creados.pop(), ["100", `poes:${DOC}`, 18, "000123456"]);
  assert.match(avisos[0], /a&lt;b\.pdf.*S\/18\.00/);
  assert.match(avisos[0], /pago:confirmar:pago-1/);

  for (const malo of ["", "12", "abc", null]) assert.equal((await pagar(malo)).estado, 400);
  assert.equal((await pagar("123456", { chat: "200" })).estado, 404);
  assert.equal((await pagar("123456", { fila: { estado: "revisado" } })).estado, 409);
  assert.equal((await pagar("123456", { fila: { procedimientos_meta: [] } })).estado, 409);
  assert.equal((await pagar("123456", { pagos: [{ nivel: `poes:${DOC}`, estado: "pendiente" }] })).estado, 409);
  assert.deepEqual(creados, []);
  assert.equal((await pagar("123456", { usado: true })).estado, 409);
  assert.match(avisos[1], /repetido/);
});

Deno.test("el número de Yape solo se ve cuando hay algo que pagar", async () => {
  const ver = async (fila: Record<string, unknown>, pagos: Record<string, unknown>[] = []) =>
    (await pedir(`/documentos/${DOC}`, "100", dep({
      datos: datos({ documento: () => Promise.resolve({ ...FILA, ...fila }), pagos: () => Promise.resolve(pagos) }),
    }))).cuerpo;
  const listo = { estado: "cotizado", procedimientos_meta: [{}] };
  const pago = (estado: string) => ({ nivel: `poes:${DOC}`, estado });
  assert.equal((await ver(listo)).yape.numero, "900000000");
  assert.equal((await ver({})).yape, null);
  assert.equal((await ver({ ...listo, procedimientos_meta: [] })).yape, null);
  assert.equal((await ver(listo, [pago("pendiente")])).yape, null);
  const rechazado = await ver(listo, [pago("rechazado")]);
  assert.deepEqual([rechazado.pago_rechazado, rechazado.yape.numero], [true, "900000000"]);
});

Deno.test("el manual corregido se enlaza solo con una revisión propia", async () => {
  const enlazado = async (chat: string, corrige: string, fila = {}) => {
    let anterior: unknown;
    await pedir(`/documentos?corrige=${corrige}`, chat, dep({
      datos: datos({
        documento: (c, id) => Promise.resolve(c === "100" && id === DOC ? { ...FILA, ...fila } : null),
        crearDocumento: (...x) => (anterior = x[4], Promise.resolve(DOC)),
      }),
    }), { method: "POST", body: "%PDF-1.7" });
    return anterior;
  };
  assert.equal(await enlazado("100", DOC), DOC);
  assert.equal(await enlazado("200", DOC), null);
  assert.equal(await enlazado("100", "x"), null);
  assert.equal(await enlazado("100", DOC, { estado: "cotizado" }), null);
});

Deno.test("solo evita repetir un análisis que sirve, y prefiere el más avanzado", () => {
  const leido = [{}];
  assert.equal(elegirRepetido([]), null);
  for (const estado of ["error", "cancelado"]) assert.equal(elegirRepetido([{ estado, procedimientos_meta: leido }]), null);
  for (const estado of ["cotizado", "revisado"]) assert.equal(elegirRepetido([{ estado, procedimientos_meta: [] }]), null);
  assert.equal(elegirRepetido([{ estado: "pendiente_analisis", procedimientos_meta: null }])?.estado, "pendiente_analisis");
  const filas = ["cotizado", "revisado", "confirmado_ia"].map((estado) => ({ estado, procedimientos_meta: leido }));
  assert.equal(elegirRepetido(filas)?.estado, "revisado");
});

Deno.test("una versión nueva dice qué se resolvió, qué sigue y qué es nuevo", async () => {
  const h = (numero: number, descripcion: string) => ({ numero, norma_ref: "N", tipo: "falta", severidad: "alta", descripcion, cita: "c" });
  const anterior = {
    ...FILA, id: "22222222-2222-4222-8222-222222222222", file_name: "v1.pdf",
    reporte_ia: { hallazgos: [h(1, "uno"), h(2, "dos"), h(3, "tres")] }, avance: { web: { 1: "levantada" } },
  };
  const nueva = { ...FILA, anterior_id: anterior.id, reporte_ia: { hallazgos: [h(4, "cuatro"), h(2, "dos"), h(3, "tres")] } };
  const ver = async (fila: Record<string, unknown>) =>
    (await pedir(`/documentos/${DOC}`, "100", dep({
      datos: datos({ documento: (c, id) => Promise.resolve(c !== "100" ? null : id === DOC ? fila : anterior) }),
    }))).cuerpo;
  const v = await ver(nueva);
  assert.deepEqual(v.resueltas, ["uno"]);
  assert.deepEqual(v.observaciones.map((o: Record<string, unknown>) => [o.i, o.comparacion]), [[0, "nueva"], [1, "reaparece"], [2, "sigue"]]);
  assert.deepEqual([v.anterior.nombre, v.anterior.total, v.anterior.pendientes], ["v1.pdf", 3, 2]);

  const igual = await ver({ ...FILA, estado: "cancelado", igual_a: anterior.id });
  assert.deepEqual([igual.estado_texto, igual.anterior.pendientes, igual.resueltas], ["Repetido", 2, null]);
});

Deno.test("dos equipos a la vez no se borran el avance", async () => {
  let avance: Record<string, unknown> = {};
  let version = 0;
  let cruce = true;
  const d = dep({
    datos: datos({
      documento: () => Promise.resolve({ ...FILA, avance, avance_en: version ? String(version) : null }),
      guardarAvance: (_c, _id, nuevo, previo) => {
        if (cruce) { // otro equipo guarda entre la lectura y la escritura
          cruce = false;
          avance = { web: { 0: "no_aplica" } };
          version++;
        }
        if (previo !== (version ? String(version) : null)) return Promise.resolve(false);
        avance = nuevo;
        version++;
        return Promise.resolve(true);
      },
    }),
  });
  const cambio = { method: "POST", body: JSON.stringify({ observacion: 1, estado: "levantada" }) };
  assert.equal((await pedir(`/documentos/${DOC}/avance`, "100", d, cambio)).estado, 200);
  assert.deepEqual(avance.web, { 0: "no_aplica", 1: "levantada" });
  const siempre = dep({ datos: datos({ guardarAvance: () => Promise.resolve(false) }) });
  assert.equal((await pedir(`/documentos/${DOC}/avance`, "100", siempre, cambio)).estado, 409);
});

Deno.test("el sustento se guarda solo en una observación propia y según su contenido real", async () => {
  // Base en memoria: 100 es dueña de DOC y 200 no tiene documentos.
  let filas: Record<string, unknown>[] = [];
  const d = dep({
    datos: datos({
      sustentos: (c) => Promise.resolve(filas.filter((f) => f.chat_id === c)),
      guardarSustento: (f) => (filas.push(f), Promise.resolve()),
      quitarSustento: (c, f) => (filas = filas.filter((x) => !(x.chat_id === c && x.id === f.id)), Promise.resolve()),
    }),
  });
  const pdf = new TextEncoder().encode("%PDF-1.7 prueba");
  const foto = new Uint8Array([0xff, 0xd8, 0xff, 0xe0, 1]);
  const base = `/documentos/${DOC}/sustentos`;
  const subir = (chat: string, consulta: string, body: BodyInit) => pedir(`${base}?${consulta}`, chat, d, { method: "POST", body });

  const { estado, cuerpo } = await subir("100", "observacion=1&nombre=../../acta%20firmada.pdf", pdf);
  assert.equal(estado, 200);
  assert.deepEqual([cuerpo.observacion, cuerpo.nombre, cuerpo.foto], [1, ".. .. acta firmada.pdf", false]);
  assert.equal(filas[0].ruta, `100/${DOC}/${cuerpo.id}.pdf`);
  assert.ok(!JSON.stringify(cuerpo).includes("ruta"));
  assert.equal((await subir("100", "observacion=1", foto)).cuerpo.foto, true);

  assert.equal((await subir("200", "observacion=1", pdf)).estado, 404);
  for (const o of ["", "9", "-1", "1e0", "__proto__"]) assert.equal((await subir("100", `observacion=${o}`, pdf)).estado, 404, o);
  assert.equal((await subir("100", "observacion=1&nombre=a.pdf", "<script>alert(1)</script>")).estado, 415);
  assert.equal((await subir("100", "observacion=1", new Uint8Array(10 * 1024 * 1024 + 1))).estado, 413);

  assert.equal((await pedir(`/documentos/${DOC}`, "100", d)).cuerpo.sustentos.length, 2);
  assert.match((await pedir(`${base}/${cuerpo.id}`, "100", d)).cuerpo.enlace, /^https:/);
  for (const method of ["GET", "DELETE"]) assert.equal((await pedir(`${base}/${cuerpo.id}`, "200", d, { method })).estado, 404, method);

  for (let n = 0; n < 3; n++) assert.equal((await subir("100", "observacion=1", pdf)).estado, 200);
  assert.equal((await subir("100", "observacion=1", pdf)).estado, 409, "cinco por observación");
  assert.equal((await pedir(`${base}/${cuerpo.id}`, "100", d, { method: "DELETE" })).estado, 200);
  assert.equal((await subir("100", "observacion=1", pdf)).estado, 200);
  filas[0].bytes = 50 * 1024 * 1024;
  assert.equal((await subir("100", "observacion=0", pdf)).estado, 409, "espacio de la cuenta");
});

Deno.test("solo se ofrece pagar una revisión posible y que no esté pagada", async () => {
  const ver = async (fila: Record<string, unknown>, pagos: Record<string, unknown>[] = []) =>
    (await pedir(`/documentos/${DOC}`, "100", dep({
      datos: datos({
        documento: () => Promise.resolve({ ...FILA, estado: "cotizado", ...fila }),
        pagos: () => Promise.resolve(pagos),
      }),
    }))).cuerpo;
  const listo = await ver({ procedimientos_meta: [{}] });
  assert.deepEqual([listo.revisable, listo.pago_en_verificacion, listo.precio], [true, false, 18]);
  assert.equal((await ver({ procedimientos_meta: [] })).revisable, false);
  assert.equal((await ver({}, [{ nivel: `poes:${DOC}`, estado: "pendiente" }])).pago_en_verificacion, true);
  assert.equal((await ver({}, [{ nivel: `poes:${DOC}`, estado: "rechazado" }])).pago_en_verificacion, false);
});

Deno.test("fuera del avance no acepta cambios", async () => {
  for (const method of ["POST", "PUT", "DELETE"]) {
    assert.equal((await pedir("/cuenta", "100", dep(), { method, headers: { Origin: ORIGEN } })).estado, 405);
  }
});

Deno.test("sin configurar o con un secreto corto, no atiende", async () => {
  assert.equal((await pedir("/cuenta", "100", dep({ secretoSesion: "corto" }))).estado, 503);
  assert.equal((await pedir("/cuenta", "100", dep({ secretoSesion: "" }))).estado, 503);
});

Deno.test("la cuenta muestra el plan solo mientras está vigente", async () => {
  assert.equal((await pedir("/cuenta", "100")).cuerpo.plan, "Básico");
  assert.equal((await pedir("/cuenta", "100", dep({ hoy: () => "2026-02-01" }))).cuerpo.plan, null);
});

Deno.test("cada pago dice qué se compró", async () => {
  const { cuerpo } = await pedir("/cuenta", "100");
  assert.deepEqual(
    cuerpo.pagos.map((p: { concepto: string }) => p.concepto),
    ["Revisión de POES", "Recarga de 50 consultas", "Plan Básico"],
  );
});

Deno.test("un fallo de la base no expone el detalle", async () => {
  const roto = dep({ datos: datos({ documentos: () => Promise.reject(new Error("clave secreta")) }) });
  const { estado, cuerpo } = await pedir("/documentos", "100", roto);
  assert.equal(estado, 500);
  assert.ok(!JSON.stringify(cuerpo).includes("clave secreta"));
});

const ENTRAR = (cuerpo: unknown): RequestInit => ({
  method: "POST", headers: { Origin: ORIGEN }, body: JSON.stringify(cuerpo),
});
const CODIGO = "ABCD2345";

/** Base con códigos y vínculos de verdad en memoria; cada código sirve una vez. */
async function conCodigos(duenos: Record<string, string>, cambios: Partial<Dependencias> = {}) {
  const codigos = new Map<string, string>();
  for (const [codigo, chat] of Object.entries(duenos)) codigos.set(await huellaCodigoWeb(codigo), chat);
  const google = new Map<string, string>();
  const d = dep({
    verificarGoogle: (token) => Promise.resolve(token === "malo" ? null : token),
    datos: datos({
      usarCodigo: (huella) => {
        const chat = codigos.get(huella) ?? null;
        codigos.delete(huella);
        return Promise.resolve(chat);
      },
      chatDeGoogle: (id) => Promise.resolve(google.get(id) ?? null),
      vincularGoogle: (id, chat) => (google.set(id, chat), Promise.resolve()),
      quitarGoogle: (chat) => {
        for (const [id, c] of google) if (c === chat) google.delete(id);
        return Promise.resolve();
      },
    }),
    ...cambios,
  });
  return { d, google };
}

Deno.test("el código del bot abre una sesión y sirve una sola vez", async () => {
  const { d } = await conCodigos({ [CODIGO]: "100" });
  const { estado, cuerpo } = await pedir("/sesion", null, d, ENTRAR({ codigo: "abcd-2345 " }));
  assert.equal(estado, 200);
  assert.equal((await leerSesion(`Bearer ${cuerpo.token}`, SECRETO))?.sujeto, "100");
  assert.equal((await pedir("/sesion", null, d, ENTRAR({ codigo: CODIGO }))).estado, 403);
});

Deno.test("un código falso, incompleto o de una cuenta de baja no entra", async () => {
  const { d } = await conCodigos({ [CODIGO]: "999" });
  for (const codigo of ["ZZZZ9999", "ABCD", "", null, 12345678, CODIGO]) {
    assert.equal((await pedir("/sesion", null, d, ENTRAR({ codigo }))).estado, 403, String(codigo));
  }
  assert.equal((await pedir("/sesion", null, d, { ...ENTRAR({}), body: "no es json" })).estado, 400);
});

Deno.test("los códigos son impredecibles, legibles y se aceptan como los escriba la persona", () => {
  const varios = Array.from({ length: 500 }, generarCodigoWeb);
  assert.equal(new Set(varios).size, 500);
  for (const codigo of varios) {
    assert.match(codigo, /^[A-HJKMNP-Z2-9]{8}$/);
    assert.equal(normalizarCodigoWeb(` ${mostrarCodigoWeb(codigo).toLowerCase()} `), codigo);
  }
  assert.equal(normalizarCodigoWeb("ABCD-234O"), null);
});

Deno.test("Google entra solo después de vincularse con un código del bot", async () => {
  const { d, google } = await conCodigos({ [CODIGO]: "100" });
  const conGoogle = () => pedir("/google", null, d, ENTRAR({ id_token: "g-1", nonce: "n" }));
  const primera = await conGoogle();
  assert.deepEqual(Object.keys(primera.cuerpo), ["vinculo"]);
  assert.equal(await leerSesion(`Bearer ${primera.cuerpo.vinculo}`, SECRETO), null, "el vínculo no es una sesión");

  assert.equal((await pedir("/sesion", null, d, ENTRAR({ codigo: CODIGO, vinculo: primera.cuerpo.vinculo }))).estado, 200);
  assert.equal(google.get("g-1"), "100");
  assert.equal((await leerSesion(`Bearer ${(await conGoogle()).cuerpo.token}`, SECRETO))?.sujeto, "100");

  assert.equal((await pedir("/google", null, d, { method: "DELETE", headers: { Origin: ORIGEN } })).estado, 401);
  const headers = { Origin: ORIGEN, Authorization: `Bearer ${await crearSesion("100", SECRETO)}` };
  assert.equal((await pedir("/google", null, d, { method: "DELETE", headers })).estado, 200);
  assert.equal(google.size, 0);
});

Deno.test("un vínculo alterado no gasta el código, y Google apagado o rechazado no entra", async () => {
  const { d } = await conCodigos({ [CODIGO]: "100" });
  const ajeno = await crearVinculo("g-1", "z".repeat(40));
  assert.equal((await pedir("/sesion", null, d, ENTRAR({ codigo: CODIGO, vinculo: ajeno }))).estado, 400);
  assert.equal((await pedir("/sesion", null, d, ENTRAR({ codigo: CODIGO }))).estado, 200);
  assert.equal((await pedir("/google", null, d, ENTRAR({ id_token: "malo", nonce: "n" }))).estado, 403);
  assert.equal((await pedir("/google", null, { ...d, clienteGoogle: "" }, ENTRAR({ id_token: "g-1" }))).estado, 404);
});

Deno.test("durante la prueba solo entran las cuentas indicadas, y sin lista no entra nadie", async () => {
  const { d, google } = await conCodigos({ [CODIGO]: "200" }, { soloCuentas: ["100"] });
  google.set("g-2", "200");
  assert.equal((await pedir("/sesion", null, d, ENTRAR({ codigo: CODIGO }))).estado, 403);
  assert.equal((await pedir("/google", null, d, ENTRAR({ id_token: "g-2", nonce: "n" }))).estado, 403);
  assert.equal((await pedir("/documentos", "200", d)).estado, 401);
  assert.equal((await pedir("/documentos", "100", d)).estado, 200);
  assert.equal((await pedir("/documentos", "100", dep({ soloCuentas: [] }))).estado, 401);
});

Deno.test("la clave de sesión depende de la clave de servicio y no la revela", async () => {
  const clave = await derivarSecretoSesion("secreto-a");
  assert.equal(clave.length, 64);
  assert.notEqual(clave, await derivarSecretoSesion("secreto-b"));
  assert.ok(!clave.includes("secreto-a"));
  assert.equal(await derivarSecretoSesion(""), "");
});

Deno.test("la firma de Google se comprueba de verdad", async () => {
  const [buena, ajena] = await Promise.all([generateKeyPair("RS256"), generateKeyPair("RS256")]);
  const claves = createLocalJWKSet({ keys: [{ ...(await exportJWK(buena.publicKey)), kid: "k", alg: "RS256" }] });
  const firmar = (c: { aud?: string; iss?: string; nonce?: string; ajena?: boolean; iat?: number } = {}) => {
    const iat = c.iat ?? Math.floor(Date.now() / 1000);
    return new SignJWT({ nonce: "nonce" in c ? c.nonce : "n" }).setProtectedHeader({ alg: "RS256", kid: "k" })
      .setSubject("g-1").setIssuer(c.iss ?? "https://accounts.google.com").setAudience(c.aud ?? "777")
      .setIssuedAt(iat).setExpirationTime(iat + 3600).sign(c.ajena ? ajena.privateKey : buena.privateKey);
  };
  assert.equal(await idDeGoogle(await firmar(), "777", "n", claves), "g-1");
  const malos = [
    { ajena: true }, { aud: "888" }, { iss: "https://otro.example" }, { nonce: "otro" }, { nonce: undefined },
    { iat: Math.floor(Date.now() / 1000) - 1800 },
  ];
  for (const malo of malos) {
    assert.equal(await idDeGoogle(await firmar(malo), "777", "n", claves), null, JSON.stringify(malo));
  }
  assert.equal(await idDeGoogle(await firmar({ nonce: "" }), "777", "", claves), null, "nonce vacío");
});

Deno.test("la búsqueda no puede alterar el filtro y los enlaces raros se descartan", () => {
  assert.equal(limpiarBusqueda('a",id.in.(1)%*\\ b'), "a id.in. 1 b");
  assert.equal(limpiarBusqueda("DS 014-2011/SA N°"), "DS 014-2011/SA N°");
  assert.equal(urlSegura("javascript:alert(1)"), null);
  assert.equal(urlSegura("https://www.digemid.minsa.gob.pe/a.pdf"), "https://www.digemid.minsa.gob.pe/a.pdf");
});

Deno.test("el asunto de la alerta sale del texto oficial y define su tipo", () => {
  const pagina = (asunto: string) =>
    `1En base al Artículo 2...\nMINISTERIO DE SALUD\nALERTA DIGEMID N° 143 - 2026 \n \n${asunto} \n \nLa Dirección General de Medicamentos`;
  const tipo = (asunto: string) =>
    vistaAlerta({ title: "ALERTA N°1", digemid_documento_paginas: [{ text_content: pagina(asunto) }] }).tipo;
  assert.equal(asuntoAlerta(pagina("RETIRO DEL MERCADO DE UN \nLOTE")), "Retiro del mercado de un lote");
  assert.equal(asuntoAlerta(pagina("FALSIFICACIÓN DE CHAO NF 500mg")), "FALSIFICACIÓN DE CHAO NF 500mg");
  assert.equal(asuntoAlerta(pagina("MEDICAMENTOS COMUNICADOS A LA OMS")), "Medicamentos comunicados a la OMS");
  assert.equal(tipo("RETIRO DEL MERCADO DE UN LOTE"), "retiro");
  assert.equal(tipo("RIESGOS DEL USO DE PRODUCTOS FALSIFICADOS"), "seguridad");
  assert.equal(tipo("COMERCIALIZACIÓN ILEGAL DE PRODUCTO SIN REGISTRO SANITARIO"), "sin_registro");
  assert.equal(vistaAlerta({ title: "ALERTA N°1", digemid_documento_paginas: [] }).titulo, "ALERTA N°1");
});

Deno.test("la web ofrece los mismos planes, precios y límites que el bot", async () => {
  const bot = await Deno.readTextFile(new URL("../telegram-bot/index.ts", import.meta.url));
  const pagados = Object.keys(NIVEL_LIMITES_DIARIOS).filter((nivel) => nivel !== "gratis");
  assert.deepEqual(PLANES.map((plan) => plan.clave).sort(), pagados.sort());
  for (const plan of PLANES) {
    const limite = NIVEL_LIMITES_DIARIOS[plan.clave];
    assert.equal(plan.porDia, limite, plan.clave);
    assert.equal(
      plan.incluye[0],
      limite === null
        ? `Hasta ${VENTANA_CONSULTAS} consultas con IA cada ${VENTANA_HORAS} horas y ${SEMANA_CONSULTAS} por semana`
        : `${limite} consultas con IA al día`,
    );
    assert.ok(bot.includes(`${plan.nombre} (S/${plan.precio})`), `El precio de ${plan.nombre} no coincide con el bot`);
  }
  assert.deepEqual(RECARGA, { consultas: RECARGA_CONSULTAS, precio: RECARGA_PRECIO });
});

Deno.test("el texto corregido se guarda, y en bloque solo entran los propuestos completos", async () => {
  let avance: Record<string, Record<string, unknown>> = {};
  const hallazgos = [
    { descripcion: "uno", cita: "x", texto_sugerido: "Texto completo." },
    { descripcion: "dos", cita: "x", texto_sugerido: "Texto que quedó…" },
    { descripcion: "tres", cita: "x" },
  ];
  const marcar = async (cuerpo: unknown) =>
    await pedir(`/documentos/${DOC}/avance`, "100", dep({
      datos: datos({
        documento: () => Promise.resolve({ ...FILA, reporte_ia: { hallazgos }, avance }),
        guardarAvance: (_c, _i, nuevo) => (avance = nuevo, Promise.resolve(true)),
      }),
    }), { method: "POST", body: JSON.stringify(cuerpo) });

  assert.equal((await marcar({ observacion: 1, estado: "levantada", texto: " Escrito por mí. " })).estado, 200);
  assert.deepEqual([avance.web, avance.textos, avance.resumen], [{ 1: "levantada" }, { 1: "Escrito por mí." }, { total: 3, levantadas: 1 }]);
  const { cuerpo } = await marcar({ observaciones: [0, 1, 2], estado: "por_confirmar", propuestos: true });
  assert.deepEqual(cuerpo.cambios, [{ observacion: 0, estado: "por_confirmar", texto: "Texto completo." }]);
  assert.deepEqual(avance.textos, { 0: "Texto completo.", 1: "Escrito por mí." });
  await marcar({ observaciones: [0, 1], estado: "no_aplica" });
  assert.deepEqual([avance.web, avance.textos], [{ 0: "no_aplica", 1: "no_aplica" }, {}]);
  for (const malo of [{ observaciones: [0, 1], estado: "levantada", texto: "a" }, { observacion: 0, estado: "levantada", texto: "" },
    { observaciones: [], estado: "levantada" }, { observacion: 0, estado: "levantada", texto: "a".repeat(4001) }]) {
    assert.equal((await marcar(malo)).estado, 400);
  }
  assert.equal((await marcar({ observaciones: [0, 9], estado: "levantada" })).estado, 404);
});

Deno.test("la observación avisa si la norma es de otros establecimientos y dónde termina su procedimiento", () => {
  const h = { descripcion: "x", numero: 2, pagina_inicio: 4, norma_ref: "DS-21-2018", texto_sugerido: "corta…" };
  const [o] = vistaDetalle(
    { ...FILA, reporte_ia: { hallazgos: [h] }, reporte_mecanico: { procedimientos: [{ numero: 2, pagina_inicio: 4, paginas_fisicas: 3 }] } },
    null, [{ document_key: "DS-21-2018", estado_vigencia: "modificada", source_url: "javascript:1", pdf_url: "https://x.pe/a.pdf" }],
  ).observaciones;
  assert.deepEqual(
    [o.norma, o.norma_estado, o.norma_enlace, o.norma_ajena, o.pagina_fin, o.texto_cortado],
    ["DS 21-2018", "modificada", "https://x.pe/a.pdf", "laboratorios que fabrican productos", 6, true],
  );
});

Deno.test("el texto completo del manual solo lo recibe su cuenta", async () => {
  assert.deepEqual((await pedir(`/documentos/${DOC}/texto`, "100")).cuerpo, { paginas: ["uno", "dos"] });
  assert.equal((await pedir(`/documentos/${DOC}/texto`, "200")).estado, 404);
});

Deno.test("los datos del establecimiento se validan y se guardan en la cuenta de la sesión", async () => {
  const guardados: unknown[] = [];
  const guardar = (cuerpo: unknown) =>
    pedir("/cuenta/perfil", "100", dep({ datos: datos({ guardarPerfil: (c, p) => (guardados.push([c, p]), Promise.resolve()) }) }), {
      method: "POST", body: JSON.stringify(cuerpo),
    });
  assert.equal(rucValido("20100070970"), true);
  assert.equal(rucValido("20100070971"), false);
  assert.equal((await guardar({ botica: "  Botica\n Sol ", ruc: "20100070970", telegram_chat_id: "200" })).estado, 200);
  assert.deepEqual(guardados.pop(), [
    "100", { botica: "Botica Sol", ruc: "20100070970", direccion: null, distrito: null, director_tecnico: null, colegiatura: null },
  ]);
  for (const malo of [{ ruc: "123" }, { botica: "a".repeat(121) }, { colegiatura: "abc" }]) assert.equal((await guardar(malo)).estado, 400);
  assert.deepEqual(guardados, []);
});

Deno.test("a una microempresa no se le pide el 30 % de genéricos, y lo que marcó no se toca", async () => {
  const h = (norma_ref: string, articulo: string | null, descripcion: string) => ({ norma_ref, articulo, descripcion, severidad: "media", cita: "x" });
  const reporte = {
    hallazgos: [
      h("DS-20-2024", "Art. 32-A del DS 014-2011-SA", "No establece la disponibilidad mínima del 30 % de genéricos en DCI."),
      h("LEY-32033", null, "Falta el 30% de su oferta en genéricos."),
      h("DS-20-2024", "Art. 49 del DS 014-2011-SA", "No exige ofrecer alternativas de genéricos en DCI."),
      h("DS-20-2024", "Art. 32-A", "Falta ofrecer genéricos y mantener el 30 %."),
      h("DS-20-2024", "Art. 32-A", "No establece el 30 % de genéricos."),
      h("RM-554-2022", null, "Humedad menor al 30 %, revisar genéricos"),
    ],
  };
  const avance = { web: { 4: "levantada" } };
  const ver = (micro: boolean | null) =>
    vistaDetalle({ ...FILA, reporte_ia: reporte, avance }, null, [], micro).observaciones.sort((a, b) => a.i - b.i);
  assert.deepEqual(ver(true).map((o) => o.estado), ["no_aplica", "no_aplica", "pendiente", "pendiente", "levantada", "pendiente"]);
  assert.deepEqual(ver(null).map((o) => o.microempresa), ["por_indicar", "por_indicar", null, null, "por_indicar", null]);
  assert.ok(ver(null).every((o) => o.estado !== "no_aplica"));
  assert.ok(ver(false).every((o) => o.microempresa === null && o.estado !== "no_aplica"));

  // Guardar el dato actualiza los totales de los manuales ya empezados, sin tocar las marcas.
  const guardados: Record<string, unknown>[] = [];
  const perfiles: Record<string, unknown>[] = [];
  const d = dep({
    datos: datos({
      documentos: () => Promise.resolve([{ id: DOC, estado: "revisado", resumen: { total: 6, levantadas: 1 } }]),
      documento: () => Promise.resolve({ ...FILA, reporte_ia: reporte, avance }),
      guardarAvance: (_c, _i, a) => (guardados.push(a), Promise.resolve(true)),
      guardarPerfil: (_c, p) => (perfiles.push(p), Promise.resolve()),
    }),
  });
  const guardar = (cuerpo: unknown) => pedir("/cuenta/perfil", "100", d, { method: "POST", body: JSON.stringify(cuerpo) });
  assert.equal((await guardar({ botica: "Sol", microempresa: "si" })).cuerpo.microempresa, "si");
  assert.equal(perfiles[0].microempresa, true);
  assert.deepEqual(guardados, [{ web: { 4: "levantada" }, resumen: { total: 4, levantadas: 1 } }]);
  await guardar({ botica: "Sol" });
  assert.equal("microempresa" in perfiles[1], false);
  assert.equal(guardados.length, 1);
});

Deno.test("cerrar todas las sesiones anula las anteriores y no las nuevas", async () => {
  let desde: string | null = null;
  const d = () => dep({
    datos: datos({ perfil: () => Promise.resolve({ sesiones_desde: desde }), guardarPerfil: (_c, p) => (desde = p.sesiones_desde, Promise.resolve()) }),
  });
  assert.equal((await pedir("/cuenta/cerrar-sesiones", "100", d(), { method: "POST" })).estado, 200);
  assert.ok(desde);
  desde = new Date(Date.now() + 5000).toISOString();
  assert.equal((await pedir("/cuenta", "100", d())).estado, 401);
  desde = new Date(Date.now() - 5000).toISOString();
  assert.equal((await pedir("/cuenta", "100", d())).estado, 200);
});

Deno.test("la base legal completa solo la ve un administrador", async () => {
  const filas = [
    { titulo: "a", tipo_norma: "DS", estado_vigencia: "vigente", file_storage_path: "x", process_status: "text_extracted", vigencia_comprobada_en: "2026-12-01" },
    { titulo: "b", tipo_norma: "Decreto Supremo", estado_vigencia: null, file_storage_path: "x", process_status: "text_extraction_partial" },
    { titulo: "c", tipo_norma: "FE", estado_vigencia: "sin_verificar", file_storage_path: null },
  ];
  const faltantes = [{ etiqueta: "RM 1-2020", estado: "pendiente", veces_citada: 2 }, { etiqueta: "RM 2-2020", estado: "cargada" }];
  const con = (administradores: string[]) =>
    dep({ administradores, datos: datos({ baseLegal: () => Promise.resolve(filas), normasFaltantes: () => Promise.resolve(faltantes) }) });
  assert.equal((await pedir("/base-legal", "100", con([]))).estado, 404);
  const { cuerpo } = await pedir("/base-legal", "100", con(["100"]));
  assert.deepEqual([cuerpo.total, cuerpo.con_pdf, cuerpo.con_texto, cuerpo.comprobadas], [3, 2, 1, 1]);
  assert.deepEqual(cuerpo.tipos.map((t: { tipo: string; total: number }) => [t.tipo, t.total]), [["Decretos supremos", 2], ["Otros documentos", 1]]);
  assert.deepEqual(cuerpo.faltantes, [{ titulo: "RM 1-2020", veces: 2 }]);
  assert.deepEqual((await pedir("/normas/resumen", "100", con([]))).cuerpo, { total: 3, estados: { vigente: 1, sin_verificar: 2 } });
});

Deno.test("cada entrada avisa por Telegram a la dueña o el dueño de la cuenta", async () => {
  const avisos: string[] = [];
  const codigo = generarCodigoWeb();
  const d = dep({ datos: datos({ usarCodigo: () => Promise.resolve("100") }), avisarPersona: (c) => (avisos.push(c), Promise.resolve()) });
  assert.equal((await pedir("/sesion", null, d, { method: "POST", body: JSON.stringify({ codigo }) })).estado, 200);
  assert.deepEqual(avisos, ["100"]);
});

Deno.test("el manual corregido solo cambia la página de la observación y no da por cerrado lo pendiente", async () => {
  const { aplicarCambios, documentoXml } = await import("../../../web/exportar.js");
  const base = { i: 0, pagina: 2, pagina_fin: 2, texto_actual: "Registrar fecha y firma.", texto_aplicado: "Registrar fecha, hora y firma.",
    estado: "levantada", respaldada: false, evidencia: [], procedimiento: "Limpieza" };
  const paginas = ["Recepción. Registrar fecha y firma.", "Limpieza. Registrar fecha\ny firma.", "Fin"];
  const { hojas, donde, agregados } = aplicarCambios(paginas, [base]);
  const texto = (n: number) => hojas[n].map((t: { texto: string }) => t.texto).join("");
  assert.equal(texto(0), paginas[0]);
  assert.equal(texto(1), "Limpieza. Registrar fecha, hora y firma.");
  assert.match(donde.get(0), /página 2\. La misma frase sigue en la página 1/);
  assert.equal(agregados.size, 0);
  assert.equal(aplicarCambios(paginas, [{ ...base, pagina: 3, pagina_fin: 3 }]).agregados.get(3)?.length, 1);

  // De una frase guardada cortada no se sabe el final: no se borra nada del manual.
  const cortada = aplicarCambios(["Uno. Registrar fecha y firma del\nresponsable. Dos."], [{ ...base, pagina: 1, texto_actual: "Registrar fecha y firma…" }]);
  assert.equal(cortada.hojas[0].map((t: { texto: string }) => t.texto).join(""), "Uno. Registrar fecha y firma del\nresponsable. Dos.");
  assert.equal(cortada.agregados.get(1)?.length, 1);
  assert.match(cortada.donde.get(0), /Quita tú la frase anterior/);

  const documento = (estado: string) =>
    documentoXml({ nombre: "M", perfil: {}, observaciones: [{ ...base, estado }], sustentos: [], paginas, hoy: "hoy" });
  assert.match(documento("pendiente"), /Borrador: falta 1 observación/);
  assert.match(documento("levantada"), /todas las observaciones cerradas/);
});

const conToken = (token: string, cuerpo?: unknown): RequestInit => ({
  headers: { Origin: ORIGEN, Authorization: `Bearer ${token}` },
  ...(cuerpo !== undefined && { method: "POST", body: JSON.stringify(cuerpo) }),
});
const PAGO = "22222222-2222-4222-8222-222222222222";

Deno.test("el panel no existe para quien no administra, ni con una sesión de panel", async () => {
  const d = dep({ administradores: ["100"] });
  for (const ruta of ["/admin/resumen", "/admin/usuarios", "/admin/usuarios/100", "/admin/pagos"]) {
    assert.equal((await pedir(ruta, "200", d)).estado, 404, ruta);
    assert.equal((await pedir(ruta, null, d, conToken(await crearSesionAdmin("200", SECRETO)))).estado, 404, ruta);
    assert.equal((await pedir(ruta, null, d)).estado, 401, ruta);
  }
});

Deno.test("al administrador no le basta la sesión de Telegram: necesita la llave del equipo", async () => {
  let resueltos = 0;
  const d = dep({
    administradores: ["100"],
    admin: admin({}, () => {
      resueltos++;
      return Promise.resolve({ ok: true, mensaje: "", concepto: "basico", chatId: "200", fechaFin: "2026-02-04", avisado: false });
    }),
  });
  const normal = await crearSesion("100", SECRETO);
  assert.equal((await pedir("/admin/resumen", "100", d)).estado, 403);
  assert.equal((await pedir(`/admin/pagos/${PAGO}`, null, d, conToken(normal, { aprobar: true }))).estado, 403);
  assert.equal((await pedir("/admin/usuarios/200/plan", null, d, conToken(normal, { quitar: true }))).estado, 403);
  assert.equal(resueltos, 0);

  const panel = await crearSesionAdmin("100", SECRETO);
  assert.equal((await pedir("/admin/resumen", null, d, conToken(panel))).estado, 200);
  const r = await pedir(`/admin/pagos/${PAGO}`, null, d, conToken(panel, { aprobar: true }));
  assert.equal(r.cuerpo.mensaje, "Confirmaste el pago de Luis: Plan Básico, hasta el 04/02/2026. No pudimos avisarle por Telegram.");
  assert.equal(resueltos, 1);
  // La sesión del panel no reemplaza a la normal.
  assert.equal((await pedir("/documentos", null, d, conToken(panel))).estado, 401);
});

Deno.test("cerrar todas las sesiones también cierra el panel", async () => {
  const d = dep({ administradores: ["100"], datos: datos({ perfil: () => Promise.resolve({ sesiones_desde: new Date(Date.now() + 5000).toISOString() }) }) });
  assert.equal((await pedir("/admin/resumen", null, d, conToken(await crearSesionAdmin("100", SECRETO)))).estado, 401);
});

Deno.test("registrar un equipo: el primero con una entrada reciente, los demás desde el panel", async () => {
  const pedirRegistro = (token: string, d: Dependencias) => pedir("/admin/llave/opciones", null, d, conToken(token, { registrar: true }));
  const normal = await crearSesion("100", SECRETO);
  const vieja = await new SignJWT({}).setProtectedHeader({ alg: "HS256" }).setSubject("100").setIssuer("regalert-web")
    .setIssuedAt(Math.floor(Date.now() / 1000) - 3600).setExpirationTime("1h").sign(new TextEncoder().encode(SECRETO));
  const sinLlaves = dep({ administradores: ["100"], admin: admin({ llaves: () => Promise.resolve([]) }) });
  const conLlave = dep({ administradores: ["100"] });
  assert.equal((await pedirRegistro(vieja, sinLlaves)).estado, 403);
  const primera = await pedirRegistro(normal, sinLlaves);
  assert.equal(primera.cuerpo.registrar, true);
  assert.equal(primera.cuerpo.opciones.authenticatorSelection.userVerification, "required");
  assert.equal((await pedirRegistro(normal, conLlave)).estado, 403);
  assert.equal((await pedirRegistro(await crearSesionAdmin("100", SECRETO), conLlave)).estado, 200);
});

Deno.test("sin reto vigente o con una firma falsa no se abre el panel", async () => {
  const normal = await crearSesion("100", SECRETO);
  const respuesta = { id: "llave-1", rawId: "llave-1", type: "public-key", response: { clientDataJSON: "e30", authenticatorData: "AA", signature: "AA" }, clientExtensionResults: {} };
  for (const reto of [null, "reto"]) {
    const d = dep({ administradores: ["100"], admin: admin({ tomarReto: () => Promise.resolve(reto) }) });
    const r = await pedir("/admin/llave/entrar", null, d, conToken(normal, { respuesta }));
    assert.equal(r.estado, 403);
    assert.equal(r.cuerpo.token, undefined);
  }
});

Deno.test("no se puede quitar el único equipo ni dar un plan inválido", async () => {
  const d = dep({ administradores: ["100"] });
  const panel = await crearSesionAdmin("100", SECRETO);
  assert.equal((await pedir("/admin/llaves/llave-1", null, d, { ...conToken(panel), method: "DELETE" })).estado, 409);
  for (const plan of [{ nivel: "gratis", dias: 30 }, { nivel: "constructor", dias: 30 }, { nivel: "basico", dias: 0 }, { nivel: "basico", dias: 1.5 }, { nivel: "basico", dias: 999 }]) {
    assert.equal((await pedir("/admin/usuarios/200/plan", null, d, conToken(panel, plan))).estado, 400);
  }
  assert.equal((await pedir("/admin/usuarios/999/plan", null, d, conToken(panel, { nivel: "basico", dias: 30 }))).estado, 404);
});

Deno.test("el pago de un plan usa el precio del servidor y no se duplica", async () => {
  const hechos: unknown[] = [];
  const pagar = async (cuerpo: unknown, pagos: Record<string, unknown>[] = [], cambios: Partial<Datos> = {}) =>
    await pedir("/cuenta/pago", null, dep({
      datos: datos({ pagos: () => Promise.resolve(pagos), crearPago: (...datosPago) => (hechos.push(datosPago), Promise.resolve("p")), ...cambios }),
    }), conToken(await crearSesion("100", SECRETO), cuerpo));
  assert.equal((await pagar({ concepto: "consultoria", operacion: "000-123 456", monto: 1 })).estado, 200);
  assert.deepEqual(hechos, [["100", "consultoria", NIVEL_PRECIOS.consultoria, "000123456"]]);
  assert.equal((await pagar({ concepto: "recarga", operacion: "123456" })).estado, 200);
  assert.deepEqual(hechos[1], ["100", `recarga:${RECARGA_CONSULTAS}`, RECARGA_PRECIO, "123456"]);

  assert.equal((await pagar({ concepto: "basico", operacion: "123456" }, [{ nivel: "consultoria", estado: "pendiente" }])).estado, 409);
  assert.equal((await pagar({ concepto: "recarga", operacion: "123456" }, [], { suscripcion: () => Promise.resolve(null) })).estado, 409);
  const gratis = () => Promise.resolve({ nivel: "gratis", estado: "activo", fecha_fin: null });
  assert.equal((await pagar({ concepto: "recarga", operacion: "123456" }, [], { suscripcion: gratis })).estado, 409);
  assert.equal((await pedir("/cuenta", "100", dep({ datos: datos({ suscripcion: gratis }) }))).cuerpo.plan, null);
  for (const cuerpo of [{ concepto: "gratis", operacion: "123456" }, { concepto: "poes:abc", operacion: "123456" }, { concepto: "basico", operacion: "12" }]) {
    assert.equal((await pagar(cuerpo)).estado, 400);
  }
  assert.equal(hechos.length, 2);
});

Deno.test("la cuenta dice qué plan venció para poder renovarlo", async () => {
  const vencida = dep({ hoy: () => "2026-01-11" });
  const { cuerpo } = await pedir("/cuenta", "100", vencida);
  assert.deepEqual([cuerpo.plan, cuerpo.plan_vencido, cuerpo.vencio], [null, "basico", "2026-01-10"]);
});

const PAGO_ID = "11111111-1111-4111-8111-111111111111";
const JPG = new Uint8Array([0xff, 0xd8, 0xff, 0xe0, 0, 0]);
const foto = (token: string, cuerpo: Uint8Array): RequestInit => ({ method: "POST", headers: { Origin: ORIGEN, Authorization: `Bearer ${token}` }, body: cuerpo as unknown as BodyInit });

Deno.test("la captura del cliente solo entra en un pago suyo, por verificar y como foto", async () => {
  const guardadas: unknown[] = [];
  const subir = async (estado: string, id = PAGO_ID, bytes = JPG) =>
    await pedir(`/cuenta/pago/${id}/captura`, null, dep({
      datos: datos({ pagos: () => Promise.resolve([{ id: PAGO_ID, estado }]), guardarCaptura: (p, o) => (guardadas.push([p, o]), Promise.resolve()) }),
    }), foto(await crearSesion("100", SECRETO), bytes));
  assert.equal((await subir("pendiente")).estado, 200);
  assert.equal((await subir("confirmado")).estado, 409);
  assert.equal((await subir("pendiente", "22222222-2222-4222-8222-222222222222")).estado, 404);
  assert.equal((await subir("pendiente", PAGO_ID, new TextEncoder().encode("%PDF-1.4"))).estado, 415);
  assert.deepEqual(guardadas, [[PAGO_ID, "cliente"]]);
});

Deno.test("el administrador busca pagos por fecha y adjunta su captura solo con la llave", async () => {
  const filtros: unknown[] = [];
  const guardadas: unknown[] = [];
  const d = dep({ administradores: ["100"], datos: datos({ guardarCaptura: (p, o) => (guardadas.push([p, o]), Promise.resolve()) }) });
  d.admin.datos.pagosDeTodos = (f) => (filtros.push(f), Promise.resolve({ filas: [], total: 0 }));
  const panel = await crearSesionAdmin("100", SECRETO);
  assert.equal((await pedir("/admin/pagos?mes=2026-02&q=a,b)&tipo=otro&captura=sin", null, d, conToken(panel))).estado, 200);
  assert.deepEqual(filtros[0], { q: "a b", estado: "", tipo: "", captura: "sin", desde: "2026-02-01", hasta: "2026-02-28" });
  const normal = await crearSesion("100", SECRETO);
  assert.equal((await pedir(`/admin/pagos/${PAGO_ID}/captura`, null, d, foto(normal, JPG))).estado, 403);
  assert.equal((await pedir(`/admin/pagos/${PAGO_ID}/captura`, null, d, foto(panel, JPG))).estado, 200);
  assert.equal((await pedir(`/admin/pagos/${PAGO_ID}/capturas`, null, d, conToken(panel))).estado, 404);
  assert.equal((await pedir(`/admin/pagos/${PAGO_ID}/captura/admin`, null, d, conToken(panel))).cuerpo.enlace, "https://firmado");
  assert.deepEqual(guardadas, [[PAGO_ID, "admin"]]);
});
