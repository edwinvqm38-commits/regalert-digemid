import { strict as assert } from "node:assert";
import { createLocalJWKSet, exportJWK, generateKeyPair, SignJWT } from "npm:jose@5.9.6";
import { canjearCodigo, crearSesion, derivarSecretoSesion, EMISOR_TELEGRAM, idDeTelegram, leerSesion } from "./auth.ts";
import { atender, type Datos, type Dependencias } from "./handler.ts";
import {
  NIVEL_LIMITES_DIARIOS,
  RECARGA_CONSULTAS,
  RECARGA_PRECIO,
  SEMANA_CONSULTAS,
  VENTANA_CONSULTAS,
  VENTANA_HORAS,
} from "../telegram-bot/suscripcion.ts";
import { PLANES, RECARGA } from "../../../web/planes.js";
import { asuntoAlerta, limpiarBusqueda, urlSegura, vistaAlerta, vistaDetalle } from "./vistas.ts";

const ORIGEN = "https://web.example";
const BASE = "https://x.supabase.co/functions/v1/web-api";
const AUTH = { clientId: "777", clientSecret: "secreto-cliente", secretoSesion: "s".repeat(40) };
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
    textoPagina: (c, id, n) => Promise.resolve(propio(c, id) && n === 2 ? "texto de la página" : null),
    enlaceArchivo: (ruta) => Promise.resolve(`https://firmado.example/${ruta}`),
    alertas: () => Promise.resolve({ filas: [], total: 0 }),
    alerta: () => Promise.resolve(null),
    normas: () => Promise.resolve({ filas: [], total: 0 }),
    ...cambios,
  };
}

const dep = (cambios: Partial<Dependencias> = {}): Dependencias => ({
  auth: AUTH, origenes: [ORIGEN], datos: datos(), hoy: () => "2026-01-05", soloCuentas: null, ...cambios,
});

async function pedir(ruta: string, chat: string | null, d = dep(), init: RequestInit = {}) {
  const headers = new Headers({ Origin: ORIGEN });
  if (chat) headers.set("Authorization", `Bearer ${await crearSesion(chat, AUTH.secretoSesion)}`);
  const r = await atender(new Request(BASE + ruta, { headers, ...init }), d);
  return { estado: r.status, cuerpo: await r.json().catch(() => null), r };
}

Deno.test("sin sesión, con sesión alterada o de otra clave no se entrega nada", async () => {
  assert.equal((await pedir("/documentos", null)).estado, 401);
  const buena = await crearSesion("100", AUTH.secretoSesion);
  assert.equal(await leerSesion(`Bearer ${buena}`, AUTH.secretoSesion), "100");
  assert.equal(await leerSesion(`Bearer ${buena.slice(0, -4)}AAAA`, AUTH.secretoSesion), null);
  assert.equal(await leerSesion(`Bearer ${await crearSesion("100", "z".repeat(40))}`, AUTH.secretoSesion), null);
});

Deno.test("una sesión vencida no sirve", async () => {
  const vencida = await new SignJWT({}).setProtectedHeader({ alg: "HS256" }).setSubject("100").setIssuer("regalert-web")
    .setExpirationTime(Math.floor(Date.now() / 1000) - 5).sign(new TextEncoder().encode(AUTH.secretoSesion));
  assert.equal(await leerSesion(`Bearer ${vencida}`, AUTH.secretoSesion), null);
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

Deno.test("solo lectura: no acepta cambios", async () => {
  for (const method of ["POST", "PUT", "DELETE"]) {
    assert.equal((await pedir("/documentos", "100", dep(), { method, headers: { Origin: ORIGEN } })).estado, 405);
  }
});

Deno.test("sin configurar o con un secreto corto, no atiende", async () => {
  assert.equal((await pedir("/cuenta", "100", dep({ auth: { ...AUTH, secretoSesion: "corto" } }))).estado, 503);
  assert.equal((await pedir("/cuenta", "100", dep({ auth: { ...AUTH, clientSecret: "" } }))).estado, 503);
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
const PEDIDO = { codigo: "abc", verificador: "v".repeat(43) };

Deno.test("la entrada devuelve una sesión que funciona y usa la dirección de la propia web", async () => {
  let direccion = "";
  const d = dep({
    canjear: (_c, x) => (direccion = x.redirectUri, Promise.resolve("t")),
    verificar: () => Promise.resolve("100"),
  });
  const { estado, cuerpo } = await pedir("/sesion", null, d, ENTRAR(PEDIDO));
  assert.equal(estado, 200);
  assert.equal(direccion, `${ORIGEN}/entrar`);
  assert.equal(await leerSesion(`Bearer ${cuerpo.token}`, AUTH.secretoSesion), "100");
});

Deno.test("quien no usa el bot no entra, y un pedido incompleto se rechaza", async () => {
  const d = dep({ canjear: () => Promise.resolve("t"), verificar: () => Promise.resolve("999") });
  assert.equal((await pedir("/sesion", null, d, ENTRAR(PEDIDO))).estado, 403);
  assert.equal((await pedir("/sesion", null, d, ENTRAR({ codigo: "abc" }))).estado, 400);
});

Deno.test("durante la prueba solo entran las cuentas indicadas, y sin lista no entra nadie", async () => {
  const entrada = { canjear: () => Promise.resolve("t"), verificar: () => Promise.resolve("200") };
  const prueba = dep({ ...entrada, soloCuentas: ["100"] });
  assert.equal((await pedir("/sesion", null, prueba, ENTRAR(PEDIDO))).estado, 403);
  assert.equal((await pedir("/documentos", "200", prueba)).estado, 401);
  assert.equal((await pedir("/documentos", "100", prueba)).estado, 200);
  assert.equal((await pedir("/documentos", "100", dep({ soloCuentas: [] }))).estado, 401);
});

Deno.test("la clave de sesión depende del secreto de Telegram y no lo revela", async () => {
  const clave = await derivarSecretoSesion("secreto-a");
  assert.equal(clave.length, 64);
  assert.notEqual(clave, await derivarSecretoSesion("secreto-b"));
  assert.ok(!clave.includes("secreto-a"));
  assert.equal(await derivarSecretoSesion(""), "");
});

Deno.test("la firma de Telegram se comprueba de verdad", async () => {
  const [buena, ajena] = await Promise.all([generateKeyPair("RS256"), generateKeyPair("RS256")]);
  const jwk = { ...(await exportJWK(buena.publicKey)), kid: "k", alg: "RS256" };
  const claves = createLocalJWKSet({ keys: [jwk] });
  const firmar = (c: { aud?: string; iss?: string; id?: unknown; ajena?: boolean; iat?: number } = {}) => {
    const iat = c.iat ?? Math.floor(Date.now() / 1000);
    return new SignJWT({ id: "id" in c ? c.id : 100 }).setProtectedHeader({ alg: "RS256", kid: "k" }).setSubject("otro")
      .setIssuer(c.iss ?? EMISOR_TELEGRAM).setAudience(c.aud ?? "777").setIssuedAt(iat).setExpirationTime(iat + 3600)
      .sign(c.ajena ? ajena.privateKey : buena.privateKey);
  };
  assert.equal(await idDeTelegram(await firmar(), "777", claves), "100");
  const malos = [
    { ajena: true }, { aud: "888" }, { iss: "https://otro.example" }, { id: undefined }, { id: "-100" },
    { iat: Math.floor(Date.now() / 1000) - 1800 },
  ];
  for (const malo of malos) {
    await assert.rejects(async () => idDeTelegram(await firmar(malo), "777", claves), JSON.stringify(malo));
  }
});

Deno.test("el canje envía PKCE y rechaza una respuesta de error", async () => {
  let cuerpo = "";
  const ok = ((_u: string, i: RequestInit) => {
    cuerpo = String(i.body);
    return Promise.resolve(Response.json({ id_token: "t" }));
  }) as unknown as typeof fetch;
  const x = { codigo: "c", verificador: "ver", redirectUri: "https://web.example/" };
  assert.equal(await canjearCodigo(AUTH, x, ok), "t");
  assert.ok(cuerpo.includes("code_verifier=ver"));
  const mal = (() => Promise.resolve(new Response("", { status: 400 }))) as unknown as typeof fetch;
  await assert.rejects(() => canjearCodigo(AUTH, x, mal));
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
