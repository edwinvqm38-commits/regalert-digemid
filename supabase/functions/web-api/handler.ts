/** Rutas de la web de RegAlert. Etapa de consulta: solo lectura.
 *
 * Cada consulta de documentos y pagos lleva el chat de la sesión, que sale del
 * token firmado y nunca de lo que envía el navegador. */
import {
  AccesoDenegado,
  canjearCodigo,
  type ConfigAuth,
  configuracionCompleta,
  crearSesion,
  idDeTelegram,
  leerSesion,
} from "./auth.ts";
import { limpiarBusqueda, vistaAlerta, vistaDetalle, vistaDocumento, vistaNorma } from "./vistas.ts";
import { suscripcionVigente } from "../telegram-bot/suscripcion.ts";

// deno-lint-ignore no-explicit-any
type Fila = Record<string, any>;
export type Pagina = { filas: Fila[]; total: number };

export const POR_PAGINA = 20;

export interface Datos {
  usuario(chatId: string): Promise<Fila | null>;
  suscripcion(chatId: string): Promise<Fila | null>;
  pagos(chatId: string): Promise<Fila[]>;
  documentos(chatId: string): Promise<Fila[]>;
  documento(chatId: string, id: string): Promise<Fila | null>;
  textoPagina(chatId: string, id: string, numero: number): Promise<string | null>;
  enlaceArchivo(ruta: string): Promise<string | null>;
  alertas(busqueda: string, desde: number, hasta: number): Promise<Pagina>;
  alerta(clave: string): Promise<{ fila: Fila; texto: string } | null>;
  normas(busqueda: string, estado: string, desde: number, hasta: number): Promise<Pagina>;
}

export type Dependencias = {
  auth: ConfigAuth;
  origenes: string[];
  datos: Datos;
  hoy: () => string;
  /** Durante la prueba, únicas cuentas que entran. null: entra cualquier usuario activo. */
  soloCuentas: string[] | null;
  canjear?: typeof canjearCodigo;
  verificar?: typeof idDeTelegram;
};

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const ESTADOS_NORMA = ["vigente", "modificada", "derogada", "derogada_parcialmente", "suspendida", "proyecto", "sin_verificar"];
const NOMBRES_PLAN: Record<string, string> = {
  basico: "Básico",
  consultoria: "Consultoría",
  empresarial: "Empresarial",
};
/** El pago guarda un plan, "poes:<id>" o "recarga:<consultas>". */
function conceptoPago(nivel: string): string {
  if (nivel.startsWith("poes:")) return "Revisión de POES";
  if (nivel.startsWith("recarga:")) return `Recarga de ${nivel.slice("recarga:".length)} consultas`;
  return `Plan ${NOMBRES_PLAN[nivel] ?? nivel}`;
}

const MAX_CUERPO = 4096;
const AVISO_PRUEBA = "La web está en prueba y todavía no está abierta para esta cuenta. El bot sigue funcionando igual.";

const cuentaPermitida = (dep: Dependencias, chatId: string) => dep.soloCuentas === null || dep.soloCuentas.includes(chatId);

export async function atender(request: Request, dep: Dependencias): Promise<Response> {
  const origen = request.headers.get("Origin");
  const permitido = origen !== null && dep.origenes.includes(origen);
  const responder = (estado: number, cuerpo: unknown) =>
    new Response(cuerpo === null ? null : JSON.stringify(cuerpo), {
      status: estado,
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
        "Vary": "Origin",
        ...(permitido
          ? {
            "Access-Control-Allow-Origin": origen,
            "Access-Control-Allow-Headers": "authorization, content-type",
            "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
            "Access-Control-Max-Age": "3600",
          }
          : {}),
      },
    });
  const error = (estado: number, mensaje: string) => responder(estado, { error: mensaje });

  if (request.method === "OPTIONS") return responder(permitido ? 204 : 403, null);
  if (!permitido) return error(403, "Origen no permitido");
  if (!configuracionCompleta(dep.auth)) return error(503, "La web aún no está configurada");

  const url = new URL(request.url);
  const ruta = url.pathname.replace(/^.*?\/web-api(?=\/|$)/, "").split("/").filter(Boolean);

  try {
    if (request.method === "POST" && ruta.length === 1 && ruta[0] === "sesion") {
      return await iniciarSesion(request, dep, origen, responder, error);
    }
    if (request.method !== "GET") return error(405, "Método no permitido");

    const chatId = await leerSesion(request.headers.get("Authorization"), dep.auth.secretoSesion);
    if (!chatId) return error(401, "Tu sesión terminó. Vuelve a entrar.");
    if (!cuentaPermitida(dep, chatId)) return error(401, AVISO_PRUEBA);
    // Se comprueba en cada pedido: una cuenta dada de baja pierde el acceso al momento.
    const usuario = await dep.datos.usuario(chatId);
    if (!usuario) return error(401, "Tu cuenta ya no está activa en el bot.");

    const [recurso, id, sub, extra] = ruta;
    const pagina = Math.min(Math.max(Math.trunc(Number(url.searchParams.get("pagina"))) || 1, 1), 500);
    const desde = (pagina - 1) * POR_PAGINA;
    const q = limpiarBusqueda(url.searchParams.get("q"));

    if (recurso === "cuenta" && ruta.length === 1) {
      const [suscripcion, pagos] = await Promise.all([dep.datos.suscripcion(chatId), dep.datos.pagos(chatId)]);
      const vigente = suscripcionVigente(suscripcion as never, dep.hoy());
      return responder(200, {
        nombre: usuario.nombre ?? null,
        plan: vigente ? NOMBRES_PLAN[suscripcion!.nivel] ?? suscripcion!.nivel : null,
        plan_vence: vigente ? suscripcion!.fecha_fin : null,
        prueba: usuario.prueba_estado ?? null,
        pagos: pagos.map((p) => ({
          concepto: conceptoPago(String(p.nivel ?? "")),
          monto: Number(p.monto_esperado),
          operacion: p.codigo_operacion,
          estado: p.estado,
          fecha: p.creado_at,
        })),
      });
    }

    if (recurso === "documentos") {
      if (ruta.length === 1) {
        return responder(200, { documentos: (await dep.datos.documentos(chatId)).map(vistaDocumento) });
      }
      if (!UUID.test(id)) return error(404, "No encontramos ese documento");
      if (sub === "paginas" && ruta.length === 4) {
        const numero = Number(extra);
        if (!Number.isInteger(numero) || numero < 1 || numero > 5000) return error(404, "No encontramos esa página");
        const texto = await dep.datos.textoPagina(chatId, id, numero);
        return texto === null ? error(404, "No encontramos esa página") : responder(200, { numero, texto });
      }
      const fila = await dep.datos.documento(chatId, id);
      if (!fila) return error(404, "No encontramos ese documento");
      if (ruta.length === 2) return responder(200, vistaDetalle(fila));
      if (ruta.length === 3 && (sub === "archivo" || sub === "informe")) {
        const camino = sub === "archivo" ? fila.storage_path : fila.informe_path;
        const enlace = camino ? await dep.datos.enlaceArchivo(camino) : null;
        return enlace ? responder(200, { enlace }) : error(404, "Ese archivo no está disponible");
      }
    }

    if (recurso === "alertas") {
      if (ruta.length === 1) {
        const { filas, total } = await dep.datos.alertas(q, desde, desde + POR_PAGINA - 1);
        return responder(200, { alertas: filas.map(vistaAlerta), total, pagina, por_pagina: POR_PAGINA });
      }
      if (ruta.length === 2 && /^[\w-]{1,40}$/.test(id)) {
        const alerta = await dep.datos.alerta(id);
        return alerta
          ? responder(200, { ...vistaAlerta(alerta.fila), texto: alerta.texto })
          : error(404, "No encontramos esa alerta");
      }
    }

    if (recurso === "normas" && ruta.length === 1) {
      const pedido = url.searchParams.get("estado") ?? "";
      const estado = ESTADOS_NORMA.includes(pedido) ? pedido : "";
      const { filas, total } = await dep.datos.normas(q, estado, desde, desde + POR_PAGINA - 1);
      return responder(200, { normas: filas.map(vistaNorma), total, pagina, por_pagina: POR_PAGINA });
    }

    return error(404, "No existe");
  } catch (fallo) {
    // El detalle queda en los registros del servidor, sin datos del pedido.
    console.error("WEB_API_ERROR:", fallo instanceof Error ? fallo.message : "desconocido");
    return error(500, "Algo falló de nuestro lado. Intenta de nuevo en unos minutos.");
  }
}

async function iniciarSesion(
  request: Request,
  dep: Dependencias,
  origen: string,
  responder: (estado: number, cuerpo: unknown) => Response,
  error: (estado: number, mensaje: string) => Response,
): Promise<Response> {
  const crudo = await request.text();
  let cuerpo: Fila | null = null;
  try {
    cuerpo = crudo.length <= MAX_CUERPO ? JSON.parse(crudo) : null;
  } catch { /* se responde 400 abajo */ }
  const codigo = cuerpo?.codigo, verificador = cuerpo?.verificador;
  if (
    typeof codigo !== "string" || !codigo || codigo.length > 2048 ||
    typeof verificador !== "string" || !/^[\w.~-]{43,128}$/.test(verificador)
  ) {
    return error(400, "Pedido incompleto");
  }
  try {
    const idToken = await (dep.canjear ?? canjearCodigo)(dep.auth, { codigo, verificador, redirectUri: `${origen}/entrar` });
    const chatId = await (dep.verificar ?? idDeTelegram)(idToken, dep.auth.clientId);
    if (!cuentaPermitida(dep, chatId)) return error(403, AVISO_PRUEBA);
    if (!(await dep.datos.usuario(chatId))) {
      return error(403, "Esta cuenta de Telegram aún no usa RegAlert. Abre el bot, escribe /start y vuelve a entrar.");
    }
    return responder(200, { token: await crearSesion(chatId, dep.auth.secretoSesion) });
  } catch (fallo) {
    if (!(fallo instanceof AccesoDenegado)) throw fallo;
    console.error("WEB_LOGIN_RECHAZADO:", fallo.message);
    return error(401, "No pudimos confirmar tu cuenta de Telegram. Intenta entrar de nuevo.");
  }
}
