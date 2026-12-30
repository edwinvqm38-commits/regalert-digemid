/** Panel de administrador. Pide dos pruebas distintas: la sesión normal, que sale del
 * código de Telegram, y la llave del equipo. Con ambas se da una sesión aparte de 30
 * minutos, y solo esa abre los datos de los usuarios y los pagos. */
import { crearSesionAdmin, leerSesion, leerSesionAdmin } from "./auth.ts";
import { comprobarEntrada, comprobarRegistro, type Llave, opcionesDeEntrada, opcionesDeRegistro } from "./llaves.ts";
import { limpiarBusqueda } from "./vistas.ts";
import { conceptoPago, type Fila, leerCaptura, leerCuerpo, NOMBRES_PLAN, type Origen, type Pagina, POR_PAGINA, type Rechazar, type Responder } from "./comun.ts";

/** Fechas como AAAA-MM-DD, en hora de Lima y ambas incluidas. Vacío: sin ese filtro. */
export type FiltroPagos = { q: string; estado: string; tipo: string; captura: string; desde: string; hasta: string };
export type Totales = Record<string, { cantidad: number; monto: number }>;

export const TIPOS_PAGO = ["plan", "recarga", "revision"];
const FECHA = /^\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])$/;
const MES = /^\d{4}-(0[1-9]|1[0-2])$/;

export function leerFiltro(p: URLSearchParams): FiltroPagos {
  const uno = (nombre: string, validos: string[]) => validos.includes(p.get(nombre) ?? "") ? p.get(nombre)! : "";
  const fecha = (nombre: string) => FECHA.test(p.get(nombre) ?? "") && !Number.isNaN(Date.parse(p.get(nombre)!)) ? p.get(nombre)! : "";
  let desde = fecha("desde"), hasta = fecha("hasta");
  const mes = p.get("mes") ?? "";
  if (MES.test(mes)) {
    const [anio, numero] = mes.split("-").map(Number);
    desde = `${mes}-01`;
    hasta = new Date(Date.UTC(anio, numero, 0)).toISOString().slice(0, 10);
  }
  return { q: limpiarBusqueda(p.get("q")), estado: uno("estado", ESTADOS_PAGO), tipo: uno("tipo", TIPOS_PAGO), captura: uno("captura", ["con", "sin"]), desde, hasta };
}

export interface DatosAdmin {
  llaves(chatId: string): Promise<Llave[]>;
  guardarLlave(chatId: string, llave: Llave): Promise<void>;
  usarLlave(chatId: string, id: string, contador: number): Promise<void>;
  quitarLlave(chatId: string, id: string): Promise<void>;
  guardarReto(chatId: string, reto: string): Promise<void>;
  /** Lo borra en la misma operación: sirve una sola vez. */
  tomarReto(chatId: string): Promise<string | null>;
  /** Cuántos usuarios hay en cada situación. */
  situaciones(): Promise<Record<string, number>>;
  usuarios(busqueda: string, situacion: string, desde: number, hasta: number): Promise<Pagina>;
  ficha(chatId: string): Promise<Fila | null>;
  /** Los pagos por verificar van primero. */
  pagosDeTodos(filtro: FiltroPagos, desde: number, hasta: number): Promise<Pagina>;
  /** Cantidad y suma por estado de todo lo que cumple el filtro, no solo de una página. */
  totalesPagos(filtro: FiltroPagos): Promise<Totales>;
  cobradoDesde(fecha: string): Promise<number>;
  registro(): Promise<Fila[]>;
  anotar(chatId: string, accion: string): Promise<void>;
}

export type Resultado = { ok: boolean; mensaje: string };
export type ResultadoPago = Resultado & { concepto: string | null; chatId: string | null; fechaFin: string; avisado: boolean };

export type Administracion = {
  datos: DatosAdmin;
  /** Las mismas reglas que usan los botones del bot. */
  resolverPago(pagoId: string, aprobar: boolean, admin: string): Promise<ResultadoPago>;
  guardarPlan(chatId: string, nivel: string, dias: number, admin: string): Promise<Resultado>;
  quitarPlan(chatId: string, admin: string): Promise<Resultado>;
};

type Dep = {
  secretoSesion: string;
  administradores: string[];
  hoy: () => string;
  admin: Administracion;
  datos: {
    usuario(chatId: string): Promise<Fila | null>;
    perfil(chatId: string): Promise<Fila | null>;
    pagos(chatId: string): Promise<Fila[]>;
    guardarCaptura(pagoId: string, origen: Origen, bytes: Uint8Array): Promise<void>;
    enlaceCaptura(pagoId: string, origen: Origen): Promise<string | null>;
  };
  avisarPersona: (chatId: string, texto: string) => Promise<void>;
};

export const SITUACIONES = ["activo", "por_vencer", "vencido", "prueba", "cortesia", "sin_plan"];
const ESTADOS_PAGO = ["pendiente", "confirmado", "rechazado"];
const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const MAX_DIAS = 366;
/** La primera llave se registra justo después de entrar con un código. */
const MINUTOS_PARA_REGISTRAR = 15;
const SIN_LLAVE = "Confirma con la huella o el PIN de tu equipo.";

const vistaUsuario = (u: Fila) => ({
  id: u.telegram_chat_id, nombre: u.nombre ?? null, usuario: u.username ?? null, telefono: u.telefono ?? null,
  botica: u.botica ?? null, ruc: u.ruc ?? null, situacion: u.situacion, plan: u.nivel ? NOMBRES_PLAN[u.nivel] ?? null : null,
  desde: u.fecha_inicio ?? null, vence: u.fecha_fin ?? null, visto: u.last_seen_at ?? null, registrado: u.created_at ?? null,
});
const vistaPago = (p: Fila) => ({
  id: p.id, usuario: p.chat_id, nombre: p.nombre ?? null, telefono: p.telefono ?? null, concepto: conceptoPago(String(p.nivel ?? "")),
  monto: Number(p.monto_esperado), operacion: p.codigo_operacion, estado: p.estado, fecha: p.creado_at, resuelto: p.confirmado_at ?? null,
  captura_cliente: Boolean(p.captura_cliente), captura_admin: Boolean(p.captura_admin),
});
const vistaLlave = (l: Llave) => ({ id: l.id, nombre: l.nombre, creada: l.creado_en ?? null, usada: l.usado_en ?? null });

export async function atenderAdmin(
  request: Request, url: URL, ruta: string[], origen: string, dep: Dep, responder: Responder, error: Rechazar,
): Promise<Response> {
  const { datos } = dep.admin;
  const autorizacion = request.headers.get("Authorization");
  const reforzada = await leerSesionAdmin(autorizacion, dep.secretoSesion);
  const sesion = reforzada ?? await leerSesion(autorizacion, dep.secretoSesion);
  if (!sesion) return error(401, "Tu sesión terminó. Vuelve a entrar.");
  const chatId = sesion.sujeto;
  // A quien no administra se le responde igual que si el panel no existiera.
  if (!dep.administradores.includes(chatId)) return error(404, "No existe");
  const [usuario, perfil] = await Promise.all([dep.datos.usuario(chatId), dep.datos.perfil(chatId)]);
  if (!usuario) return error(401, "Tu cuenta ya no está activa en el bot.");
  if (perfil?.sesiones_desde && sesion.emitido * 1000 < Date.parse(perfil.sesiones_desde)) {
    return error(401, "Cerraste tus sesiones. Vuelve a entrar.");
  }

  const consulta = request.method === "GET";
  const [, recurso, id, accion] = ruta;
  const avisar = async (texto: string) => {
    await datos.anotar(chatId, texto);
    await dep.avisarPersona(chatId, `🛡️ <b>Panel de administrador</b>\n\n${escapar(texto)}\n\nSi no fuiste tú, entra a la web y toca <b>Mi cuenta</b>, <b>Cerrar en todos los equipos</b>.`);
  };

  if (recurso === "llave" && request.method === "POST" && ruta.length === 3) {
    const llaves = await datos.llaves(chatId);
    if (id === "opciones") {
      const registrar = (await leerCuerpo(request))?.registrar === true || !llaves.length;
      if (registrar) {
        const negado = puedeRegistrar(llaves, Boolean(reforzada), sesion.emitido);
        if (negado) return error(403, negado);
      }
      const opciones = registrar ? await opcionesDeRegistro(origen, chatId, llaves) : await opcionesDeEntrada(origen, llaves);
      await datos.guardarReto(chatId, opciones.challenge);
      return responder(200, { registrar, opciones });
    }
    const cuerpo = await leerCuerpo(request);
    const reto = await datos.tomarReto(chatId);
    if (!cuerpo?.respuesta || !reto) return error(403, "La confirmación venció. Intenta de nuevo.");
    if (id === "registrar") {
      const negado = puedeRegistrar(llaves, Boolean(reforzada), sesion.emitido);
      if (negado) return error(403, negado);
      const llave = await comprobarRegistro(cuerpo.respuesta, reto, origen);
      if (!llave) return error(403, "No pudimos registrar este equipo. Intenta de nuevo.");
      const nombre = String(cuerpo.nombre ?? "").replace(/[^\p{L}\p{N} .-]/gu, "").trim().slice(0, 40) || "Equipo";
      await datos.guardarLlave(chatId, { ...llave, nombre });
      await avisar(`Registraste un equipo para administrar: ${nombre}.`);
      return responder(200, { token: await crearSesionAdmin(chatId, dep.secretoSesion) });
    }
    if (id === "entrar") {
      const llave = llaves.find((l) => l.id === cuerpo.respuesta.id);
      const contador = llave ? await comprobarEntrada(cuerpo.respuesta, llave, reto, origen) : null;
      if (!llave || contador === null) return error(403, "No pudimos confirmar tu equipo. Intenta de nuevo.");
      await datos.usarLlave(chatId, llave.id, contador);
      await avisar(`Entraste al panel con ${llave.nombre}.`);
      return responder(200, { token: await crearSesionAdmin(chatId, dep.secretoSesion) });
    }
  }

  if (!reforzada) return error(403, SIN_LLAVE);
  const pagina = Math.min(Math.max(Math.trunc(Number(url.searchParams.get("pagina"))) || 1, 1), 500);
  const desde = (pagina - 1) * POR_PAGINA;
  const elegido = (validos: string[]) => {
    const valor = url.searchParams.get("estado") ?? "";
    return validos.includes(valor) ? valor : "";
  };

  if (consulta && recurso === "resumen" && ruta.length === 2) {
    const [situaciones, pendientes, cobrado, registro, llaves] = await Promise.all([
      datos.situaciones(), datos.pagosDeTodos({ ...leerFiltro(new URLSearchParams()), estado: "pendiente" }, 0, POR_PAGINA - 1), datos.cobradoDesde(`${dep.hoy().slice(0, 7)}-01T00:00:00-05:00`),
      datos.registro(), datos.llaves(chatId),
    ]);
    return responder(200, {
      situaciones, pendientes: pendientes.filas.map(vistaPago), por_verificar: pendientes.total, cobrado,
      registro: registro.map((r) => ({ texto: r.accion, fecha: r.creado_en })), llaves: llaves.map(vistaLlave),
    });
  }
  if (recurso === "usuarios") {
    if (consulta && ruta.length === 2) {
      const { filas, total } = await datos.usuarios(limpiarBusqueda(url.searchParams.get("q")), elegido(SITUACIONES), desde, desde + POR_PAGINA - 1);
      return responder(200, { usuarios: filas.map(vistaUsuario), total, pagina, por_pagina: POR_PAGINA });
    }
    const ficha = /^\d{1,20}$/.test(id ?? "") ? await datos.ficha(id) : null;
    if (!ficha) return error(404, "No encontramos a ese usuario");
    if (consulta && ruta.length === 3) {
      return responder(200, { ...vistaUsuario(ficha), pagos: (await dep.datos.pagos(id)).map(vistaPago) });
    }
    if (request.method === "POST" && accion === "plan" && ruta.length === 4) {
      const cuerpo = await leerCuerpo(request);
      const nombre = ficha.nombre ?? id;
      if (cuerpo?.quitar === true) {
        const r = await dep.admin.quitarPlan(id, chatId);
        if (!r.ok) return error(409, r.mensaje);
        await avisar(`Quitaste el plan de ${nombre}.`);
        return responder(200, r);
      }
      const nivel = String(cuerpo?.nivel ?? "");
      const dias = cuerpo?.dias;
      if (!Object.hasOwn(NOMBRES_PLAN, nivel) || !Number.isInteger(dias) || dias < 1 || dias > MAX_DIAS) {
        return error(400, `Elige un plan y de 1 a ${MAX_DIAS} días.`);
      }
      const r = await dep.admin.guardarPlan(id, nivel, dias, chatId);
      if (!r.ok) return error(409, r.mensaje);
      await avisar(`Diste ${dias} días del plan ${NOMBRES_PLAN[nivel]} a ${nombre}.`);
      return responder(200, r);
    }
  }
  if (recurso === "pagos") {
    if (consulta && ruta.length === 2) {
      const filtro = leerFiltro(url.searchParams);
      const [{ filas, total }, totales] = await Promise.all([datos.pagosDeTodos(filtro, desde, desde + POR_PAGINA - 1), datos.totalesPagos(filtro)]);
      return responder(200, { pagos: filas.map(vistaPago), total, totales, pagina, por_pagina: POR_PAGINA });
    }
    if (consulta && ruta.length === 5 && UUID.test(id) && accion === "captura" && (ruta[4] === "cliente" || ruta[4] === "admin")) {
      const enlace = await dep.datos.enlaceCaptura(id, ruta[4]);
      return enlace ? responder(200, { enlace }) : error(404, "No encontramos esa captura");
    }
    if (request.method === "POST" && ruta.length === 4 && UUID.test(id) && accion === "captura") {
      const bytes = await leerCaptura(request, error);
      if (bytes instanceof Response) return bytes;
      await dep.datos.guardarCaptura(id, "admin", bytes);
      return responder(200, { captura: true });
    }
    if (request.method === "POST" && ruta.length === 3 && UUID.test(id)) {
      const aprobar = (await leerCuerpo(request))?.aprobar;
      if (typeof aprobar !== "boolean") return error(400, "Pedido incompleto");
      const r = await dep.admin.resolverPago(id, aprobar, chatId);
      if (!r.ok) return error(409, r.mensaje);
      const cliente = r.chatId ? (await datos.ficha(r.chatId))?.nombre ?? r.chatId : "un usuario";
      const texto = `${aprobar ? "Confirmaste" : "Rechazaste"} el pago de ${cliente}: ${conceptoPago(r.concepto ?? "")}${r.fechaFin ? `, hasta el ${r.fechaFin.split("-").reverse().join("/")}` : ""}.`;
      await avisar(texto);
      return responder(200, { mensaje: r.avisado ? texto : `${texto} No pudimos avisarle por Telegram.` });
    }
  }
  if (recurso === "llaves" && request.method === "DELETE" && ruta.length === 3) {
    const llaves = await datos.llaves(chatId);
    const llave = llaves.find((l) => l.id === id);
    if (!llave) return error(404, "No encontramos ese equipo");
    // Sin ninguna, el siguiente registro solo pediría el código de Telegram.
    if (llaves.length === 1) return error(409, "Es tu único equipo registrado. Agrega otro antes de quitarlo.");
    await datos.quitarLlave(chatId, id);
    await avisar(`Quitaste un equipo: ${llave.nombre}.`);
    return responder(200, { id });
  }
  return error(404, "No existe");
}

/** Motivo por el que no se puede registrar otro equipo, o "" si se puede. */
function puedeRegistrar(llaves: Llave[], reforzada: boolean, emitido: number): string {
  if (llaves.length) return reforzada ? "" : "Para agregar un equipo, entra primero al panel con uno ya registrado.";
  return Date.now() / 1000 - emitido <= MINUTOS_PARA_REGISTRAR * 60
    ? ""
    : `Para registrar tu primer equipo, sal y vuelve a entrar con un código nuevo del bot. Tienes ${MINUTOS_PARA_REGISTRAR} minutos desde que entras.`;
}

const escapar = (texto: string) => texto.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
