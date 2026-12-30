/** Rutas de la web de RegAlert. De un documento solo se puede cambiar el estado de
 * sus observaciones y los archivos que las sustentan.
 *
 * Cada consulta de documentos y pagos lleva el chat de la sesión, que sale del
 * token firmado y nunca de lo que envía el navegador. */
import {
  crearSesion,
  crearVinculo,
  idDeGoogle,
  LARGO_MINIMO_SECRETO,
  leerSesion,
  leerVinculo,
} from "./auth.ts";
import { type Administracion, atenderAdmin } from "./admin.ts";
import {
  conceptoPago,
  type Fila,
  leerCuerpo,
  NOMBRES_PLAN,
  type Pagina,
  POR_PAGINA,
  type Rechazar,
  type Responder,
  leerArchivo,
  leerCaptura,
  type Origen,
} from "./comun.ts";
import { huellaArchivo, POES_MAX_BYTES, POES_MAX_POR_DIA } from "../_shared/poes_entrada.ts";
import { limpiarNombre, MAX_ARCHIVO, MAX_POR_CUENTA, MAX_POR_OBSERVACION, tipoDeArchivo } from "./sustentos.ts";
import { huellaCodigoWeb, normalizarCodigoWeb } from "../_shared/codigo_web.ts";
import {
  ESTADOS_OBSERVACION,
  limpiarBusqueda,
  resumenAvance,
  textoCortado,
  vistaAlerta,
  vistaDetalle,
  vistaDocumento,
  vistaNorma,
  vistaSustento,
} from "./vistas.ts";
import { avisoCodigoRepetido, avisoDePago, descripcionPoes } from "../_shared/pago_yape.ts";
import { leerPerfil, vistaPerfil } from "./perfil.ts";
import { resumenNormas, vistaBaseLegal } from "./base_legal.ts";
import {
  conceptoPoes,
  conceptoRecarga,
  NIVEL_PRECIOS,
  normalizarCodigoOperacion,
  RECARGA_CONSULTAS,
  RECARGA_PRECIO,
  suscripcionVigente,
} from "../telegram-bot/suscripcion.ts";

export interface Datos {
  /** Chat dueño del código. Lo borra en la misma operación: sirve una sola vez. */
  usarCodigo(huella: string): Promise<string | null>;
  chatDeGoogle(googleId: string): Promise<string | null>;
  vincularGoogle(googleId: string, chatId: string): Promise<void>;
  quitarGoogle(chatId: string): Promise<void>;
  tieneGoogle(chatId: string): Promise<boolean>;
  usuario(chatId: string): Promise<Fila | null>;
  suscripcion(chatId: string): Promise<Fila | null>;
  pagos(chatId: string): Promise<Fila[]>;
  /** Registra un pago por verificar. null si ese código de operación ya se usó. */
  crearPago(chatId: string, concepto: string, monto: number, codigo: string): Promise<string | null>;
  documentos(chatId: string): Promise<Fila[]>;
  documento(chatId: string, id: string): Promise<Fila | null>;
  /** Guarda el PDF, lo deja por analizar y avisa al analizador. */
  crearDocumento(chatId: string, nombre: string, pdf: Uint8Array, huella: string, anterior: string | null): Promise<string>;
  /** Un POES de esta cuenta con el mismo archivo y un análisis que sirve. */
  repetido(chatId: string, huella: string): Promise<Fila | null>;
  /** false si alguien guardó otro avance desde `previo` (avance_en): no se pisa. */
  guardarAvance(chatId: string, id: string, avance: Fila, previo: string | null): Promise<boolean>;
  /** Todos los de la cuenta: hacen falta para el límite de espacio. */
  sustentos(chatId: string): Promise<Fila[]>;
  guardarSustento(fila: Fila, bytes: Uint8Array, mime: string): Promise<void>;
  quitarSustento(chatId: string, fila: Fila): Promise<void>;
  textoPagina(chatId: string, id: string, numero: number): Promise<string | null>;
  /** Todas las páginas del manual, para armar el corregido. */
  textoCompleto(chatId: string, id: string): Promise<string[] | null>;
  /** Datos del establecimiento y desde cuándo valen las sesiones. */
  perfil(chatId: string): Promise<Fila | null>;
  guardarPerfil(chatId: string, cambios: Fila): Promise<void>;
  /** Vigencia y enlace de las normas citadas. */
  vigencias(claves: string[]): Promise<Fila[]>;
  baseLegal(): Promise<Fila[]>;
  normasFaltantes(): Promise<Fila[]>;
  enlaceArchivo(ruta: string, bucket?: "sustentos"): Promise<string | null>;
  /** Reemplaza la que hubiera de ese mismo origen. */
  guardarCaptura(pagoId: string, origen: Origen, bytes: Uint8Array): Promise<void>;
  enlaceCaptura(pagoId: string, origen: Origen): Promise<string | null>;
  alertas(busqueda: string, desde: number, hasta: number): Promise<Pagina>;
  alerta(clave: string): Promise<{ fila: Fila; texto: string } | null>;
  normas(busqueda: string, estado: string, desde: number, hasta: number): Promise<Pagina>;
}

export type Dependencias = {
  secretoSesion: string;
  /** Client ID de Google. Vacío: esa entrada queda apagada. */
  clienteGoogle: string;
  origenes: string[];
  datos: Datos;
  admin: Administracion;
  hoy: () => string;
  /** Durante la prueba, únicas cuentas que entran. null: entra cualquier usuario activo. */
  soloCuentas: string[] | null;
  /** Cuentas sin tope de POES por día, igual que en el bot. */
  administradores: string[];
  /** Cuenta que recibe los pagos. null: el pago se coordina en Telegram. */
  yape: { numero: string; titular: string } | null;
  /** Mensaje de Telegram a los administradores. No falla: el pago ya quedó registrado. */
  avisarAdministradores: (texto: string, teclado?: Fila) => Promise<void>;
  /** Mensaje de Telegram a la persona. No falla. */
  avisarPersona: (chatId: string, texto: string) => Promise<void>;
  verificarGoogle?: typeof idDeGoogle;
};

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
const ESTADOS_NORMA = ["vigente", "modificada", "derogada", "derogada_parcialmente", "suspendida", "proyecto", "sin_verificar"];
const MAX_TEXTO = 4000;
const MAX_EN_BLOQUE = 300;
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
            "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
            "Access-Control-Max-Age": "3600",
          }
          : {}),
      },
    });
  const error = (estado: number, mensaje: string) => responder(estado, { error: mensaje });

  if (request.method === "OPTIONS") return responder(permitido ? 204 : 403, null);
  if (!permitido) return error(403, "Origen no permitido");
  if (dep.secretoSesion.length < LARGO_MINIMO_SECRETO) return error(503, "La web aún no está configurada");

  const url = new URL(request.url);
  const ruta = url.pathname.replace(/^.*?\/web-api(?=\/|$)/, "").split("/").filter(Boolean);

  try {
    if (request.method === "POST" && ruta.length === 1 && (ruta[0] === "sesion" || ruta[0] === "google")) {
      const cuerpo = await leerCuerpo(request);
      if (!cuerpo) return error(400, "Pedido incompleto");
      return await (ruta[0] === "sesion" ? entrarConCodigo : entrarConGoogle)(cuerpo, dep, responder, error);
    }
    if (ruta[0] === "admin") return await atenderAdmin(request, url, ruta, origen, dep, responder, error);
    const quitaGoogle = request.method === "DELETE" && ruta.length === 1 && ruta[0] === "google";
    const marca = request.method === "POST" && ruta.length === 3 && ruta[0] === "documentos" && ruta[2] === "avance";
    const enSustentos = ruta[0] === "documentos" && ruta[2] === "sustentos";
    const sube = request.method === "POST" && enSustentos && ruta.length === 3;
    const paga = request.method === "POST" && ruta.length === 3 && ruta[0] === "documentos" && ruta[2] === "pago";
    const nuevo = request.method === "POST" && ruta.length === 1 && ruta[0] === "documentos";
    const quita = request.method === "DELETE" && enSustentos && ruta.length === 4;
    const enCuenta = request.method === "POST" && ruta.length === 2 && ruta[0] === "cuenta" ? ruta[1] : "";
    const cuentaValida = ["perfil", "cerrar-sesiones", "pago"].includes(enCuenta);
    const captura = request.method === "POST" && ruta.length === 4 && ruta[0] === "cuenta" && ruta[1] === "pago" && ruta[3] === "captura";
    if (request.method !== "GET" && !cuentaValida && !quitaGoogle && !marca && !sube && !quita && !nuevo && !paga && !captura) return error(405, "Método no permitido");

    const sesion = await leerSesion(request.headers.get("Authorization"), dep.secretoSesion);
    if (!sesion) return error(401, "Tu sesión terminó. Vuelve a entrar.");
    const chatId = sesion.sujeto;
    if (!cuentaPermitida(dep, chatId)) return error(401, AVISO_PRUEBA);
    // Se comprueba en cada pedido: una cuenta dada de baja pierde el acceso al momento.
    const [usuario, perfil] = await Promise.all([dep.datos.usuario(chatId), dep.datos.perfil(chatId)]);
    if (!usuario) return error(401, "Tu cuenta ya no está activa en el bot.");
    if (perfil?.sesiones_desde && sesion.emitido * 1000 < Date.parse(perfil.sesiones_desde)) {
      return error(401, "Cerraste tus sesiones. Vuelve a entrar.");
    }
    if (enCuenta === "perfil") {
      const nuevo = leerPerfil(await leerCuerpo(request));
      if (typeof nuevo === "string") return error(400, nuevo);
      await dep.datos.guardarPerfil(chatId, nuevo);
      if (nuevo.microempresa !== undefined && nuevo.microempresa !== (perfil?.microempresa ?? null)) {
        await recontar(dep, chatId, nuevo.microempresa);
      }
      return responder(200, vistaPerfil({ ...perfil, ...nuevo }));
    }
    if (enCuenta === "cerrar-sesiones") {
      await dep.datos.guardarPerfil(chatId, { sesiones_desde: new Date().toISOString() });
      return responder(200, { cerradas: true });
    }
    if (enCuenta === "pago") return await pagarPlan(request, dep, chatId, usuario, responder, error);
    if (captura) {
      // Solo de un pago propio que aún se esté verificando.
      const pago = (await dep.datos.pagos(chatId)).find((p) => p.id === ruta[2]);
      if (!pago) return error(404, "No encontramos ese pago.");
      if (pago.estado !== "pendiente") return error(409, "Ese pago ya fue revisado.");
      const bytes = await leerCaptura(request, error);
      if (bytes instanceof Response) return bytes;
      await dep.datos.guardarCaptura(pago.id, "cliente", bytes);
      return responder(200, { captura: true });
    }
    if (quitaGoogle) {
      await dep.datos.quitarGoogle(chatId);
      return responder(200, { google: false });
    }

    const [recurso, id, sub, extra] = ruta;
    const pagina = Math.min(Math.max(Math.trunc(Number(url.searchParams.get("pagina"))) || 1, 1), 500);
    const desde = (pagina - 1) * POR_PAGINA;
    const q = limpiarBusqueda(url.searchParams.get("q"));

    if (recurso === "cuenta" && ruta.length === 1) {
      const [suscripcion, pagos, google] = await Promise.all([
        dep.datos.suscripcion(chatId),
        dep.datos.pagos(chatId),
        dep.datos.tieneGoogle(chatId),
      ]);
      const vigente = planPagado(suscripcion, dep.hoy());
      return responder(200, {
        nombre: usuario.nombre ?? null,
        // Solo el final: basta para reconocer la cuenta.
        telefono: usuario.telefono ? `•••${String(usuario.telefono).slice(-3)}` : null,
        administrador: dep.administradores.includes(chatId),
        perfil: vistaPerfil(perfil),
        google,
        plan: vigente ? NOMBRES_PLAN[suscripcion!.nivel] ?? suscripcion!.nivel : null,
        plan_clave: vigente ? suscripcion!.nivel : null,
        // Lo que tuvo y ya terminó, para ofrecer renovarlo.
        plan_vencido: !vigente && Object.hasOwn(NOMBRES_PLAN, suscripcion?.nivel ?? "") ? suscripcion!.nivel : null,
        vencio: vigente ? null : suscripcion?.fecha_fin ?? null,
        yape: dep.yape,
        plan_vence: vigente ? suscripcion!.fecha_fin : null,
        prueba: usuario.prueba_estado ?? null,
        pagos: pagos.map((p) => ({
          id: p.id,
          captura: Boolean(p.captura_cliente),
          concepto: conceptoPago(String(p.nivel ?? "")),
          monto: Number(p.monto_esperado),
          operacion: p.codigo_operacion,
          estado: p.estado,
          fecha: p.creado_at,
        })),
      });
    }

    if (recurso === "documentos") {
      if (nuevo) return await subirDocumento(request, url, dep, chatId, responder, error);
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
      if (sub === "texto" && ruta.length === 3) {
        const paginas = fila.estado === "revisado" ? await dep.datos.textoCompleto(chatId, id) : null;
        return paginas ? responder(200, { paginas }) : error(404, "El texto de este manual no está disponible");
      }
      if (marca) {
        const cuerpo = await leerCuerpo(request);
        // Una observación con su texto, o varias a la vez.
        const pedidas: unknown = cuerpo?.observaciones ?? [cuerpo?.observacion];
        const estado = cuerpo?.estado;
        const hallazgos = fila.reporte_ia?.hallazgos;
        if (!Array.isArray(pedidas) || !pedidas.length || pedidas.length > MAX_EN_BLOQUE || !ESTADOS_OBSERVACION.includes(estado)) {
          return error(400, "Pedido incompleto");
        }
        if (fila.estado !== "revisado" || !pedidas.every((i) => Number.isInteger(i) && hallazgos?.[i])) {
          return error(404, "No encontramos esa observación");
        }
        const indices = pedidas as number[];
        const escrito = typeof cuerpo?.texto === "string" ? cuerpo.texto.replace(/\r/g, "").trim() : null;
        if (escrito !== null && (indices.length > 1 || !escrito || escrito.length > MAX_TEXTO)) {
          return error(400, `Escribe el texto corregido. El máximo es ${MAX_TEXTO} caracteres.`);
        }
        // En bloque se usan los textos propuestos, salvo los que quedaron cortados.
        const propuesto = (i: number) => {
          const sugerido = hallazgos[i].texto_sugerido;
          return typeof sugerido === "string" && sugerido.trim() && !textoCortado(sugerido) ? sugerido : null;
        };
        const usables = cuerpo?.propuestos === true ? indices.filter(propuesto) : indices;
        // Con dos equipos a la vez se vuelve a leer, para no borrar lo que marcó el otro.
        let actual: Fila | null = fila;
        for (let intento = 0; actual && intento < 4; intento++) {
          const web = { ...actual.avance?.web };
          const textos = { ...actual.avance?.textos };
          for (const i of usables) {
            if (estado === "pendiente") delete web[i];
            else web[i] = estado;
            // Lo que vuelve a pendiente o no aplica no entra al manual corregido.
            if (estado === "pendiente" || estado === "no_aplica") delete textos[i];
            if (escrito !== null) textos[i] = escrito;
            else if (cuerpo?.propuestos === true) textos[i] = propuesto(i);
            else if (cuerpo?.sin_texto === true) delete textos[i];
          }
          const avance = { ...actual.avance, web, textos };
          // Se relee en cada intento: el perfil pudo cambiar mientras se guardaba.
          const micro = (await dep.datos.perfil(chatId))?.microempresa ?? null;
          const { total, levantadas } = resumenAvance(actual.reporte_ia, avance, micro);
          if (await dep.datos.guardarAvance(chatId, id, { ...avance, resumen: { total, levantadas } }, actual.avance_en ?? null)) {
            return responder(200, { cambios: usables.map((i) => ({ observacion: i, estado, texto: textos[i] ?? null })) });
          }
          actual = await dep.datos.documento(chatId, id);
        }
        return error(409, "Tu avance cambió en otro equipo. Recarga la página e intenta de nuevo.");
      }
      if (paga) return await reportarPago(request, dep, chatId, fila, usuario, responder, error);
      if (sube) return await subirSustento(request, url, dep, chatId, fila, responder, error);
      if (sub === "sustentos" && ruta.length === 4) {
        const sustento = (await dep.datos.sustentos(chatId)).find((s) => s.id === extra && s.poes_id === fila.id);
        if (!sustento) return error(404, "No encontramos ese archivo");
        if (quita) {
          await dep.datos.quitarSustento(chatId, sustento);
          return responder(200, { id: extra });
        }
        const enlace = await dep.datos.enlaceArchivo(sustento.ruta, "sustentos");
        return enlace ? responder(200, { enlace }) : error(404, "Ese archivo no está disponible");
      }
      if (ruta.length === 2) {
        const sustentos = fila.estado === "revisado" ? await dep.datos.sustentos(chatId) : [];
        const pagos = fila.estado === "cotizado" ? await pagosDe(dep, chatId, fila) : [];
        const porVerificar = pagos.some((p) => p.estado === "pendiente");
        const previa = fila.igual_a ?? fila.anterior_id;
        const anterior = previa ? await dep.datos.documento(chatId, previa) : null;
        const citadas = fila.estado === "revisado"
          ? [...new Set<string>((fila.reporte_ia?.hallazgos ?? []).map((h: Fila) => h.norma_ref).filter(Boolean))]
          : [];
        const detalle = vistaDetalle(fila, anterior, citadas.length ? await dep.datos.vigencias(citadas) : [], perfil?.microempresa ?? null);
        return responder(200, {
          ...detalle,
          pago_en_verificacion: porVerificar,
          // El más reciente va primero.
          pago_rechazado: !porVerificar && pagos[0]?.estado === "rechazado",
          yape: detalle.revisable && detalle.precio && !porVerificar ? dep.yape : null,
          sustentos: sustentos.filter((s) => s.poes_id === fila.id).map(vistaSustento),
        });
      }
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

    if (recurso === "normas" && ruta.length === 2 && id === "resumen") {
      return responder(200, resumenNormas(await dep.datos.baseLegal()));
    }
    if (recurso === "base-legal" && ruta.length === 1) {
      if (!dep.administradores.includes(chatId)) return error(404, "No existe");
      const [filas, faltantes] = await Promise.all([dep.datos.baseLegal(), dep.datos.normasFaltantes()]);
      return responder(200, vistaBaseLegal(filas, faltantes));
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

/** Lo que falta levantar cambia con el perfil: actualiza los totales que muestran las listas. */
async function recontar(dep: Dependencias, chatId: string, microempresa: boolean | null): Promise<void> {
  const empezados = (await dep.datos.documentos(chatId)).filter((d) => d.estado === "revisado" && d.resumen);
  for (const { id } of empezados) {
    // Si alguien guarda a la vez, se vuelve a leer y a contar.
    for (let intento = 0; intento < 4; intento++) {
      const fila = await dep.datos.documento(chatId, id);
      if (!fila) break;
      const { total, levantadas } = resumenAvance(fila.reporte_ia, fila.avance, microempresa);
      if (await dep.datos.guardarAvance(chatId, id, { ...fila.avance, resumen: { total, levantadas } }, fila.avance_en ?? null)) break;
    }
  }
}

const pagosDe = async (dep: Dependencias, chatId: string, fila: Fila) =>
  (await dep.datos.pagos(chatId)).filter((p) => p.nivel === conceptoPoes(fila.id));

/** Lo mismo que /pague en el bot: queda por verificar y un administrador lo confirma en Telegram. */
async function reportarPago(
  request: Request, dep: Dependencias, chatId: string, fila: Fila, usuario: Fila, responder: Responder, error: Rechazar,
): Promise<Response> {
  const codigo = normalizarCodigoOperacion(String((await leerCuerpo(request))?.operacion ?? ""));
  if (!codigo) return error(400, "Escribe el número de operación que te muestra Yape. Solo números, de 6 a 20 cifras.");
  // El monto sale de la cotización guardada, nunca de lo que envía el navegador.
  const { revisable, precio } = vistaDetalle(fila);
  if (!revisable || !precio) return error(409, "Esta revisión ya no está por pagar. Recarga la página para ver su estado.");
  if ((await pagosDe(dep, chatId, fila)).some((p) => p.estado === "pendiente")) {
    return error(409, "Ya recibimos tu pago de esta revisión. No pagues de nuevo.");
  }
  const id = await dep.datos.crearPago(chatId, conceptoPoes(fila.id), precio, codigo);
  if (!id) {
    await dep.avisarAdministradores(avisoCodigoRepetido(chatId, codigo));
    return error(409, "Ese número de operación ya fue registrado antes. Revísalo o escríbenos por Telegram.");
  }
  const aviso = avisoDePago({ id, chatId, codigo }, usuario, `${descripcionPoes(fila.file_name, precio)}\nReportado desde la web`);
  await dep.avisarAdministradores(aviso.texto, aviso.teclado);
  return responder(200, { pago_en_verificacion: true, pago: id });
}

/** true con un plan de pago sin vencer. El nivel "gratis" no cuenta: el bot no le usa recargas. */
const planPagado = (suscripcion: Fila | null, hoy: string) =>
  Object.hasOwn(NOMBRES_PLAN, suscripcion?.nivel ?? "") && suscripcionVigente(suscripcion as never, hoy);

/** Un plan por 30 días o una recarga. Igual que /suscribirme y /recargar en el bot. */
async function pagarPlan(
  request: Request, dep: Dependencias, chatId: string, usuario: Fila, responder: Responder, error: Rechazar,
): Promise<Response> {
  const cuerpo = await leerCuerpo(request);
  const que = String(cuerpo?.concepto ?? "");
  const recarga = que === "recarga";
  if (!recarga && !Object.hasOwn(NOMBRES_PLAN, que)) return error(400, "Elige un plan de la lista.");
  const codigo = normalizarCodigoOperacion(String(cuerpo?.operacion ?? ""));
  if (!codigo) return error(400, "Escribe el número de operación que te muestra Yape. Solo números, de 6 a 20 cifras.");
  if (recarga && !planPagado(await dep.datos.suscripcion(chatId), dep.hoy())) {
    return error(409, "Las recargas son para quienes tienen un plan activo.");
  }
  const concepto = recarga ? conceptoRecarga(RECARGA_CONSULTAS) : que;
  const mismo = (nivel: string) => recarga ? nivel === concepto : Object.hasOwn(NOMBRES_PLAN, nivel);
  if ((await dep.datos.pagos(chatId)).some((p) => p.estado === "pendiente" && mismo(p.nivel))) {
    return error(409, "Ya recibimos un pago tuyo y lo estamos verificando. No pagues de nuevo.");
  }
  // El monto lo pone el servidor, nunca el navegador.
  const monto = recarga ? RECARGA_PRECIO : NIVEL_PRECIOS[que];
  const id = await dep.datos.crearPago(chatId, concepto, monto, codigo);
  if (!id) {
    await dep.avisarAdministradores(avisoCodigoRepetido(chatId, codigo));
    return error(409, "Ese número de operación ya fue registrado antes. Revísalo o escríbenos por Telegram.");
  }
  const aviso = avisoDePago({ id, chatId, codigo }, usuario, `<b>${conceptoPago(concepto)}</b> (S/${monto})\nReportado desde la web`);
  await dep.avisarAdministradores(aviso.texto, aviso.teclado);
  return responder(200, { pago_en_verificacion: true, pago: id });
}

async function subirDocumento(
  request: Request, url: URL, dep: Dependencias, chatId: string, responder: Responder, error: Rechazar,
): Promise<Response> {
  const pdf = await leerArchivo(request, POES_MAX_BYTES);
  if (!pdf) return error(413, `El PDF pesa más de ${POES_MAX_BYTES / (1024 * 1024)} MB. Sube uno más liviano.`);
  const tipo = tipoDeArchivo(pdf);
  if (tipo?.extension !== "pdf") return error(415, "Tu manual debe estar en PDF.");

  // Antes que el tope diario: mostrar lo que ya existe no gasta nada.
  const huella = await huellaArchivo(pdf);
  const repetido = await dep.datos.repetido(chatId, huella);
  if (repetido) return responder(200, { id: repetido.id, repetido: true });

  if (!dep.administradores.includes(chatId)) {
    const ayer = Date.now() - 24 * 60 * 60 * 1000;
    const recientes = (await dep.datos.documentos(chatId)).filter((d) => Date.parse(d.created_at) >= ayer);
    if (recientes.length >= POES_MAX_POR_DIA) {
      return error(409, `Llegaste al máximo de ${POES_MAX_POR_DIA} POES por día. Vuelve a intentarlo mañana.`);
    }
  }
  const nombre = limpiarNombre(url.searchParams.get("nombre"), tipo);
  // Versión corregida de un manual ya revisado: se compara con ese, aunque cambie el nombre.
  const pedida = url.searchParams.get("corrige") ?? "";
  const previa = UUID.test(pedida) ? await dep.datos.documento(chatId, pedida) : null;
  const anterior = previa?.estado === "revisado" ? previa.id : null;
  return responder(200, { id: await dep.datos.crearDocumento(chatId, nombre, pdf, huella, anterior), repetido: false });
}

async function subirSustento(
  request: Request, url: URL, dep: Dependencias, chatId: string, fila: Fila, responder: Responder, error: Rechazar,
): Promise<Response> {
  const pedida = url.searchParams.get("observacion") ?? "";
  const observacion = /^\d{1,5}$/.test(pedida) ? Number(pedida) : -1;
  if (fila.estado !== "revisado" || !fila.reporte_ia?.hallazgos?.[observacion]) return error(404, "No encontramos esa observación");

  const grande = "El archivo pesa más de 10 MB. Comprime el PDF o sube solo las páginas necesarias.";
  const bytes = await leerArchivo(request, MAX_ARCHIVO);
  if (!bytes) return error(413, grande);
  const tipo = tipoDeArchivo(bytes);
  if (!tipo) return error(415, "Solo se aceptan archivos PDF o fotos.");

  const previos = await dep.datos.sustentos(chatId);
  if (previos.filter((s) => s.poes_id === fila.id && s.observacion === observacion).length >= MAX_POR_OBSERVACION) {
    return error(409, `Esta observación ya tiene ${MAX_POR_OBSERVACION} archivos. Quita uno para subir otro.`);
  }
  if (previos.reduce((suma, s) => suma + s.bytes, bytes.length) > MAX_POR_CUENTA) {
    return error(409, "Llegaste al espacio máximo de tu cuenta (50 MB). Quita archivos que ya no necesites.");
  }

  const id = crypto.randomUUID();
  const sustento = {
    id,
    poes_id: fila.id,
    chat_id: chatId,
    observacion,
    nombre: limpiarNombre(url.searchParams.get("nombre"), tipo),
    ruta: `${chatId}/${fila.id}/${id}.${tipo.extension}`,
    bytes: bytes.length,
    creado_en: new Date().toISOString(),
  };
  await dep.datos.guardarSustento(sustento, bytes, tipo.mime);
  return responder(200, vistaSustento(sustento));
}

/** El aviso deja ver a la dueña o el dueño de la cuenta si entró otra persona. */
async function abrirSesion(chatId: string, dep: Dependencias, responder: Responder): Promise<Response> {
  const hora = new Intl.DateTimeFormat("es-PE", { timeZone: "America/Lima", dateStyle: "short", timeStyle: "short" }).format(new Date());
  await dep.avisarPersona(
    chatId,
    `🔐 Entraste a RegAlert en la web (${hora}, hora de Lima).\n\nSi no fuiste tú, pide un código con /web, entra y toca ` +
      "<b>Mi cuenta</b>, <b>Cerrar en todos los equipos</b>. Nunca compartas tus códigos.",
  );
  return responder(200, { token: await crearSesion(chatId, dep.secretoSesion) });
}

async function entrarConCodigo(cuerpo: Fila, dep: Dependencias, responder: Responder, error: Rechazar): Promise<Response> {
  // El vínculo se revisa antes: si venció, el código no se gasta.
  const googleId = cuerpo.vinculo ? await leerVinculo(String(cuerpo.vinculo), dep.secretoSesion) : null;
  if (cuerpo.vinculo && !googleId) return error(400, "La entrada con Google venció. Toca otra vez Continuar con Google.");

  const codigo = normalizarCodigoWeb(cuerpo.codigo);
  const chatId = codigo ? await dep.datos.usarCodigo(await huellaCodigoWeb(codigo)) : null;
  if (!chatId) return error(403, "Ese código no es válido o ya venció. Pide otro en el bot.");
  if (!cuentaPermitida(dep, chatId)) return error(403, AVISO_PRUEBA);
  if (!(await dep.datos.usuario(chatId))) return error(403, "Tu cuenta ya no está activa en el bot.");

  if (googleId) await dep.datos.vincularGoogle(googleId, chatId);
  return await abrirSesion(chatId, dep, responder);
}

async function entrarConGoogle(cuerpo: Fila, dep: Dependencias, responder: Responder, error: Rechazar): Promise<Response> {
  if (!dep.clienteGoogle) return error(404, "La entrada con Google no está activa");
  const googleId = await (dep.verificarGoogle ?? idDeGoogle)(
    String(cuerpo.id_token ?? ""), dep.clienteGoogle, String(cuerpo.nonce ?? ""),
  );
  if (!googleId) return error(403, "No pudimos confirmar tu cuenta de Google. Intenta de nuevo.");

  const chatId = await dep.datos.chatDeGoogle(googleId);
  // Primera vez: falta demostrar con un código del bot de quién son los documentos.
  if (!chatId) return responder(200, { vinculo: await crearVinculo(googleId, dep.secretoSesion) });
  if (!cuentaPermitida(dep, chatId)) return error(403, AVISO_PRUEBA);
  if (!(await dep.datos.usuario(chatId))) return error(403, "Tu cuenta ya no está activa en el bot.");
  return await abrirSesion(chatId, dep, responder);
}
