/** Confirmacion de pagos y cambios de plan. La usan el bot (botones y comandos
 * de administrador) y el panel web, para que ambos hagan exactamente lo mismo.
 * Quien llama comprueba antes que `admin` sea un administrador. */
import {
  calcularFechaFinPago,
  consultasDeRecarga,
  DIAS_PLAN,
  poesIdDeConcepto,
} from "../telegram-bot/suscripcion.ts";

// Cliente de Supabase; se recibe para no crear otro y poder probar sin red.
// deno-lint-ignore no-explicit-any
type Db = any;

type ErrorDb = { message: string } | null;

export type ResultadoPlan = { fechaFin: string; error: ErrorDb };

export type ResultadoPago = {
  ok: boolean;
  /** Como quedo el pago; null si no existe o no se pudo leer. */
  estado: string | null;
  concepto: string | null;
  chatId: string | null;
  fechaFin: string;
  /** Resumen en HTML para el administrador. */
  mensaje: string;
};

const escapar = (texto: string) =>
  texto.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

function sumarDias(isoDate: string, dias: number): string {
  const [year, month, day] = isoDate.split("-").map(Number);
  return new Date(Date.UTC(year, month - 1, day + dias)).toISOString().slice(0, 10);
}

async function guardarSuscripcion(
  db: Db,
  chatId: string,
  nivel: string,
  fechaFin: string,
  hoy: string,
  metodoPago?: string,
): Promise<ResultadoPlan> {
  const { error } = await db.from("digemid_suscripciones").upsert(
    {
      telegram_chat_id: chatId,
      nivel,
      estado: "activo",
      fecha_inicio: hoy,
      fecha_fin: fechaFin,
      metodo_pago: metodoPago ?? null,
    },
    { onConflict: "telegram_chat_id" },
  );

  return { fechaFin, error };
}

/** Da un plan a mano por `dias` contados desde hoy. */
export function guardarPlan(
  db: Db,
  plan: { chatId: string; nivel: string; dias: number; hoy: string; metodoPago?: string },
): Promise<ResultadoPlan> {
  return guardarSuscripcion(db, plan.chatId, plan.nivel, sumarDias(plan.hoy, plan.dias), plan.hoy, plan.metodoPago);
}

/** Corta el plan de inmediato. */
export async function quitarPlan(db: Db, { chatId }: { chatId: string }): Promise<{ error: ErrorDb }> {
  const { error } = await db
    .from("digemid_suscripciones")
    .update({ estado: "cancelado" })
    .eq("telegram_chat_id", chatId);
  return { error };
}

/** Activa o renueva el plan de un pago confirmado (ver calcularFechaFinPago). */
async function activarPlanPagado(db: Db, chatId: string, nivel: string, hoy: string): Promise<ResultadoPlan> {
  const { data: actual, error } = await db
    .from("digemid_suscripciones")
    .select("nivel, estado, fecha_fin")
    .eq("telegram_chat_id", chatId)
    .maybeSingle();

  if (error) return { fechaFin: "", error };

  return await guardarSuscripcion(db, chatId, nivel, calcularFechaFinPago(actual, nivel, hoy, DIAS_PLAN), hoy, "yape");
}

/** Pago de un POES verificado: recien aqui se encola la revision con IA. Acepta
 * tambien "cancelado" porque el cliente pudo tocar Cancelar despues de pagar. */
async function confirmarPagoPoes(
  db: Db,
  chatId: string,
  poesId: string,
  iniciarRevision: () => Promise<unknown>,
): Promise<ErrorDb> {
  const { data: filas, error } = await db
    .from("digemid_poes")
    .update({ estado: "confirmado_ia", updated_at: new Date().toISOString() })
    .eq("id", poesId)
    .eq("chat_id", chatId)
    .in("estado", ["cotizado", "cancelado"])
    .select("id");

  if (error) return error;
  if (!filas?.length) {
    return { message: "ese POES ya fue pagado o no existe. Si es un pago doble, recházalo y devuelve el dinero." };
  }

  await iniciarRevision();
  return null;
}

/** Confirma o rechaza un pago pendiente, aplica lo comprado y avisa al cliente. */
export async function resolverPago(
  db: Db,
  opciones: {
    pagoId: string;
    aprobar: boolean;
    admin: string;
    hoy: string;
    /** Como pedir ayuda, para el aviso de rechazo (HTML). */
    soporte: string;
    avisarCliente: (chatId: string, texto: string) => Promise<unknown>;
    iniciarRevision: () => Promise<unknown>;
  },
): Promise<ResultadoPago> {
  const { pagoId, aprobar, admin, hoy } = opciones;
  const resultado: ResultadoPago = {
    ok: false,
    estado: null,
    concepto: null,
    chatId: null,
    fechaFin: "",
    mensaje: "",
  };
  const terminar = (mensaje: string, cambios: Partial<ResultadoPago> = {}) => ({ ...resultado, ...cambios, mensaje });

  const { data: pago, error: pagoError } = await db
    .from("digemid_pagos_yape")
    .select("id, chat_id, nivel, monto_esperado, estado")
    .eq("id", pagoId)
    .maybeSingle();

  if (pagoError || !pago) return terminar("⚠️ No encontré ese pago (¿ya fue procesado?).");

  resultado.concepto = pago.nivel;
  resultado.chatId = pago.chat_id;
  resultado.estado = pago.estado;

  if (pago.estado !== "pendiente") return terminar(`⚠️ Ese pago ya estaba <b>${escapar(pago.estado)}</b>.`);

  // Solo un clic puede sacar el pago de "pendiente": si dos administradores (o
  // un doble toque) llegan a la vez, el segundo no actualiza ninguna fila.
  const nuevoEstado = aprobar ? "confirmado" : "rechazado";
  const { data: tomados, error: tomarError } = await db
    .from("digemid_pagos_yape")
    .update({ estado: nuevoEstado, confirmado_at: new Date().toISOString(), confirmado_por: admin })
    .eq("id", pagoId)
    .eq("estado", "pendiente")
    .select("id");

  if (tomarError) {
    return terminar(`⚠️ No pude guardar el cambio, intenta de nuevo: ${escapar(tomarError.message)}`);
  }
  if (!tomados?.length) return terminar("⚠️ Ese pago ya fue procesado.", { estado: null });

  resultado.estado = nuevoEstado;

  // El aviso al cliente no debe impedir que el administrador vea el resultado.
  const avisar = async (texto: string): Promise<string> => {
    try {
      await opciones.avisarCliente(pago.chat_id, texto);
      return "";
    } catch (error) {
      console.error("AVISO_CLIENTE_ERROR:", error);
      return "\n\n⚠️ No pude avisarle al cliente por Telegram.";
    }
  };

  if (!aprobar) {
    // El próximo /pague corrige este mismo pago, también si se reportó desde la web.
    const { error: retomarError } = await db
      .from("digemid_bot_usuarios")
      .update({ pago_pendiente_nivel: pago.nivel })
      .eq("telegram_chat_id", pago.chat_id);
    if (retomarError) console.error("PAGO_RECHAZADO_RETOMAR_ERROR:", retomarError.message);

    const nota = await avisar(
      `⚠️ No pudimos verificar tu pago. Revisa el número de operación en Yape y envíalo con <code>/pague</code>, o ${opciones.soporte}.`,
    );
    return terminar(`❌ Pago rechazado.${nota}`, { ok: true });
  }

  const poesId = poesIdDeConcepto(pago.nivel);
  // Una recarga no activa nada: su saldo sale de los pagos confirmados.
  const recarga = consultasDeRecarga(pago.nivel);
  const { fechaFin, error } = recarga
    ? { fechaFin: "", error: null }
    : poesId
    ? { fechaFin: "", error: await confirmarPagoPoes(db, pago.chat_id, poesId, opciones.iniciarRevision) }
    : await activarPlanPagado(db, pago.chat_id, pago.nivel, hoy);

  if (error) {
    // Se devuelve a "pendiente" para que el mismo boton sirva para reintentar.
    const { error: revertirError } = await db
      .from("digemid_pagos_yape")
      .update({ estado: "pendiente", confirmado_at: null, confirmado_por: null })
      .eq("id", pagoId);

    return terminar(
      `⚠️ No se activó el pago: ${escapar(error.message)}\n\n` +
        (revertirError && poesId
          ? "Tampoco pude devolverlo a pendiente: revísalo en la tabla de pagos."
          : revertirError
          ? `Actívalo a mano con <code>/activar ${escapar(pago.chat_id)} ${escapar(pago.nivel)} ${DIAS_PLAN} yape</code>.`
          : "El pago sigue pendiente: toca <b>Confirmar pago</b> otra vez."),
      { estado: revertirError ? nuevoEstado : "pendiente" },
    );
  }

  await db
    .from("digemid_bot_usuarios")
    .update({ pago_pendiente_nivel: null })
    .eq("telegram_chat_id", pago.chat_id)
    .eq("pago_pendiente_nivel", pago.nivel);

  const chat = `<code>${escapar(pago.chat_id)}</code>`;

  if (recarga) {
    const nota = await avisar(
      `✅ Pago verificado. Sumamos <b>${recarga} consultas</b> a tu cuenta; se usan solo cuando se te acaba el cupo de tu plan.`,
    );
    return terminar(`✅ Recarga de ${recarga} consultas confirmada para ${chat}.${nota}`, { ok: true });
  }

  if (poesId) {
    const nota = await avisar("✅ Pago verificado. Estoy preparando la revisión de tu POES; te la mando en cuanto esté lista.");
    return terminar(`✅ Pago confirmado. La revisión del POES de ${chat} está en cola.${nota}`, { ok: true });
  }

  const nota = await avisar(
    `✅ ¡Tu plan <b>${escapar(pago.nivel)}</b> está activo hasta <b>${escapar(fechaFin)}</b>! Gracias por tu pago.`,
  );
  return terminar(
    `✅ Activado <b>${escapar(pago.nivel)}</b> para ${chat} hasta <b>${escapar(fechaFin)}</b>.${nota}`,
    { ok: true, fechaFin },
  );
}
