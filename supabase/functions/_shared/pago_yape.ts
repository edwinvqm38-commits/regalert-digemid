/** Aviso a los administradores de un pago por Yape. Lo usan el bot (/pague) y la web,
 * para que ambos lleguen igual y con los mismos botones. */
const escapar = (texto: string) => texto.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

export function avisoDePago(
  pago: { id: string; chatId: string; codigo: string },
  usuario: { nombre?: string | null; telefono?: string | null } | null,
  /** Ya en HTML. */
  descripcion: string,
) {
  return {
    texto: `💰 <b>Nuevo pago Yape reportado</b>\n\nNombre: ${escapar(usuario?.nombre || "Usuario")}\n` +
      `Teléfono: ${escapar(usuario?.telefono ?? "sin dato")}\nchat_id: <code>${escapar(pago.chatId)}</code>\n${descripcion}\n` +
      `Código de operación: <code>${escapar(pago.codigo)}</code>\n\n` +
      "Verifica en tu Yape que el código y el monto coincidan antes de confirmar.",
    teclado: {
      inline_keyboard: [[
        { text: "✅ Confirmar pago", callback_data: `pago:confirmar:${pago.id}` },
        { text: "❌ Rechazar", callback_data: `pago:rechazar:${pago.id}` },
      ]],
    },
  };
}

export const avisoCodigoRepetido = (chatId: string, codigo: string) =>
  `⚠️ <b>Código de operación repetido</b>\n\nchat_id <code>${escapar(chatId)}</code> reportó el código ` +
  `<code>${escapar(codigo)}</code>, que ya estaba registrado. Revisa si es un intento de reusar/compartir un pago.`;

export const descripcionPoes = (nombre: string, monto: number) =>
  `Revisión de POES: <b>${escapar(nombre)}</b> (S/${monto.toFixed(2)}, pago único)`;
