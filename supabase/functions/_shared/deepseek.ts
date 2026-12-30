/** Modelo de DeepSeek que usan todas las funciones.
 *
 * `deepseek-chat` era un alias que DeepSeek anunció retirar; hoy apunta a
 * `deepseek-flash` sin razonamiento. `deepseek-flash` razona por defecto, lo
 * que gastaría el límite de tokens antes de responder: por eso se desactiva.
 * https://api-docs.deepseek.com/guides/thinking_mode/ */
export const MODELO_DEEPSEEK = {
  model: "deepseek-flash",
  thinking: { type: "disabled" },
} as const;
