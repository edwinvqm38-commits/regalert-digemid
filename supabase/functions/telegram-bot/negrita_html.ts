export function escapeHtml(value: unknown): string {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;");
}

/** Formatea la negrita que el modelo puede haber usado, en cualquiera de
 * los dos formatos (HTML real <b>texto</b> o markdown **texto**), y escapa
 * todo lo demas por seguridad.
 *
 * El modelo a veces envuelve TODO el resumen en <b> y ADEMAS envuelve un
 * termino clave adentro en su propio <b> anidado (HTML invalido: un <b>
 * dentro de otro <b> no tiene sentido, pero el modelo lo escribe igual
 * porque el prompt solo pide "usa <b> para el resumen" Y "usa <b> para
 * terminos clave" sin aclarar que no se combinen). Confirmado en produccion
 * con "<b>La <b>RM-727-2025/MINSA</b> no contiene ninguna tabla...</b>":
 * un simple regex de a-o-b <b>...<\/b> empareja el <b> exterior con el
 * primer <\/b> que encuentra (el del <b> interior), dejando el <\/b>
 * exterior suelto como texto literal. Por eso esto colapsa cualquier nivel
 * de anidamiento a un solo par <b>...</b> en vez de emparejar por regex. */
export function formatConsultaAnswer(rawAnswer: string): string {
  // Fase 1: markdown **texto** -> <b>texto</b> reales (sin escapar todavia;
  // puede introducir mas anidamiento, la fase 2 lo colapsa igual).
  const conNegritaHtml = rawAnswer.replace(/\*\*([\s\S]+?)\*\*/g, "<b>$1</b>");

  // Fase 2: recorre el texto token por token (<b>, </b>, o cualquier otra
  // cosa) llevando la profundidad de anidamiento; solo emite el PRIMER <b>
  // que abre y el <\/b> que lo cierra a profundidad 0, todo lo demas
  // (aperturas/cierres anidados) se descarta sin emitir nada.
  const tokens = conNegritaHtml.split(/(<b>|<\/b>)/);
  let profundidad = 0;
  let resultado = "";

  for (const token of tokens) {
    if (token === "<b>") {
      if (profundidad === 0) resultado += "<b>";
      profundidad++;
      continue;
    }
    if (token === "</b>") {
      if (profundidad > 0) {
        profundidad--;
        if (profundidad === 0) resultado += "</b>";
      }
      continue;
    }
    resultado += escapeHtml(token);
  }

  // Si el modelo se olvido de cerrar la negrita, se cierra aqui en vez de
  // dejar el tag abierto y romper el resto del mensaje.
  if (profundidad > 0) resultado += "</b>";
  return resultado;
}
