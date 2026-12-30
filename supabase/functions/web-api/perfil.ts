/** Datos del establecimiento que la persona registra en Mi cuenta. */
// deno-lint-ignore no-explicit-any
type Fila = Record<string, any>;

const LARGOS: Record<string, number> = {
  botica: 120, ruc: 11, direccion: 160, distrito: 80, director_tecnico: 120, colegiatura: 12,
};

/** El RUC peruano lleva un dígito de control: detecta un número mal copiado. */
export function rucValido(ruc: string): boolean {
  if (!/^(10|15|16|17|20)\d{9}$/.test(ruc)) return false;
  const pesos = [5, 4, 3, 2, 7, 6, 5, 4, 3, 2];
  const suma = pesos.reduce((total, peso, i) => total + peso * Number(ruc[i]), 0);
  return (11 - (suma % 11)) % 10 === Number(ruc[10]);
}

export const vistaPerfil = (fila: Fila | null): Fila => ({
  ...Object.fromEntries(Object.keys(LARGOS).map((campo) => [campo, fila?.[campo] ?? null])),
  /** null: aún no lo indica. */
  microempresa: fila?.microempresa === true ? "si" : fila?.microempresa === false ? "no" : null,
});

/** Lo que se guarda, o el mensaje de lo que hay que corregir. */
export function leerPerfil(cuerpo: Fila | null): Fila | string {
  if (!cuerpo) return "Pedido incompleto";
  const perfil: Fila = {};
  for (const [campo, largo] of Object.entries(LARGOS)) {
    const valor = String(cuerpo[campo] ?? "").normalize("NFC").replace(/\p{Cc}/gu, " ").replace(/\s+/g, " ").trim();
    if (valor.length > largo) return `Un dato es demasiado largo. El máximo es ${largo} caracteres.`;
    perfil[campo] = valor || null;
  }
  if (perfil.ruc && !rucValido(perfil.ruc)) return "Ese RUC no es válido. Revisa los 11 números.";
  if (perfil.colegiatura && !/^\d{3,12}$/.test(perfil.colegiatura)) return "El número de colegiatura solo lleva números.";
  // Una página abierta antes de este cambio no lo envía: se conserva lo guardado.
  if (cuerpo.microempresa !== undefined) {
    perfil.microempresa = cuerpo.microempresa === "si" ? true : cuerpo.microempresa === "no" ? false : null;
  }
  return perfil;
}
