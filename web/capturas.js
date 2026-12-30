// Captura de Yape de un pago: se reduce en el equipo antes de subirla.
import { prepararArchivo } from "./archivos.js";
import { cambiarArchivo, ErrorApi } from "./sesion.js";

/** La foto lista para subir. Lanza un error con el motivo si no sirve. */
export async function prepararCaptura(archivo) {
  if (!archivo.type.startsWith("image/")) throw new ErrorApi(0, "La captura debe ser una foto (JPG o PNG).");
  try {
    return (await prepararArchivo(archivo)).archivo;
  } catch (error) {
    throw new ErrorApi(0, error.message);
  }
}

export const subirCaptura = (pagoId, foto) => cambiarArchivo("POST", `/cuenta/pago/${encodeURIComponent(pagoId)}/captura`, foto);

/** El botón que abre la galería. `datos` dice a qué pago va. */
export const botonCaptura = (texto, datos) =>
  `<label class="boton">${texto}<input class="oculto" type="file" accept="image/*" ${datos}></label>`;
