// Prepara en el teléfono lo que se sube como sustento: un PDF tal cual o una foto
// reducida a JPEG, que pesa menos y ya no lleva la ubicación ni otros datos ocultos.
const MAX_ARCHIVO = 10 * 1024 * 1024;
const LADO_MAXIMO = 2200;
const LADO_MINIMO = 900;

export async function prepararArchivo(archivo) {
  if (archivo.type === "application/pdf" || /\.pdf$/i.test(archivo.name)) {
    if (archivo.size > MAX_ARCHIVO) throw new Error("El PDF pesa más de 10 MB. Comprímelo o sube solo las páginas necesarias.");
    return { archivo, nombre: archivo.name };
  }
  let foto;
  try {
    foto = await createImageBitmap(archivo);
  } catch {
    throw new Error("No pudimos leer ese archivo. Sube un PDF o una foto en JPG o PNG.");
  }
  const lado = Math.max(foto.width, foto.height);
  if (lado < LADO_MINIMO) throw new Error("La foto es muy pequeña y no se leería. Toma una nueva, de cerca y con buena luz.");
  const escala = Math.min(1, LADO_MAXIMO / lado);
  const lienzo = Object.assign(document.createElement("canvas"), {
    width: Math.round(foto.width * escala), height: Math.round(foto.height * escala),
  });
  const pincel = lienzo.getContext("2d");
  // Un PNG transparente quedaría con fondo negro.
  pincel.fillStyle = "#fff";
  pincel.fillRect(0, 0, lienzo.width, lienzo.height);
  pincel.drawImage(foto, 0, 0, lienzo.width, lienzo.height);
  foto.close();
  const reducida = await new Promise((listo) => lienzo.toBlob(listo, "image/jpeg", 0.82));
  if (!reducida) throw new Error("No pudimos preparar la foto. Intenta con otra.");
  return { archivo: reducida, nombre: archivo.name.replace(/\.\w+$/, "") + ".jpg" };
}
