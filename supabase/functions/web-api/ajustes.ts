/** Ajustes públicos de la web. Las claves van en los secretos de Supabase. */

/** Client ID de Google. Vacío: la entrada con Google queda apagada. */
export const CLIENTE_GOOGLE = "";

/** Direcciones exactas de la página, sin `/` al final. Ninguna otra puede usar la función. */
export const ORIGENES: string[] = ["https://regalert-digemid.pages.dev"];

/** Mientras sea true, solo entran las cuentas de ADMIN_CHAT_IDS. También lo lee el bot. */
export const EN_PRUEBA = true;
