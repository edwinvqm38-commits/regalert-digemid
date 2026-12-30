# Web de RegAlert

La persona entra con su cuenta de Telegram y ve sus POES, las observaciones de la
revisión, las alertas y las normas. En un POES revisado marca cada observación como levantada,
por confirmar o no aplica. Puede subir un POES en la web o en el bot: es el mismo registro, los mismos
límites (`_shared/poes_entrada.ts`) y el mismo análisis, y el resultado llega a los dos. Para pagar, el botón abre el bot.

| Parte | Dónde | Qué hace |
|---|---|---|
| Página | `web/` | Sitio estático, sin compilación ni claves |
| Función | `supabase/functions/web-api/` | Comprueba la cuenta y entrega solo los datos de esa persona |
| Informe | `guardar_informe_pdf` en `scripts/poes_integracion.py` | Guarda el PDF de las revisiones nuevas en el bucket privado |

La portada ofrece una **demostración** sin entrar (`web/demo.js`): botica, manual y pagos inventados; las alertas y normas son públicas. No consulta la base. Los planes están en `web/planes.js` y una prueba falla si los nombres o precios dejan de coincidir con el bot. Las capturas de `web/imagenes/` salen de la demostración.

## Pago y observaciones

- El Yape se reporta en la web (`POST /documentos/:id/pago`) o en el bot con `/start poes_<id>` y `/pague`. Los dos dejan el pago por verificar y avisan igual a los administradores (`_shared/pago_yape.ts`). Un administrador confirma el pago y la revisión aparece en la web al terminar.
- Los planes de 30 días y la recarga se pagan en `#pagar/<plan>` (`POST /cuenta/pago`). El precio sale de `suscripcion.ts`, nunca del navegador, y no se acepta otro pago de plan mientras haya uno por verificar.
- No se ofrece ni se cobra la revisión de un análisis sin procedimientos reconocidos (`procedimientos_meta` vacío).
- El estado de las observaciones se guarda en `digemid_poes.avance.web`, por su posición en `reporte_ia.hallazgos`. Los códigos de `/poesavance` siguen en `lev`, `conf` y `na`. La siguiente revisión del mismo manual avisa si algo marcado como levantado sigue apareciendo.
- Un PDF repetido no se analiza ni se cobra: se reconoce por la huella del archivo al recibirlo y por la del texto al analizarlo (`2026_12_30_poes_repetidos.sql`). Un análisis fallido o sin procedimientos sí se puede repetir.
- Una versión nueva se enlaza con la última revisada del mismo manual (`anterior_id`), por nombre o con «Subir manual corregido», y se muestra qué se resolvió, qué sigue y qué es nuevo.
- Al aceptar un texto se guarda en `avance.textos`, por la misma posición. En bloque solo se usan los textos propuestos completos y quedan «Por confirmar». `avance.resumen` guarda el avance para las listas.
- `web/exportar.js` arma en el navegador el manual corregido en Word: el texto del PDF con los cambios aceptados resaltados, el registro de cambios y las evidencias. No conserva el diseño, las tablas ni las imágenes del PDF.
- Una observación que cita una norma de `NORMAS_AJENAS` (`vistas.ts`) pide comprobarla. Es la misma lista que `NORMAS_NO_APLICAN_BOTICA`.
- En Mi cuenta se indica si el establecimiento es microempresa. Si lo es, las observaciones del 30 % de genéricos salen como «No aplica» (`exoneraMicroempresa` en `vistas.ts`), salvo que la persona ya las haya marcado. No se guarda en el avance: al cambiar el perfil vuelven a pendiente.
- Cada observación admite hasta 5 archivos de sustento (PDF o foto) de 10 MB, y cada cuenta hasta 50 MB. Van al bucket privado `poes-sustentos` y a la tabla `digemid_poes_sustentos`. La web reduce las fotos y les quita la ubicación; la función comprueba el tipo por su contenido.

## Seguridad

- El bot entrega en el chat privado un código de 8 caracteres (`/web`). Vence en 10 minutos, sirve una vez y en la base solo queda su huella. La sesión dura 8 horas y vive solo en la pestaña.
- Google es un atajo opcional. La primera vez pide también el código del bot, para saber de quién son los documentos. Solo se guarda el identificador que da Google, sin correo ni nombre.
- El chat sale de la sesión firmada, nunca de lo que envía el navegador, y todas las consultas de POES y pagos se filtran por él.
- Solo entran cuentas personales activas en `digemid_bot_usuarios`. Se comprueba en cada pedido.
- Los archivos se abren con enlaces que vencen en 5 minutos.
- Cada entrada avisa por Telegram. «Cerrar en todos los equipos» guarda la hora en `digemid_web_perfil.sesiones_desde` y anula las sesiones anteriores.
- `#base` muestra qué falta en la base de normas. Solo responde a `ADMIN_CHAT_IDS`.
- `#admin` (pagos, usuarios y planes) pide, además de la sesión, la llave de acceso del equipo: huella, rostro o PIN (WebAuthn, `llaves.ts`). Da una sesión aparte de 30 minutos que vive solo en memoria. Es un factor distinto a Telegram: quien robe ese chat no puede abrirlo.
- El primer equipo se registra dentro de los 15 minutos de entrar con un código; los demás, desde el panel ya abierto. Cada ingreso y cada cambio avisan por Telegram y quedan en `digemid_web_admin_registro`. Si se pierden todos los equipos, borrar las filas de `digemid_web_llaves` de esa cuenta y registrar otro.
- El panel confirma y rechaza pagos con `_shared/pagos.ts`, igual que los botones del bot.
- La búsqueda de alertas usa el texto del PDF oficial. No usa los lotes de `digemid_alerta_productos`, que tienen errores de lectura.

## Activación

Fusionar a `main` despliega el bot, que empieza a responder `/web`. La función `web-api` se despliega aparte.

1. Aplicar `supabase/sql/2026_12_27_poes_informe_path.sql`, `supabase/sql/2026_12_30_entrada_web.sql`, `supabase/sql/2026_12_30_poes_sustentos.sql`, `supabase/sql/2026_12_30_poes_repetidos.sql`, `supabase/sql/2026_12_30_web_perfil.sql`, `supabase/sql/2026_12_30_web_admin.sql` y `supabase/sql/2026_12_30_web_microempresa.sql`.
2. Fusionar el PR, para que el bot entregue códigos.
3. Ejecutar el workflow manual "Deploy web-api".
4. En `web/config.js`, cambiar `entrada` a `true`. Cloudflare Pages publica la carpeta `web` sin compilar.
5. Entrar y revisar documentos, archivos, alertas y normas.

No hay secretos nuevos: la clave de las sesiones se deriva de la clave de servicio que Supabase ya entrega a la función.

**Google (opcional).** En Google Cloud, crear un Client ID de tipo "Aplicación web" con origen `https://<sitio>` y redirección `https://<sitio>/entrar`, y publicar la pantalla de consentimiento. Poner el Client ID en `CLIENTE_GOOGLE` (`web-api/ajustes.ts`) y en `clienteGoogle` (`web/config.js`). No se usa el Client Secret.

**Prueba.** Con `EN_PRUEBA` en `true` solo entran las cuentas de `ADMIN_CHAT_IDS`, y el bot solo les da código a ellas. Para abrirla a todos, cambiarlo a `false`, pasar `/web` a los comandos de usuario y volver a desplegar el bot y la función.

Para apagar la web, borrar la función `web-api`: el bot sigue igual.

## Pruebas

```bash
deno test supabase/functions/web-api/web_api.test.ts
python -m unittest tests.test_poes_informe_guardado
```
