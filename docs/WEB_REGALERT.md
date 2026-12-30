# Web de RegAlert (etapa de consulta)

La persona entra con su cuenta de Telegram y ve sus POES, las observaciones de la
revisión, las alertas y las normas. Solo lee: para subir, pagar o cambiar algo usa el bot.

| Parte | Dónde | Qué hace |
|---|---|---|
| Página | `web/` | Sitio estático, sin compilación ni claves |
| Función | `supabase/functions/web-api/` | Comprueba la cuenta y entrega solo los datos de esa persona |
| Informe | `guardar_informe_pdf` en `scripts/poes_integracion.py` | Guarda el PDF de las revisiones nuevas en el bucket privado |

La portada ofrece una **demostración** sin entrar (`web/demo.js`): botica, manual y pagos inventados; las alertas y normas son públicas. No consulta la base. Los planes están en `web/planes.js` y una prueba falla si los nombres o precios dejan de coincidir con el bot. Las capturas de `web/imagenes/` salen de la demostración.

## Seguridad

- Telegram confirma la identidad (OpenID Connect con PKCE). La sesión dura 8 horas y vive solo en la pestaña.
- El chat sale de la sesión firmada, nunca de lo que envía el navegador, y todas las consultas de POES y pagos se filtran por él.
- Solo entran cuentas personales activas en `digemid_bot_usuarios`. Se comprueba en cada pedido.
- Los archivos se abren con enlaces que vencen en 5 minutos.
- La búsqueda de alertas usa el texto del PDF oficial. No usa los lotes de `digemid_alerta_productos`, que tienen errores de lectura.

## Activación

Fusionar a `main` no activa la web. Sí vuelve a desplegar el bot sin cambios (así funciona
el workflow actual) y las revisiones nuevas empiezan a guardar su PDF en el bucket.

Para activar la web, en este orden:

1. Aplicar `supabase/sql/2026_12_27_poes_informe_path.sql`. Sin esta columna, abrir un documento falla.
2. En Cloudflare Pages, conectar este repositorio con la carpeta `web` como salida y sin comando de compilación. Anotar la dirección.
3. En @BotFather, abrir Login Widget del bot, agregar en Allowed URLs la dirección del sitio y la de regreso, `https://<sitio>/entrar`, escrita igual (si falta, Telegram responde `redirect_uri required`), y copiar el Client ID y el Client Secret.
4. En Supabase, guardar el secreto `TELEGRAM_LOGIN_CLIENT_SECRET`. Es la única clave nueva. No va en el código ni en un chat.
5. Completar los datos públicos: `supabase/functions/web-api/ajustes.ts` (Client ID y dirección del sitio) y `web/config.js` (Client ID y usuario del bot).
6. Desplegar la función `web-api`. Con el PR fusionado, sirve el workflow manual "Deploy web-api".
7. Entrar y revisar documentos, archivos, alertas y normas.

Al inicio `EN_PRUEBA` está en `true` y solo entran las cuentas de `ADMIN_CHAT_IDS`, el mismo secreto que usa el bot. Para abrirla a todos los usuarios, cambiarlo a `false` y volver a desplegar.

Para cerrar todas las sesiones, renovar el Client Secret en @BotFather y guardarlo en Supabase. Para apagar la web, borrar ese secreto: la función responde 503 y el bot sigue igual.

## Pruebas

```bash
deno test supabase/functions/web-api/web_api.test.ts
python -m unittest tests.test_poes_informe_guardado
```
