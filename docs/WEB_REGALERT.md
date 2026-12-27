# Web de RegAlert (etapa de consulta)

La persona entra con su cuenta de Telegram y ve sus POES, las observaciones de la
revisión, las alertas y las normas. Solo lee: para subir, pagar o cambiar algo usa el bot.

| Parte | Dónde | Qué hace |
|---|---|---|
| Página | `web/` | Sitio estático, sin compilación ni claves |
| Función | `supabase/functions/web-api/` | Comprueba la cuenta y entrega solo los datos de esa persona |
| Informe | `guardar_informe_pdf` en `scripts/poes_integracion.py` | Guarda el PDF de las revisiones nuevas en el bucket privado |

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
2. Crear el sitio en Cloudflare con la carpeta `web/` como salida, sin comando de compilación, y anotar su dirección.
3. En @BotFather, abrir Login Widget del bot, agregar como URL permitida la dirección del sitio terminada en `/` y copiar el Client ID y el Client Secret.
4. En Supabase, crear los secretos de la función:
   - `TELEGRAM_LOGIN_CLIENT_ID` y `TELEGRAM_LOGIN_CLIENT_SECRET`
   - `WEB_SESSION_SECRET`: 32 caracteres al azar o más (`openssl rand -hex 32`)
   - `WEB_ORIGINS`: dirección del sitio, sin `/` final. Admite varias separadas por comas.
5. Ejecutar a mano el workflow "Deploy web-api".
6. Completar `web/config.js` (dirección de la función, Client ID y usuario del bot). Son datos públicos.
7. Entrar con dos cuentas distintas y comprobar que cada una ve solo lo suyo.

Para cerrar todas las sesiones de inmediato, cambiar `WEB_SESSION_SECRET`. Para apagar la web, borrar ese secreto: la función responde 503 y el bot sigue igual.

## Pruebas

```bash
deno test supabase/functions/web-api/web_api.test.ts
python -m unittest tests.test_poes_informe_guardado
```
