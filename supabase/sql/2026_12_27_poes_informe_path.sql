-- Ruta del informe PDF de cada POES en el bucket privado `poes-usuarios`, para
-- que la web pueda ofrecerlo. Antes solo se enviaba por Telegram.
-- Columna nullable y aditiva: no afecta filas ni flujos existentes. Los informes
-- anteriores a este cambio quedan en null y siguen disponibles en Telegram.
alter table if exists digemid_poes add column if not exists informe_path text;
