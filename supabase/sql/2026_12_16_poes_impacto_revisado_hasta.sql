-- Marca por POES hasta donde ya se chequeo el impacto de normas nuevas, para
-- no avisar dos veces la misma norma ni perderla si el cron se atrasa.
-- Columna nullable, aditiva: no afecta filas ni flujos existentes.
alter table if exists digemid_poes add column if not exists impacto_revisado_hasta timestamptz;
