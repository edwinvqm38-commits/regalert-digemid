-- Entrada a la web. RLS sin politicas: solo service role.
-- Codigos de un solo uso que entrega el bot. Uno por chat; se guarda la huella
-- (SHA-256), nunca el codigo, y la fila se borra al canjearlo.
create table if not exists digemid_web_codigos (
  telegram_chat_id text primary key,
  codigo_hash text not null unique,
  expira_en timestamptz not null,
  creado_en timestamptz not null default now()
);

-- Cuenta de Google vinculada a una cuenta del bot. Solo guarda el identificador
-- que da Google; ni correo ni nombre.
create table if not exists digemid_web_google (
  google_sub text primary key,
  telegram_chat_id text not null unique,
  creado_en timestamptz not null default now()
);

alter table digemid_web_codigos enable row level security;
alter table digemid_web_google enable row level security;
revoke all on digemid_web_codigos, digemid_web_google from anon, authenticated;
