-- Reconocer un POES que ya se subio y enlazar una version nueva con la anterior.
-- huella_archivo: SHA-256 del PDF (al recibirlo). huella_texto: SHA-256 del texto
-- sin espacios (al analizarlo); reconoce el mismo manual aunque el PDF se haya
-- vuelto a exportar. igual_a: ya habia un analisis de ese contenido.
-- anterior_id: ultima version revisada del mismo manual.
alter table if exists digemid_poes
  add column if not exists huella_archivo text,
  add column if not exists huella_texto text,
  add column if not exists igual_a uuid references digemid_poes (id) on delete set null,
  add column if not exists anterior_id uuid references digemid_poes (id) on delete set null;

create index if not exists idx_digemid_poes_huella_archivo on digemid_poes (chat_id, huella_archivo);
create index if not exists idx_digemid_poes_huella_texto on digemid_poes (chat_id, huella_texto);

-- Mismo calculo que huella_de_texto() en scripts/poes_integracion.py.
update digemid_poes p
set huella_texto = encode(sha256(convert_to(t.junto, 'UTF8')), 'hex')
from (
  select d.id, translate(string_agg(x.pagina, '' order by x.n), E' \t\n\r\f\v', '') as junto
  from digemid_poes d, jsonb_array_elements_text(d.paginas_texto) with ordinality x(pagina, n)
  where jsonb_typeof(d.paginas_texto) = 'array'
  group by d.id
) t
where t.id = p.id and p.huella_texto is null and t.junto <> '';
