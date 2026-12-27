-- StreamShield incidents (Supabase free Postgres)
create table if not exists public.incidents (
  id bigint generated always as identity primary key,
  kind text not null,
  title text not null,
  status text not null,
  mttd_s double precision,
  mttr_s double precision,
  created_at timestamptz not null default now()
);
alter table public.incidents enable row level security;
create policy "demo read" on public.incidents for select using (true);
create policy "demo insert" on public.incidents for insert with check (true);
