create table users (
    id bigint generated always as identity primary key
    , first_name text not null
    , last_name text not null
    , is_verified boolean not null
    , violations_qty integer not null check (violations_qty >= 0)
)
;

create table items (
    id bigint generated always as identity primary key
    , seller_id bigint not null references users (id)
    , name text not null check (btrim(name) <> '')
    , description text not null check (btrim(description) <> '')
    , category integer not null check (category > 0)
    , images_qty integer not null check (images_qty >= 0)
)
;

create index items_seller_id_idx on items (seller_id)
;
