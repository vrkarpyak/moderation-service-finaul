create table moderation_results (
    id bigint generated always as identity primary key
    , item_id bigint not null check (item_id > 0)
    , status text not null default 'pending'
    , is_violation boolean
    , error_message text
    , created_at timestamptz not null default now()
    , processed_at timestamptz
    , check (
        (status = 'pending' and is_violation is null and error_message is null and processed_at is null)
        or (status = 'completed' and is_violation is not null and error_message is null and processed_at is not null)
        or (status = 'failed' and is_violation is null and error_message is not null and processed_at is not null)
    )
)
;

create table outbox (
    event_id uuid primary key
    , topic text not null
    , key text not null
    , payload jsonb not null
    , created_at timestamptz not null default now()
    , published_at timestamptz
)
;

create table processed_events (
    event_id uuid primary key
    , processed_at timestamptz not null default now()
)
;

create index outbox_unpublished_idx on outbox (created_at, event_id)
where published_at is null
;

create index moderation_pending_idx on moderation_results (created_at)
where status = 'pending'
;

create index moderation_failed_idx on moderation_results (processed_at)
where status = 'failed'
;
