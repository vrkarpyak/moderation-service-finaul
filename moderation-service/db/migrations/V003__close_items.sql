alter table items add column is_closed boolean not null default false
;

create index moderation_results_item_id_idx on moderation_results (item_id)
;
