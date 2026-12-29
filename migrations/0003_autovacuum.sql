-- By default the statistics are only renewed once a tenth of the table has changed, which
-- takes years here.
alter table killmails set (
    autovacuum_analyze_scale_factor = 0.01,
    autovacuum_vacuum_insert_scale_factor = 0.01
);
