-- With Postgres's usual sample only the thousand most common ids are known, and everybody
-- else is taken for far more common than they are: enough so to read all killmails of a
-- year instead of asking the index.
alter index killmails_victim alter column 1 set statistics 1000;
alter table killmails alter column attackers set statistics 1000;
