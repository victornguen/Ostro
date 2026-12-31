-- Who may do what: roles that administrators made, who has which role, and a counter of the changes of both, by which a
-- server sees that it has to read them again. The leader writes them, and each change locks the lease row and checks
-- the epoch there first. They are no facts of the journal.
-- The roles that every build has are not here: `access_grant.role` may name one of those, so nothing refers to
-- `access_role`.

set local lock_timeout = '200ms';

create table access_role (
    shard smallint,
    name text,
    permissions text[] not null,
    primary key (shard, name)
);

create table access_grant (
    shard smallint,
    subject text,
    role text,
    primary key (shard, subject, role)
);

-- No row: nothing was ever changed.
create table access_version (
    shard smallint primary key,
    version bigint not null
);
