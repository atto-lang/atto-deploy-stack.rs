CREATE TABLE quorum_acceptor (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    identity BLOB NOT NULL CHECK(typeof(identity) = 'blob' AND length(identity) = 16 AND identity != zeroblob(16)),
    domain BLOB NOT NULL CHECK(length(domain) = 16 AND domain != zeroblob(16)),
    roster BLOB NOT NULL CHECK(length(roster) = 32),
    promised BLOB NOT NULL CHECK(typeof(promised) = 'blob' AND length(promised) = 8),
    accepted_ballot BLOB,
    accepted_value BLOB,
    CHECK (
        (accepted_ballot IS NULL AND accepted_value IS NULL)
        OR (accepted_ballot IS NOT NULL AND accepted_value IS NOT NULL
            AND typeof(accepted_ballot) = 'blob' AND length(accepted_ballot) = 8
            AND accepted_ballot > zeroblob(8) AND accepted_ballot <= promised
            AND typeof(accepted_value) = 'blob' AND length(accepted_value) = 32)
    )
) STRICT;
