CREATE TABLE daily_metrics (
    metric_date DATE             NOT NULL,
    metric_name VARCHAR(64)      NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    computed_at TIMESTAMPTZ      NOT NULL,
    PRIMARY KEY (metric_date, metric_name)
);

CREATE TABLE daily_top_movies (
    metric_date DATE        NOT NULL,
    rank        SMALLINT    NOT NULL CHECK (rank > 0),
    movie_id    VARCHAR(64) NOT NULL,
    views       BIGINT      NOT NULL CHECK (views >= 0),
    computed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (metric_date, rank)
);
