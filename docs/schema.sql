-- Metalliano SEO Pipeline: initial SQLite schema
-- Schema version: 1
-- Apply with: sqlite3 seo_pipeline.db < schema.sql
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    stage TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued','running','succeeded','partial','failed','cancelled')),
    started_at TEXT,
    finished_at TEXT,
    config_json TEXT NOT NULL DEFAULT '{}',
    error_summary TEXT
);

CREATE TABLE IF NOT EXISTS keywords (
    keyword_id TEXT PRIMARY KEY,
    normalized_query TEXT NOT NULL UNIQUE,
    display_query TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS keyword_observations (
    observation_id TEXT PRIMARY KEY,
    keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    run_id TEXT NOT NULL REFERENCES pipeline_runs(run_id),
    base_phrase TEXT NOT NULL,
    region_id TEXT NOT NULL,
    impressions INTEGER NOT NULL CHECK (impressions >= 0),
    collected_at TEXT NOT NULL,
    source_file TEXT,
    source_row INTEGER,
    UNIQUE(run_id, base_phrase, keyword_id, region_id)
);

CREATE INDEX IF NOT EXISTS idx_observations_keyword
    ON keyword_observations(keyword_id);
CREATE INDEX IF NOT EXISTS idx_observations_run
    ON keyword_observations(run_id);

CREATE TABLE IF NOT EXISTS keyword_analyses (
    analysis_id TEXT PRIMARY KEY,
    keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    run_id TEXT NOT NULL REFERENCES pipeline_runs(run_id),
    category TEXT NOT NULL,
    intent TEXT,
    reason TEXT,
    model_name TEXT,
    prompt_version TEXT,
    analyzed_at TEXT NOT NULL,
    UNIQUE(keyword_id, run_id)
);

CREATE TABLE IF NOT EXISTS clusters (
    cluster_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    primary_intent TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cluster_keywords (
    cluster_id TEXT NOT NULL REFERENCES clusters(cluster_id),
    keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    role TEXT NOT NULL DEFAULT 'secondary',
    PRIMARY KEY(cluster_id, keyword_id)
);

CREATE TABLE IF NOT EXISTS editorial_tasks (
    task_id TEXT PRIMARY KEY,
    cluster_id TEXT REFERENCES clusters(cluster_id),
    proposed_title TEXT NOT NULL,
    primary_keyword_id TEXT REFERENCES keywords(keyword_id),
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'queued',
    brief_path TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS articles (
    article_id TEXT PRIMARY KEY,
    task_id TEXT REFERENCES editorial_tasks(task_id),
    cluster_id TEXT REFERENCES clusters(cluster_id),
    title TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'collected','analyzed','outline_ready','draft_ready',
        'critic_review','revision_required','similarity_review',
        'approved','published','rejected'
    )),
    outline_path TEXT,
    draft_path TEXT,
    approved_path TEXT,
    publication_url TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    published_at TEXT
);

CREATE TABLE IF NOT EXISTS article_keywords (
    article_id TEXT NOT NULL REFERENCES articles(article_id),
    keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    keyword_role TEXT NOT NULL DEFAULT 'secondary',
    PRIMARY KEY(article_id, keyword_id)
);

CREATE TABLE IF NOT EXISTS agent_runs (
    agent_run_id TEXT PRIMARY KEY,
    article_id TEXT REFERENCES articles(article_id),
    run_id TEXT NOT NULL REFERENCES pipeline_runs(run_id),
    agent_name TEXT NOT NULL,
    instruction_version TEXT,
    status TEXT NOT NULL CHECK (status IN ('running','succeeded','failed','partial')),
    input_path TEXT,
    output_path TEXT,
    model_name TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    error_summary TEXT
);

CREATE TABLE IF NOT EXISTS reviews (
    review_id TEXT PRIMARY KEY,
    article_id TEXT NOT NULL REFERENCES articles(article_id),
    agent_run_id TEXT REFERENCES agent_runs(agent_run_id),
    review_type TEXT NOT NULL,
    decision TEXT NOT NULL,
    similarity_score REAL,
    report_path TEXT,
    rationale TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS article_status_history (
    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
    article_id TEXT NOT NULL REFERENCES articles(article_id),
    old_status TEXT,
    new_status TEXT NOT NULL,
    changed_by TEXT NOT NULL,
    reason TEXT,
    changed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS publication_events (
    publication_event_id TEXT PRIMARY KEY,
    article_id TEXT NOT NULL REFERENCES articles(article_id),
    action TEXT NOT NULL CHECK (action IN ('publish','update')),
    status TEXT NOT NULL CHECK (status IN ('queued','succeeded','failed')),
    target_url TEXT,
    commit_sha TEXT,
    created_at TEXT NOT NULL,
    finished_at TEXT,
    error_summary TEXT
);

CREATE TABLE IF NOT EXISTS pipeline_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT REFERENCES pipeline_runs(run_id),
    article_id TEXT REFERENCES articles(article_id),
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    details_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_articles_status ON articles(status);
CREATE INDEX IF NOT EXISTS idx_agent_runs_article ON agent_runs(article_id);
CREATE INDEX IF NOT EXISTS idx_reviews_article ON reviews(article_id);
CREATE INDEX IF NOT EXISTS idx_events_run ON pipeline_events(run_id);
CREATE INDEX IF NOT EXISTS idx_events_article ON pipeline_events(article_id);

-- Schema version 2: durable Wordstat rate ledger and semantic expansion queue.
CREATE TABLE IF NOT EXISTS api_request_log (
    request_id TEXT PRIMARY KEY,
    service TEXT NOT NULL,
    requested_at REAL NOT NULL,
    outcome TEXT NOT NULL DEFAULT 'reserved'
        CHECK (outcome IN ('reserved','succeeded','failed')),
    http_status INTEGER,
    error_summary TEXT
);
CREATE INDEX IF NOT EXISTS idx_api_request_log_service_time ON api_request_log(service, requested_at);

CREATE TABLE IF NOT EXISTS semantic_expansion_tasks (
    task_id TEXT PRIMARY KEY,
    keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    region_id TEXT NOT NULL,
    depth INTEGER NOT NULL CHECK (depth >= 1),
    root_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','queued','collected','filtered','failed','cancelled')),
    priority INTEGER NOT NULL DEFAULT 0,
    max_impressions INTEGER,
    source_collection_run_id TEXT REFERENCES pipeline_runs(run_id),
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_error TEXT,
    UNIQUE(keyword_id, region_id)
);
CREATE INDEX IF NOT EXISTS idx_expansion_tasks_status_priority ON semantic_expansion_tasks(status, priority DESC, created_at);

CREATE TABLE IF NOT EXISTS observation_partitions (
    partition_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL UNIQUE,
    file_name TEXT NOT NULL UNIQUE,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    row_count INTEGER NOT NULL CHECK (row_count >= 0),
    sha256 TEXT NOT NULL CHECK (length(sha256) = 64),
    storage_locator TEXT NOT NULL,
    verified_at TEXT NOT NULL,
    UNIQUE (partition_id, run_id)
);

CREATE TABLE IF NOT EXISTS observation_index (
    observation_id TEXT PRIMARY KEY,
    keyword_id TEXT,
    region_id TEXT,
    run_id TEXT NOT NULL,
    partition_id TEXT NOT NULL,
    FOREIGN KEY (partition_id, run_id)
        REFERENCES observation_partitions(partition_id, run_id)
        ON UPDATE RESTRICT ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS idx_observation_index_partition ON observation_index(partition_id);
CREATE INDEX IF NOT EXISTS idx_observation_index_run ON observation_index(run_id);

CREATE TABLE IF NOT EXISTS semantic_expansion_lineage (
    task_id TEXT NOT NULL REFERENCES semantic_expansion_tasks(task_id),
    parent_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    source_observation_id TEXT REFERENCES observation_index(observation_id),
    root_keyword_id TEXT NOT NULL REFERENCES keywords(keyword_id),
    depth INTEGER NOT NULL CHECK (depth >= 1),
    source_run_id TEXT REFERENCES pipeline_runs(run_id),
    created_at TEXT NOT NULL,
    PRIMARY KEY(task_id, parent_keyword_id, source_observation_id, root_keyword_id)
);
CREATE INDEX IF NOT EXISTS idx_expansion_lineage_parent ON semantic_expansion_lineage(parent_keyword_id);