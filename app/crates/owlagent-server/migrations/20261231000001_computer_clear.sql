-- An empty Computer head still owns its monotonic writer fence.
ALTER TABLE computer_head RENAME TO computer_head_before_clear;
CREATE TABLE computer_head (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    cut_id TEXT,
    writer_epoch INTEGER NOT NULL,
    checkpoint_digest TEXT,
    display_digest TEXT,
    CHECK ((cut_id IS NULL) = (checkpoint_digest IS NULL)),
    CHECK ((cut_id IS NULL) = (display_digest IS NULL))
);
INSERT INTO computer_head SELECT * FROM computer_head_before_clear;
DROP TABLE computer_head_before_clear;
