-- v22 (compatible with v8+): Store signed ML-KEM-1024 prekeys and the post-quantum upload state
CREATE TABLE IF NOT EXISTS whatsmeow_kyber_pre_keys (
	jid         TEXT    NOT NULL,
	key_id      INTEGER NOT NULL CHECK ( key_id >= 0 AND key_id < 16777215 ),
	seed        bytea   NOT NULL CHECK ( length(seed) = 64 ),
	signature   bytea   NOT NULL CHECK ( length(signature) = 64 ),
	last_resort BOOLEAN NOT NULL,
	uploaded    BOOLEAN NOT NULL,
	created_at  BIGINT  NOT NULL,

	PRIMARY KEY (jid, key_id),
	FOREIGN KEY (jid) REFERENCES whatsmeow_device(jid) ON DELETE CASCADE ON UPDATE CASCADE
);

CREATE TABLE IF NOT EXISTS whatsmeow_kyber_state (
	jid         TEXT    PRIMARY KEY,
	next_key_id INTEGER NOT NULL CHECK ( next_key_id >= 0 AND next_key_id < 16777215 ),
	migrated    BOOLEAN NOT NULL,

	FOREIGN KEY (jid) REFERENCES whatsmeow_device(jid) ON DELETE CASCADE ON UPDATE CASCADE
);
