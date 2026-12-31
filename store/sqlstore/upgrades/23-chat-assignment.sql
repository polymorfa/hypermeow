-- v23 (compatible with v8+): Business device agents and chat assignments
CREATE TABLE whatsmeow_device_agent (
 our_jid TEXT NOT NULL REFERENCES whatsmeow_device(jid) ON DELETE CASCADE ON UPDATE CASCADE,
 agent_id TEXT NOT NULL,
 name TEXT NOT NULL,
 device_id INTEGER NOT NULL,
 deleted BOOLEAN NOT NULL,
 PRIMARY KEY (our_jid, agent_id)
);

CREATE TABLE whatsmeow_chat_assignment (
 our_jid TEXT NOT NULL REFERENCES whatsmeow_device(jid) ON DELETE CASCADE ON UPDATE CASCADE,
 chat_jid TEXT NOT NULL,
 write_order BIGINT NOT NULL,
 agent_id TEXT NOT NULL,
 PRIMARY KEY (our_jid, chat_jid)
);
