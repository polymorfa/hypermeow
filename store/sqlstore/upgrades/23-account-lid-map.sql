-- v23 (compatible with v8+): Keep LID<->phone number mappings per account
CREATE TABLE whatsmeow_account_lid_map (
	our_jid TEXT NOT NULL,
	lid     TEXT NOT NULL,
	pn      TEXT NOT NULL,

	PRIMARY KEY (our_jid, lid),
	UNIQUE (our_jid, pn),
	FOREIGN KEY (our_jid) REFERENCES whatsmeow_device(jid) ON DELETE CASCADE ON UPDATE CASCADE
);

-- Give each account the pairs of the people it has an identity key or a privacy token for.
-- whatsmeow_lid_map stays for processes that still run an older version.
INSERT INTO whatsmeow_account_lid_map (our_jid, lid, pn)
SELECT i.our_jid, m.lid, m.pn FROM whatsmeow_identity_keys i
	JOIN whatsmeow_lid_map m ON m.lid=replace(i.their_id, '_1:0', '')
UNION
SELECT i.our_jid, m.lid, m.pn FROM whatsmeow_identity_keys i
	JOIN whatsmeow_lid_map m ON m.pn=replace(i.their_id, ':0', '')
UNION
SELECT d.jid, m.lid, m.pn FROM whatsmeow_privacy_tokens t
	JOIN whatsmeow_device d ON d.jid=t.our_jid
	JOIN whatsmeow_lid_map m ON m.lid=replace(t.their_jid, '@lid', '')
UNION
SELECT d.jid, m.lid, m.pn FROM whatsmeow_privacy_tokens t
	JOIN whatsmeow_device d ON d.jid=t.our_jid
	JOIN whatsmeow_lid_map m ON m.pn=replace(t.their_jid, '@s.whatsapp.net', '');
