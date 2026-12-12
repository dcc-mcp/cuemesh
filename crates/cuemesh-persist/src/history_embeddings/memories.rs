//! Exact and literal reads of retained agent memories. An agent ID is mandatory.
//! Forgetting sets content to NULL and removes postings in the same transaction.
use super::*;

const FTS: &str = "
CREATE VIRTUAL TABLE recall_memory_fts USING fts5(
  text, tokenize='trigram', content='', contentless_delete=1
);
INSERT INTO recall_memory_fts(rowid,text)
 SELECT id,content FROM agent_memories WHERE content IS NOT NULL;
CREATE TRIGGER recall_memory_fts_insert AFTER INSERT ON agent_memories BEGIN
 DELETE FROM recall_memory_fts WHERE rowid=NEW.id;
 INSERT INTO recall_memory_fts(rowid,text) SELECT NEW.id,NEW.content WHERE NEW.content IS NOT NULL;
END;
CREATE TRIGGER recall_memory_fts_delete AFTER DELETE ON agent_memories BEGIN
 DELETE FROM recall_memory_fts WHERE rowid=OLD.id;
END;
CREATE TRIGGER recall_memory_fts_update AFTER UPDATE OF id,content ON agent_memories BEGIN
 DELETE FROM recall_memory_fts WHERE rowid=OLD.id;
 INSERT INTO recall_memory_fts(rowid,text) SELECT NEW.id,NEW.content WHERE NEW.content IS NOT NULL;
END;";

impl HistoryEmbeddings {
    pub async fn read_memory(
        &self,
        agent: &str,
        id: &str,
    ) -> Result<Option<Passage>, PersistError> {
        let agent = agent.to_owned();
        let id = id.to_owned();
        self.run(false,move |db| {
            let mut stmt=db.prepare_cached("SELECT agent_id,'memory',CAST(id AS TEXT),NULL,'memory',created_at,content
              FROM agent_memories WHERE agent_id=?1 AND id=?2 AND CAST(id AS TEXT)=?2 AND content IS NOT NULL")?;
            Ok(stmt.query_row(params![agent,id],passage).optional()?)
        }).await
    }

    pub async fn search_memories(
        &self,
        agent: &str,
        q: &str,
        limit: usize,
    ) -> Result<Vec<Passage>, PersistError> {
        let q = q.trim();
        if agent.trim().is_empty() || q.is_empty() || q.len() > 256 || q.contains('\0') {
            return Err(PersistError::InvalidInput("invalid memory query"));
        }
        let (agent, q) = (agent.to_owned(), q.to_owned());
        let long = q.chars().count() >= 3;
        if long {
            self.run(true,|db| {
                let installed:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='recall_memory_fts')",
                    [],|r|r.get(0))?;
                if !installed { db.execute_batch(FTS)?; }
                Ok(())
            }).await?;
        }
        self.run(false,move |db| {
            let (join,predicate,query)=if long {
                ("JOIN recall_memory_fts ON recall_memory_fts.rowid=m.id","recall_memory_fts MATCH ?2",
                 format!("\"{}\"",q.replace('"',"\"\"")))
            } else {
                ("","instr(lower(m.content),lower(?2))>0",q)
            };
            let mut stmt=db.prepare_cached(&format!(
               "SELECT m.agent_id,'memory',CAST(m.id AS TEXT),NULL,'memory',m.created_at,substr(m.content,1,1024)
                FROM agent_memories m {join} WHERE m.agent_id=?1 AND m.content IS NOT NULL AND {predicate}
                ORDER BY m.priority DESC,m.id DESC LIMIT ?3"))?;
            let result=stmt.query_map(params![agent,query,limit.clamp(1,50) as i64],passage)?
                .collect::<Result<Vec<_>,_>>()?;
            Ok(result)
        }).await
    }
}
