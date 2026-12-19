//! Only Super Agent's local namespace stores text here. The bridge ledger
//! authenticates every result against a source and content digest written by us.
use super::*;
use rusqlite::{params, Connection, OptionalExtension};

#[derive(Clone)]
pub(super) struct Ledger {
    path: PathBuf,
    pub(super) namespace: String,
    instance: String,
}

impl ScopedMemory<'_> {
    pub(super) fn ledger(&self) -> Ledger {
        let namespace = digest(json!([self.state.account_id, self.kind, self.scope]).to_string());
        Ledger {
            path: self.dir.join(".memory-v1.sqlite"),
            namespace,
            instance: self
                .binding
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .map(|b| format!("bridge:{}", b.instance))
                .unwrap_or_else(|| "local".into()),
        }
    }
}

fn conflict() -> ServerError {
    ServerError::Conflict("memory source already used or retired".into())
}

impl Ledger {
    pub(super) fn key(&self, source: &str) -> String {
        format!("m_{}", digest(format!("{}:{source}", self.namespace)))
    }
    pub(super) fn reference(&self, source: &str, kind: Namespace) -> Result<String> {
        if source.trim().is_empty() || source.len() > 256 {
            return Err(invalid());
        }
        if kind == Namespace::SuperAgent {
            return Ok(self.key(source));
        }
        if !source
            .strip_prefix("m_")
            .is_some_and(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(invalid());
        }
        Ok(source.into())
    }
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection, &Self) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let me = self.clone();
        tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(me.path.parent().ok_or_else(unavailable)?)
                .map_err(|_| unavailable())?;
            let mut db = Connection::open(&me.path).map_err(|_| unavailable())?;
            db.execute_batch(
                "PRAGMA secure_delete=ON;
              CREATE TABLE IF NOT EXISTS destinations(
                id TEXT PRIMARY KEY, instance TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS facts(
                ns TEXT NOT NULL, id TEXT NOT NULL, instance TEXT NOT NULL,
                source TEXT, body TEXT, fingerprint TEXT, status TEXT NOT NULL,
                created TEXT NOT NULL, PRIMARY KEY(ns,id));
              CREATE INDEX IF NOT EXISTS recent ON facts(ns,instance,status,created DESC);",
            )
            .map_err(|_| unavailable())?;
            f(&mut db, &me)
        })
        .await
        .map_err(|_| unavailable())?
    }

    pub(super) async fn pin(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.run(move |db, ledger| {
            let count = db
                .execute(
                    "INSERT INTO destinations VALUES(?1,?2)
                 ON CONFLICT(id) DO UPDATE SET instance=?2 WHERE instance=?2",
                    params![id, ledger.instance],
                )
                .map_err(|_| unavailable())?;
            if count == 0 {
                return Err(conflict());
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn reserve(
        &self,
        source: &str,
        id: &str,
        text: &str,
        external: bool,
    ) -> Result<bool> {
        let (source, id, text) = (source.to_owned(), id.to_owned(), text.to_owned());
        self.run(move|db,l|{
            let fingerprint=digest(&text);
            let status=if external {"pending"} else {"live"};
            let inserted=db.execute("INSERT OR IGNORE INTO facts(ns,id,instance,source,body,fingerprint,status,created)
                VALUES(?,?,?,?,?,?,?,?)",params![l.namespace,id,l.instance,source,(!external).then_some(&text),fingerprint,status,crate::now()]).map_err(|_|unavailable())?;
            if inserted==1 {return Ok(external)}
            let existing=db.query_row("SELECT status FROM facts WHERE ns=? AND id=? AND instance=? AND fingerprint=?",
                params![l.namespace,id,l.instance,fingerprint],|r|r.get::<_,String>(0)).optional().map_err(|_|unavailable())?;
            match existing.as_deref(){
                Some("live")=>Ok(false),
                Some("pending")=>Ok(true), // The bridge owns durable SDK attempt deduplication.
                _=>Err(conflict())
            }
        }).await
    }
    pub(super) async fn activate(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.run(move|db,l|{
            let n=db.execute("UPDATE facts SET status='live' WHERE ns=? AND id=? AND instance=? AND status IN ('pending','live')",
                params![l.namespace,id,l.instance]).map_err(|_|unavailable())?;
            if n!=1 {return Err(conflict())} Ok(())
        }).await
    }

    pub(super) async fn retire(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.run(move|db,l|{
            let n=db.execute("INSERT INTO facts(ns,id,instance,status,created) VALUES(?,?,?,'retired',?)
              ON CONFLICT(ns,id) DO UPDATE SET source=NULL,body=NULL,fingerprint=NULL,status='retired'
              WHERE instance=excluded.instance",params![l.namespace,id,l.instance,crate::now()]).map_err(|_|unavailable())?;
            if n!=1 {return Err(conflict())} Ok(())
        }).await
    }
    pub(super) async fn live(&self, id: &str) -> Result<bool> {
        let id = id.to_owned();
        self.run(move|db,l|db.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE ns=? AND id=? AND instance=? AND status='live')",
            params![l.namespace,id,l.instance],|r|r.get(0)).map_err(|_|unavailable())).await
    }

    pub(super) async fn local(
        &self,
        q: &str,
        limit: usize,
        id: Option<String>,
    ) -> Result<Vec<MemoryHit>> {
        let query = q.to_owned();
        self.run(move|db,l|{
            let mut stmt=db.prepare("SELECT source,body,created FROM facts WHERE ns=?1 AND instance=?2 AND status='live'
                AND (?3 IS NULL OR id=?3) AND instr(lower(body),lower(?4))>0 ORDER BY created DESC,rowid DESC LIMIT ?5").map_err(|_|unavailable())?;
            let rows=stmt.query_map(params![l.namespace,l.instance,id,query,limit as i64],|r|Ok(MemoryHit{
                source:r.get(0)?,text:r.get(1)?,created_at:r.get(2)?
            })).map_err(|_|unavailable())?;
            rows.collect::<rusqlite::Result<_>>().map_err(|_|unavailable())
        }).await
    }

    pub(super) async fn verified(
        &self,
        hits: Vec<bridge::Hit>,
        limit: usize,
        id: Option<String>,
        kind: Namespace,
    ) -> Result<Vec<MemoryHit>> {
        self.run(move|db,l|{
            let mut stmt=db.prepare("SELECT source,created FROM facts WHERE ns=? AND instance=? AND id=? AND fingerprint=? AND status='live'").map_err(|_|unavailable())?;
            let mut result=vec![];
            let mut seen=std::collections::HashSet::new();
            for hit in hits.into_iter().take(limit){
                if id.as_ref().is_some_and(|s|s!=&hit.id) || seen.contains(&hit.id){continue}
                let row=stmt.query_row(params![l.namespace,l.instance,hit.id,digest(&hit.text)],|r|Ok((r.get::<_,String>(0)?,r.get(1)?))).optional().map_err(|_|unavailable())?;
                if let Some((source,created_at))=row{
                    seen.insert(hit.id.clone());
                    result.push(MemoryHit{source:if kind==Namespace::Agent{hit.id}else{source},text:hit.text,created_at});
                }
            }
            Ok(result)
        }).await
    }
}
