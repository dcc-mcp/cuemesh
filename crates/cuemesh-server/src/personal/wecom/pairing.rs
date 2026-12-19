//! Commit only a live WeCom pairing. The caller serializes installation changes.
#[derive(Clone)]
pub(super) struct WecomScanSession {
    pub(super) session_id: String,
    pub(super) agent_id: String,
    pub(super) provider_mode: String,
    pub(super) scode: Option<String>,
    pub(super) source_id: Option<String>,
    pub(super) qr_code_url: String,
    pub(super) status: String,
    pub(super) created_epoch: i64,
    pub(super) expires_epoch: i64,
    pub(super) installation_id: Option<String>,
    pub(super) error_reason: Option<String>,
    pub(super) error_detail: Option<String>,
}

pub(super) enum Receipt<'a> {
    Companion,
    Poll(&'a WecomScanSession),
}

impl WecomScanSession {
    pub(super) fn expire_if_due(&mut self, now: i64) {
        if self.status == "pending" && now >= self.expires_epoch {
            self.status = "error".into();
            self.error_reason = Some("expired".into());
            self.scode = None;
        }
    }

    /// The writer runs at most once, only for the current challenge. A failed
    /// write leaves the pending scan available until its original deadline.
    pub(super) fn confirm<T, E>(
        &mut self,
        receipt: Receipt<'_>,
        now: i64,
        persist: impl FnOnce() -> Result<(String, T), E>,
    ) -> Result<Option<T>, E> {
        self.expire_if_due(now);
        if self.status != "pending" {
            return Ok(None);
        }
        if let Receipt::Poll(sent) = receipt {
            if sent.status != "pending"
                || self.agent_id != sent.agent_id
                || self.session_id != sent.session_id
                || self.scode.is_none()
                || self.scode != sent.scode
                || self.source_id.is_none()
                || self.source_id != sent.source_id
            {
                return Ok(None);
            }
        }
        let (id, installation) = persist()?;
        self.status = "success".into();
        self.installation_id = Some(id);
        self.scode = None;
        Ok(Some(installation))
    }
}

#[cfg(test)]
mod tests;
