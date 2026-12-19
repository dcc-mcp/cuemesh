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

    /// Reserve the current challenge before releasing the session mutex for I/O.
    pub(super) fn claim_confirmation(&mut self, receipt: Receipt<'_>, now: i64) -> bool {
        self.expire_if_due(now);
        if self.status != "pending" {
            return false;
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
                return false;
            }
        }
        self.status = "confirming".into();
        true
    }

    pub(super) fn complete_confirmation(&mut self, id: String) {
        self.status = "success".into();
        self.installation_id = Some(id);
        self.scode = None;
    }

    pub(super) fn fail_confirmation(&mut self, now: i64) {
        self.status = "pending".into();
        self.expire_if_due(now);
    }
}

#[cfg(test)]
mod tests;
