//! iLink pairing decisions. The connector owns the clock, locks and I/O.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WechatInstallation {
    pub id: String,
    pub agent_id: String,
    pub bot_id: String,
    pub bot_name: String,
    pub owner_id: String,
    pub owner_id_masked: String,
    pub base_url: String,
    /// Reversible encrypted iLink `bot_token` — persisted on disk, explicitly stripped from
    /// all HTTP JSON responses in `enrich_installation_json`!
    #[serde(default)]
    pub encrypted_token: String,
    #[serde(default)]
    pub token_masked: String,
    #[serde(default)]
    pub cursor: String,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug)]
pub(super) struct BindingMismatch;

impl WechatInstallation {
    /// Reject a changed recipient before touching the vault or the saved cursor.
    pub(super) fn for_renewal<'a>(
        items: &'a mut [Self],
        agent_id: &str,
        bot_id: &str,
        owner_id: &str,
    ) -> Result<Option<&'a mut Self>, BindingMismatch> {
        let current = items.iter_mut().find(|item| item.bot_id == bot_id);
        if current
            .as_ref()
            .is_some_and(|item| item.agent_id != agent_id || item.owner_id != owner_id)
        {
            return Err(BindingMismatch);
        }
        Ok(current)
    }
}

#[derive(Clone, Copy)]
pub(super) enum ConfirmationFailure {
    IdentityMismatch,
    Retryable,
}

#[derive(Clone)]
pub(super) struct WechatScanSession {
    #[allow(dead_code)]
    pub(super) session_id: String,
    pub(super) agent_id: String,
    pub(super) bot_name: String,
    pub(super) base_url: String,
    pub(super) qr_id: String,
    pub(super) qr_code_url: String,
    pub(super) pending_verify_code: Option<String>,
    /// `"pending" | "scanned" | "needs_verify_code" | "confirming" | "success" | "error"`
    pub(super) status: String,
    pub(super) created_epoch: i64,
    pub(super) expires_epoch: i64,
    pub(super) installation_id: Option<String>,
    pub(super) error_reason: Option<String>,
    pub(super) error_detail: Option<String>,
    /// A new PIN, redirect, expiry or confirmation claim invalidates earlier polls.
    pub(super) generation: u64,
}

impl WechatScanSession {
    pub(super) fn can_poll(&self) -> bool {
        matches!(
            self.status.as_str(),
            "pending" | "scanned" | "needs_verify_code"
        )
    }

    pub(super) fn expire_if_due(&mut self, now: i64) {
        if self.can_poll() && now >= self.expires_epoch {
            self.status = "error".into();
            self.error_reason = Some("expired".into());
            self.error_detail = Some("微信扫码二维码已过期，请刷新重试。".into());
            self.pending_verify_code = None;
            self.generation = self.generation.saturating_add(1);
        }
    }

    pub(super) fn apply_poll(
        &mut self,
        generation: u64,
        now: i64,
        apply: impl FnOnce(&mut Self),
    ) -> bool {
        // The request may have crossed the QR deadline while awaiting iLink.
        self.expire_if_due(now);
        if self.generation != generation || !self.can_poll() {
            return false;
        }
        apply(self);
        if !self.can_poll() {
            // Claiming confirmation is exclusive even if saving later fails.
            self.pending_verify_code = None;
            self.generation = self.generation.saturating_add(1);
        }
        true
    }

    pub(super) fn submit_pin(&mut self, code: &str) {
        self.pending_verify_code = Some(code.to_owned());
        self.generation = self.generation.saturating_add(1);
    }

    pub(super) fn claim_confirmation(&mut self) {
        self.status = "confirming".into();
    }

    pub(super) fn redirect(&mut self, base_url: String) {
        self.base_url = base_url;
        self.status = "scanned".into();
        self.generation = self.generation.saturating_add(1);
    }

    pub(super) fn fail_confirmation(&mut self, failure: ConfirmationFailure) {
        match failure {
            ConfirmationFailure::IdentityMismatch => {
                self.status = "error".into();
                self.error_reason = Some("identity_mismatch".into());
                self.error_detail = Some("微信机器人已绑定其他身份，请使用原账号。".into());
            }
            ConfirmationFailure::Retryable => self.status = "needs_verify_code".into(),
        }
    }
}

#[cfg(test)]
mod tests;
