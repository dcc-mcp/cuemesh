//! The Tauri host keeps this capability, never the listener or a WebView.
//! Only a small set of reconstructed requests can reach the private router.
use super::*;
use axum::body::Body;
use axum::http::HeaderValue;
use std::collections::BTreeSet;
use std::sync::Weak;
use tokio::sync::watch;
use tower::ServiceExt;

mod request;
#[cfg(test)]
mod tests;

/// Shared with the scheduler. There is no credential in this binding.
/// The generation fences stored admissions across restarts.
pub(crate) struct Binding {
    pub(super) generation: Uuid,
    instance: String,
    directory: Weak<Directory>,
    scope: Weak<accounts::AccountScope>,
    leads: BTreeSet<String>,
    active: watch::Sender<bool>,
}

impl Binding {
    pub(super) fn allows(&self, state: &AppState, id: &str) -> bool {
        *self.active.borrow()
            && self.instance == state.instance_id
            && state.owner_pid == Some(std::process::id())
            && self.directory.ptr_eq(&Arc::downgrade(&state.directory))
            && self.scope.ptr_eq(&Arc::downgrade(&state.scope))
            && self.leads.contains(id)
    }

    pub(crate) fn revoke(&self) {
        self.active.send_replace(false);
    }

    pub(crate) fn revoke_on_exit(&self) -> impl Drop + 'static {
        struct OnExit(watch::Sender<bool>);
        impl Drop for OnExit {
            fn drop(&mut self) {
                self.0.send_replace(false);
            }
        }
        OnExit(self.active.clone())
    }
}

/// Opaque, process-local management access. Hold this in native code and
/// revoke it on host teardown. Never attach it to a generic IPC proxy.
pub struct DesktopManagement {
    binding: Arc<Binding>,
    service: Router,
    credential: HeaderValue,
}

impl AppState {
    /// Opt in after sealing the manifest directory and native host policy,
    /// before sharing the returned tokenless state with the listener.
    pub fn with_desktop_management(
        mut self,
        agent_ids: &[&str],
    ) -> Result<(Self, DesktopManagement), ServerError> {
        if !local(&self)
            || !self.allows_anonymous_owner()
            || self.owner_pid != Some(std::process::id())
            || self.isolation.is_some()
            || self.deployment.is_some()
            || self.desktop_management.is_some()
            || agent_ids.len() > 32
        {
            return Err(ServerError::Forbidden);
        }
        let mut leads = BTreeSet::new();
        for id in agent_ids {
            registered_lead(&self, id)?;
            if !leads.insert((*id).to_owned()) {
                return Err(ServerError::Forbidden);
            }
        }
        let binding = Arc::new(Binding {
            generation: Uuid::new_v4(),
            instance: self.instance_id.clone(),
            directory: Arc::downgrade(&self.directory),
            scope: Arc::downgrade(&self.scope),
            leads,
            active: watch::channel(true).0,
        });
        self.desktop_management = Some(binding.clone());

        // Use the normal authentication and route guards. This state is
        // never returned to the host, served over TCP or used by the worker.
        let (private, credential) = private_state(&self)?;
        let handle = DesktopManagement {
            binding,
            service: router(private),
            credential,
        };
        Ok((self, handle))
    }
}

fn private_state(state: &AppState) -> Result<(AppState, HeaderValue), ServerError> {
    let mut private = state.clone();
    let secret = Uuid::new_v4().simple().to_string();
    let mut credential =
        HeaderValue::from_str(&format!("Bearer {secret}")).map_err(|_| ServerError::Forbidden)?;
    credential.set_sensitive(true);
    private.token = Some(secret);
    Ok((private, credential))
}

impl DesktopManagement {
    /// Dispatch one relative request from the verified native main window.
    /// Never pass through a browser request, arbitrary URL or external headers.
    pub async fn request(&self, request: Request<Body>) -> Result<Response, ServerError> {
        let mut active = self.binding.active.subscribe();
        if !*active.borrow_and_update() {
            return Err(ServerError::Forbidden);
        }
        tokio::select! {
            biased;
            _ = active.changed() => Err(ServerError::Forbidden),
            response = self.dispatch(request) => response,
        }
    }

    async fn dispatch(&self, request: Request<Body>) -> Result<Response, ServerError> {
        let mut internal = request::prepare(request, &self.binding).await?;
        if !*self.binding.active.borrow() {
            return Err(ServerError::Forbidden);
        }
        internal
            .headers_mut()
            .insert(header::AUTHORIZATION, self.credential.clone());
        let response = self
            .service
            .clone()
            .oneshot(internal)
            .await
            .unwrap_or_else(|never| match never {});
        Ok(response)
    }

    /// Invalidates every shared reference, pending request and live Bot grant.
    pub fn revoke(&self) {
        self.binding.revoke();
    }
}

impl Drop for DesktopManagement {
    fn drop(&mut self) {
        self.revoke();
    }
}
