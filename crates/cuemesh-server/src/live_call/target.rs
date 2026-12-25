//! A live DCC call keeps the same local registration until hang-up.
use super::*;

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct DccTarget {
    app: String,
    instance_id: String,
    pid: u32,
}

impl DccTarget {
    pub(super) async fn verify(&self, state: &AppState) -> Result<(), LiveCallError> {
        conversations::identifier(&self.app, "dccTarget.app")?;
        conversations::identifier(&self.instance_id, "dccTarget.instanceId")?;
        if self.pid == 0 {
            return Err(LiveCallError::InvalidRequest(
                "dccTarget.pid must be a local process ID".into(),
            ));
        }
        state
            .dcc_mcp_adapter
            .verify_local_instance(&self.app, &self.instance_id, self.pid)
            .await
            .map_err(|_| LiveCallError::DccTargetChanged)
    }

    pub(super) fn context(&self, mut attrs: serde_json::Map<String, Value>) -> Value {
        attrs.insert("gateway_session".into(), json!(self.instance_id));
        attrs.insert("dcc_lock".into(), json!(self.instance_id));
        attrs.insert("pid".into(), json!(self.pid));
        json!({"kind":"dcc", "app":self.app, "attrs":attrs})
    }

    /// A shared conversation can also contain approvals from a different call.
    pub(super) async fn check_approval(
        &self,
        state: &AppState,
        call: &ActiveCall,
        run_id: &str,
    ) -> Result<(), LiveCallError> {
        let task = state.store.get_task(run_id).await?;
        if let Some(task) = task {
            let ctx = task.context.unwrap_or_default();
            if task.status == "running"
                && task.session_id.as_deref() == Some(call.session_id.as_str())
                && ctx["kind"] == "dcc"
                && ctx["app"] == self.app
                && ctx["attrs"]["call_id"] == call.call_id
                && ctx["attrs"]["gateway_session"] == self.instance_id
                && ctx["attrs"]["pid"] == self.pid
            {
                return Ok(());
            }
        }
        Err(LiveCallError::InvalidRequest(
            "Review the pending request in its original conversation".into(),
        ))
    }
}

impl ActiveCall {
    /// Do not hold the registry locks over slow preparation, gateway I/O or storage.
    pub(super) async fn enter<'a>(
        &'a self,
        state: &AppState,
    ) -> Result<tokio::sync::MutexGuard<'a, ()>, LiveCallError> {
        let lock = self.admission.lock().await;
        if self.closed.load(std::sync::atomic::Ordering::SeqCst)
            || state.live_calls.is_shutting_down()
            || !state
                .live_calls
                .calls
                .lock()
                .await
                .contains_key(&self.call_id)
        {
            return Err(LiveCallError::NotFound("live call is closed".into()));
        }
        Ok(lock)
    }

    pub(super) async fn retire(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        // An already committed turn belongs to the conversation. Wait for its
        // receipt to be registered before publishing closure.
        let _admission = self.admission.lock().await;
    }

    pub(super) fn receipt(&self, mut data: Value) -> Value {
        if let Some(target) = &self.dcc_target {
            data["dccTarget"] = json!(target);
        }
        data
    }

    pub(super) async fn decide(
        &self,
        state: &AppState,
        pending: &run_approvals::PendingApprovalInspect,
        option: &str,
        decision: &str,
        actor: &str,
    ) -> Result<(), LiveCallError> {
        let prepared = state
            .pending_run_approvals
            .prepare_decision(
                state,
                &pending.run_id,
                &pending.approval_id,
                Some(option),
                Some(decision),
                "voice",
                actor,
            )
            .await?
            .ok_or_else(|| LiveCallError::NotFound("approval already resolved".into()))?;
        let _turn = self.interrupt_lock.lock().await;
        let _admission = self.enter(state).await?;
        state
            .pending_run_approvals
            .commit_decision(state, prepared)
            .await?;
        Ok(())
    }

    pub(super) async fn cancel_pending(
        &self,
        state: &AppState,
        run_id: &str,
    ) -> Result<usize, LiveCallError> {
        let _turn = self.interrupt_lock.lock().await;
        let _admission = self.enter(state).await?;
        Ok(if self.dcc_target.is_some() {
            state.pending_run_approvals.cancel_for_run(run_id).await
        } else {
            state
                .pending_run_approvals
                .cancel_for_session(&self.session_id)
                .await
        })
    }
}
