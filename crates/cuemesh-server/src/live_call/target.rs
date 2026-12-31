//! A live DCC call keeps the same local registration until hang-up.
use super::*;

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct DccTarget {
    app: String,
    instance_id: String,
    pid: u32,
    // Only a freshly verified registration can initialize this call's pin.
    // With no launch metadata, a replacement reusing every field is indistinguishable.
    #[serde(skip)]
    launch_fingerprint: std::sync::OnceLock<String>,
}

impl DccTarget {
    pub(super) fn verified_launch(&self) -> Option<&str> {
        self.launch_fingerprint.get().map(String::as_str)
    }

    pub(super) async fn verify(&self, state: &AppState) -> Result<(), LiveCallError> {
        conversations::identifier(&self.app, "dccTarget.app")?;
        conversations::identifier(&self.instance_id, "dccTarget.instanceId")?;
        state.require_dcc(Some(&self.instance_id), crate::Operation::Read)?;
        if self.pid == 0 {
            return Err(LiveCallError::InvalidRequest(
                "dccTarget.pid must be a local process ID".into(),
            ));
        }
        let observed = dcc_context::verified_launch(state, &self.app, &self.instance_id, self.pid)
            .await
            .map_err(|_| LiveCallError::DccTargetChanged)?;
        if self.launch_fingerprint.get_or_init(|| observed.clone()) != &observed {
            return Err(LiveCallError::DccTargetChanged);
        }
        Ok(())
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

impl AppState {
    /// A queued voice task can outlive its call. The account's admission
    /// record identifies the owner; context alone cannot select a new call.
    pub(crate) async fn inspect_live_dcc_turn(
        &self,
        task: &TaskRecord,
        session_id: &str,
        app: &str,
        id: &str,
        pid: Option<u32>,
    ) -> Result<Value, ServerError> {
        let owner = self
            .store
            .voice_call_for_run(&task.id)
            .await?
            .ok_or(ServerError::DccTargetChanged)?;
        let call = self
            .live_calls
            .calls
            .lock()
            .await
            .get(&owner)
            .cloned()
            .ok_or(ServerError::DccTargetChanged)?;
        let target = call
            .dcc_target
            .as_ref()
            .ok_or(ServerError::DccTargetChanged)?;
        let attrs = &task.context.as_ref().ok_or(ServerError::DccTargetChanged)?["attrs"];
        if task.session_id.as_deref() != Some(session_id)
            || session_id != call.session_id
            || task.agent_id != call.agent_id
            || attrs["call_id"] != owner
            || attrs["dcc_lock"] != target.instance_id
            || app != target.app
            || id != target.instance_id
            || pid != Some(target.pid)
            || call.closed.load(std::sync::atomic::Ordering::SeqCst)
            || self.live_calls.is_shutting_down()
        {
            return Err(ServerError::DccTargetChanged);
        }
        let expected = target
            .launch_fingerprint
            .get()
            .ok_or(ServerError::DccTargetChanged)?;
        let receipt = self
            .dcc_mcp_adapter
            .inspect_instance_for_pid_guarded(app, id, pid, |identity| {
                &conversations::digest(identity) == expected
            })
            .await?;
        // Do not hold the admission lock while the gateway is responding.
        let _admission = call
            .enter(self)
            .await
            .map_err(|_| ServerError::DccTargetChanged)?;
        Ok(receipt)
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
            .filter(|prepared| prepared.matches_registration(pending))
            .ok_or_else(|| LiveCallError::NotFound("approval already resolved".into()))?;
        if decision == "allow" {
            if let Some(target) = &self.dcc_target {
                target.verify(state).await?;
            }
        }
        let _turn = self.interrupt_lock.lock().await;
        let _admission = self.enter(state).await?;
        state
            .pending_run_approvals
            .commit_decision(state, prepared.spoken())
            .await?;
        Ok(())
    }
    pub(super) async fn dismiss(
        &self,
        state: &AppState,
        pending: &run_approvals::PendingApprovalInspect,
        actor: &str,
    ) -> Result<(), LiveCallError> {
        let _turn = self.interrupt_lock.lock().await;
        let _admission = self.enter(state).await?;
        state
            .pending_run_approvals
            .dismiss_voice_request(state, pending, actor)
            .await?;
        Ok(())
    }
}
