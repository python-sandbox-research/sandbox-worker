use crate::support::job::job;
use crate::support::phase::Phase;
use sandbox_framework::analysis::{analysis_result::AnalysisResult, analyzer::Analyzer};
use sandbox_framework::code::source_code::SourceCode;
use sandbox_framework::error::Error;
use sandbox_framework::execution::{
    execution_job::ExecutionJob, execution_plan::ExecutionPlan, execution_result::ExecutionResult,
    executor::Executor,
};
use sandbox_framework::files::{
    file_decision::FileDecision, file_mode::FileMode, file_request::FileRequest,
};
use sandbox_framework::session::{
    access_policy::AccessPolicy, data_access::DataAccess, session_context::SessionContext,
    session_controller::SessionController, session_state::SessionState,
    state_changes::StateChanges,
};
use sandbox_worker::application::ports::execution_store::ExecutionStore;
use sandbox_worker::application::ports::execution_transaction::ExecutionTransaction;
use sandbox_worker::infrastructure::db::repository::inbox::Inbox;
use std::sync::Mutex;

pub struct PipelineProbe {
    pub events: Mutex<Vec<Phase>>,
    pub job: ExecutionJob,
    pub session: SessionContext,
    pub analysis: AnalysisResult,
    pub plan: ExecutionPlan,
    pub result: ExecutionResult,
    pub changes: StateChanges,
    pub failure: Option<Phase>,
}

impl PipelineProbe {
    pub fn new(failure: Option<Phase>) -> Self {
        let session = SessionContext {
            state: [
                ("price".into(), b"10".to_vec()),
                ("secret".into(), b"hidden".to_vec()),
            ]
            .into(),
            permissions: AccessPolicy::default(),
        };
        Self {
            events: Default::default(),
            job: job(1, "session", 1),
            analysis: AnalysisResult {
                inputs: vec![DataAccess::Variable("price".into())],
                writes: vec![DataAccess::Variable("price".into())],
                files: vec![FileRequest {
                    path: "/reports/computed.csv".into(),
                    mode: FileMode::Read,
                }],
            },
            plan: ExecutionPlan {
                policy: session.permissions.clone(),
                projection: [("price".into(), b"10".to_vec())].into(),
            },
            result: ExecutionResult {
                projection: [
                    ("price".into(), b"11".to_vec()),
                    ("secret".into(), b"untrusted overwrite".to_vec()),
                ]
                .into(),
                retained_keys: Default::default(),
            },
            changes: StateChanges {
                updates: [("price".into(), b"11".to_vec())].into(),
                removed: vec![],
            },
            session,
            failure,
        }
    }

    pub async fn seed(&self, inbox: &Inbox) {
        inbox.receive(&self.job).await.unwrap();
        let mut tx = inbox.begin().await.unwrap();
        tx.save_state(&self.job.session_id, &self.session.state)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    fn enter(&self, phase: Phase) -> Result<(), Error> {
        self.events.lock().unwrap().push(phase);
        if self.failure == Some(phase) {
            let kind = if phase == Phase::Execute {
                std::io::ErrorKind::TimedOut
            } else {
                std::io::ErrorKind::Other
            };
            return Err(std::io::Error::new(kind, format!("failed at {phase:?}")).into());
        }
        Ok(())
    }
}

impl Analyzer for &PipelineProbe {
    async fn analyze(&self, code: &SourceCode) -> Result<AnalysisResult, Error> {
        self.enter(Phase::Analyze)?;
        assert_eq!(code, &self.job.code);
        Ok(self.analysis.clone())
    }
}

impl SessionController for &PipelineProbe {
    fn prepare(
        &self,
        session: &SessionContext,
        analysis: &AnalysisResult,
    ) -> Result<ExecutionPlan, Error> {
        self.enter(Phase::Prepare)?;
        assert_eq!(session, &self.session);
        assert_eq!(analysis, &self.analysis);
        Ok(self.plan.clone())
    }

    async fn authorize_file(
        &self,
        policy: &AccessPolicy,
        request: &FileRequest,
    ) -> Result<FileDecision, Error> {
        self.enter(Phase::FileAccess)?;
        assert_eq!(policy, &self.plan.policy);
        assert_eq!(request, &self.analysis.files[0]);
        Ok(FileDecision::Denied)
    }

    fn validate_result(
        &self,
        session: &SessionContext,
        plan: &ExecutionPlan,
        result: &ExecutionResult,
    ) -> Result<StateChanges, Error> {
        self.enter(Phase::Validate)?;
        assert_eq!(session, &self.session);
        assert_eq!(plan, &self.plan);
        assert_eq!(result, &self.result);
        Ok(self.changes.clone())
    }

    fn apply_changes(
        &self,
        session: &SessionContext,
        changes: StateChanges,
    ) -> Result<SessionState, Error> {
        self.enter(Phase::Apply)?;
        assert_eq!(session, &self.session);
        assert_eq!(changes, self.changes);
        let mut state = session.state.clone();
        state.extend(changes.updates);
        Ok(state)
    }
}

impl Executor for &PipelineProbe {
    async fn execute(
        &self,
        job: &ExecutionJob,
        plan: &ExecutionPlan,
        controller: &impl SessionController,
    ) -> Result<ExecutionResult, Error> {
        self.enter(Phase::Execute)?;
        assert_eq!(job, &self.job);
        assert_eq!(plan, &self.plan);
        assert!(!plan.projection.contains_key("secret"));
        // A guest may handle a denied file operation and still finish the step.
        let access = controller
            .authorize_file(&plan.policy, &self.analysis.files[0])
            .await?;
        assert_eq!(access, FileDecision::Denied);
        Ok(self.result.clone())
    }
}
