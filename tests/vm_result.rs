use sandbox_worker::executions::infrastructure::messaging::dto::vm_result::VmResult;
use serde_json::json;
use uuid::Uuid;

#[test]
fn rejects_mismatched_execution_attempt_or_invalid_output() {
    let execution = Uuid::new_v8([1; 16]);
    let attempt = Uuid::new_v8([2; 16]);
    for (id, reply_attempt, stdout) in [
        (attempt, attempt, "42".to_owned()),
        (execution, execution, "42".to_owned()),
        (execution, attempt, "42\0".to_owned()),
        (execution, attempt, "x".repeat(3 * 65536 + 1)),
    ] {
        let reply: VmResult = serde_json::from_value(json!({
            "execution_id": id, "attempt_id": reply_attempt,
            "stdout": stdout, "stderr": "", "exit_code": 0
        }))
        .unwrap();
        assert!(reply.into_result(execution, attempt).is_err());
    }
}
