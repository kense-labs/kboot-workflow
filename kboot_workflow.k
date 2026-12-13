// KBoot Durable Workflows — Multi-step stateful workflow engine that survives
// process restarts and deployments via deterministic step memoization, signal
// suspension (human approvals), durable sleep timers, and Saga compensation.

namespace kboot_workflow;

import std;
import json;
import kboot_ddd;
import kboot_orm;

decorator WorkflowDef(name: const u8[:], version: i64) on fn;

fn init_workflow_tables(db: const kboot_orm::Db&) -> kboot_ddd::DomainError {
    return kboot_orm::db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_workflows (
            id TEXT PRIMARY KEY,
            workflow_name TEXT NOT NULL,
            workspace_id TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'running',
            input_json TEXT NOT NULL DEFAULT '{}',
            output_json TEXT NOT NULL DEFAULT '{}',
            error_msg TEXT NOT NULL DEFAULT '',
            wake_at_ms INTEGER NOT NULL DEFAULT 0,
            waiting_signal TEXT NOT NULL DEFAULT '',
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_wf_status ON _kboot_workflows(status, wake_at_ms);

        CREATE TABLE IF NOT EXISTS _kboot_workflow_steps (
            workflow_id TEXT NOT NULL,
            step_key TEXT NOT NULL,
            status TEXT NOT NULL,
            result_json TEXT NOT NULL DEFAULT '{}',
            compensated INTEGER NOT NULL DEFAULT 0,
            completed_at_ms INTEGER NOT NULL,
            PRIMARY KEY (workflow_id, step_key)
        );

        CREATE TABLE IF NOT EXISTS _kboot_workflow_signals (
            id TEXT PRIMARY KEY,
            workflow_id TEXT NOT NULL,
            signal_name TEXT NOT NULL,
            payload_json TEXT NOT NULL DEFAULT '{}',
            consumed INTEGER NOT NULL DEFAULT 0,
            created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_wf_sig ON _kboot_workflow_signals(workflow_id, signal_name, consumed);
        """);
}

// Start a new durable workflow run and return its persistent workflow ID.
fn wf_start(db: const kboot_orm::Db&, name: const u8[:], workspace_id: const u8[:],
            input_json: const u8[:], id_out: u8[>..]&) -> kboot_ddd::DomainError {
    let wid = kboot_ddd::entity_id_new("wfr");
    let now = kboot_ddd::now_ms();
    let stmt, err = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_workflows
            (id, workflow_name, workspace_id, status, input_json, created_at_ms, updated_at_ms)
        VALUES (?, ?, ?, 'running', ?, ?, ?)
        """);
    if kboot_ddd::is_err(err) { return err; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, wid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, name);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, workspace_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, input_json);
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, now);
    let _ = kboot_orm::sqlite_bind_int(stmt, 6, now);
    if kboot_orm::sqlite_step(stmt) != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("wf_start_failed", "failed creating workflow run");
    }
    id_out.append(wid.raw[..]);
    return kboot_ddd::ok_err();
}

// Load a previously checkpointed step result if it already completed (replay safety!).
fn wf_load_step(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                result_out: u8[>..]&) -> bool {
    let stmt, err = kboot_orm::db_prepare(db,
        "SELECT result_json FROM _kboot_workflow_steps WHERE workflow_id = ? AND step_key = ? AND status = 'completed' LIMIT 1");
    if kboot_ddd::is_err(err) { return false; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, step_key);
    if kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW {
        kboot_orm::stmt_text(stmt, 0, result_out);
        return true;
    }
    return false;
}

// Save a workflow step checkpoint without ever overwriting an already-completed (or compensated) step.
fn wf_save_step(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                status: const u8[:], result_json: const u8[:]) -> kboot_ddd::DomainError {
    let stmt, err = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_workflow_steps
            (workflow_id, step_key, status, result_json, compensated, completed_at_ms)
        VALUES (?, ?, ?, ?, 0, ?)
        ON CONFLICT(workflow_id, step_key) DO UPDATE SET
            status = excluded.status,
            result_json = excluded.result_json,
            completed_at_ms = excluded.completed_at_ms
        WHERE _kboot_workflow_steps.status != 'completed'
        """);
    if kboot_ddd::is_err(err) { return err; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, step_key);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, status);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, result_json);
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, kboot_ddd::now_ms());
    if kboot_orm::sqlite_step(stmt) != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("wf_step_save_failed", "failed saving workflow step checkpoint");
    }
    return kboot_ddd::ok_err();
}

// Execute a durable checkpointed step! If already completed in an earlier run before a
// restart/suspend, returns the memoized output WITHOUT re-running `Body`.
fn wf_step<Body>(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                 result_out: u8[>..]&) -> bool {
    if wf_load_step(db, workflow_id, step_key, result_out) {
        return true;
    }
    var produced: u8[>..] = [];
    let ok = Body(produced);
    if !ok {
        let _ = wf_save_step(db, workflow_id, step_key, "failed", produced[..]);
        return false;
    }
    let _ = wf_save_step(db, workflow_id, step_key, "completed", produced[..]);
    result_out.append(produced[..]);
    return true;
}

// Mark a completed step as compensated during Saga rollback.
fn wf_mark_compensated(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:]) -> bool {
    let stmt, err = kboot_orm::db_prepare(db,
        "UPDATE _kboot_workflow_steps SET compensated = 1 WHERE workflow_id = ? AND step_key = ? AND status = 'completed' AND compensated = 0");
    if kboot_ddd::is_err(err) { return false; }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, step_key);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    return kboot_orm::sqlite_changes(db.handle) > 0;
}

// Deliver an external signal atomically inside BEGIN IMMEDIATE:
// inserts the signal and wakes the workflow if currently parked on that signal (prevents lost wakeup).
fn wf_deliver_signal(db: const kboot_orm::Db&, workflow_id: const u8[:], signal_name: const u8[:],
                     payload_json: const u8[:]) -> kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }

    let sid = kboot_ddd::entity_id_new("sig");
    let now = kboot_ddd::now_ms();
    let stmt, err = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_workflow_signals (id, workflow_id, signal_name, payload_json, consumed, created_at_ms)
        VALUES (?, ?, ?, ?, 0, ?)
        """);
    if kboot_ddd::is_err(err) {
        let _ = kboot_orm::db_rollback(db);
        return err;
    }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, sid.raw[..]);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, signal_name);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, payload_json);
    let _ = kboot_orm::sqlite_bind_int(stmt, 5, now);
    let rc = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rc != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_infra("wf_signal_insert_failed", "failed persisting workflow signal");
    }

    let upd, eu = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'running', waiting_signal = '', updated_at_ms = ?
        WHERE id = ? AND status = 'waiting_signal' AND waiting_signal = ?
        """);
    if kboot_ddd::is_err(eu) {
        let _ = kboot_orm::db_rollback(db);
        return eu;
    }
    let _ = kboot_orm::sqlite_bind_int(upd, 1, now);
    let _ = kboot_orm::sqlite_bind_text(upd, 2, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(upd, 3, signal_name);
    let _ = kboot_orm::sqlite_step(upd);
    kboot_orm::sqlite_finalize(upd);
    return kboot_orm::db_commit(db);
}

// Atomically wait for a named signal inside BEGIN IMMEDIATE:
// checks memoized step -> checks & consumes unconsumed signal -> or parks workflow in 'waiting_signal'.
// Serialized with wf_deliver_signal so a signal can never be stranded while workflow is parked.
fn wf_wait_signal(db: const kboot_orm::Db&, workflow_id: const u8[:], signal_name: const u8[:],
                  payload_out: u8[>..]&) -> bool {
    var step_key: u8[>..] = [];
    format(step_key, "signal:", signal_name);

    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false; }

    if wf_load_step(db, workflow_id, step_key[..], payload_out) {
        let _ = kboot_orm::db_rollback(db);
        return true;
    }

    let sel, err = kboot_orm::db_prepare(db, """
        SELECT id, payload_json FROM _kboot_workflow_signals
        WHERE workflow_id = ? AND signal_name = ? AND consumed = 0
        ORDER BY created_at_ms ASC LIMIT 1
        """);
    if kboot_ddd::is_err(err) {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    let _ = kboot_orm::sqlite_bind_text(sel, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(sel, 2, signal_name);
    if kboot_orm::sqlite_step(sel) == kboot_orm::SQLITE_ROW {
        var sig_id: u8[>..] = []; kboot_orm::stmt_text(sel, 0, sig_id);
        var pay: u8[>..] = []; kboot_orm::stmt_text(sel, 1, pay);
        kboot_orm::sqlite_finalize(sel);

        let upd, eu = kboot_orm::db_prepare(db,
            "UPDATE _kboot_workflow_signals SET consumed = 1 WHERE id = ? AND consumed = 0");
        if kboot_ddd::is_err(eu) {
            let _ = kboot_orm::db_rollback(db);
            return false;
        }
        let _ = kboot_orm::sqlite_bind_text(upd, 1, sig_id[..]);
        let _ = kboot_orm::sqlite_step(upd);
        kboot_orm::sqlite_finalize(upd);
        if kboot_orm::sqlite_changes(db.handle) == 0 {
            let _ = kboot_orm::db_rollback(db);
            return false;
        }
        let esave = wf_save_step(db, workflow_id, step_key[..], "completed", pay[..]);
        if kboot_ddd::is_err(esave) {
            let _ = kboot_orm::db_rollback(db);
            return false;
        }
        let wake, ew = kboot_orm::db_prepare(db, """
            UPDATE _kboot_workflows
            SET status = 'running', waiting_signal = '', updated_at_ms = ?
            WHERE id = ? AND status NOT IN ('completed', 'failed')
            """);
        if !kboot_ddd::is_err(ew) {
            let _ = kboot_orm::sqlite_bind_int(wake, 1, kboot_ddd::now_ms());
            let _ = kboot_orm::sqlite_bind_text(wake, 2, workflow_id);
            let _ = kboot_orm::sqlite_step(wake);
            kboot_orm::sqlite_finalize(wake);
        }
        if kboot_ddd::is_err(kboot_orm::db_commit(db)) { return false; }
        payload_out.append(pay[..]);
        return true;
    }
    kboot_orm::sqlite_finalize(sel);

    // Park workflow durably until signal arrives (only if non-terminal)
    let park, ep = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'waiting_signal', waiting_signal = ?, updated_at_ms = ?
        WHERE id = ? AND status = 'running'
        """);
    if !kboot_ddd::is_err(ep) {
        let _ = kboot_orm::sqlite_bind_text(park, 1, signal_name);
        let _ = kboot_orm::sqlite_bind_int(park, 2, kboot_ddd::now_ms());
        let _ = kboot_orm::sqlite_bind_text(park, 3, workflow_id);
        let _ = kboot_orm::sqlite_step(park);
        kboot_orm::sqlite_finalize(park);
    }
    let _ = kboot_orm::db_commit(db);
    return false;
}

// Durable sleep checkpoint: suspends workflow until `wake_at_ms` unless already elapsed or memoized.
fn wf_sleep(db: const kboot_orm::Db&, workflow_id: const u8[:], sleep_key: const u8[:],
            wake_at_ms: i64, now_ms: i64) -> bool {
    var step_key: u8[>..] = [];
    format(step_key, "sleep:", sleep_key);
    var dummy: u8[>..] = [];
    if wf_load_step(db, workflow_id, step_key[..], dummy) {
        return true;
    }
    if now_ms >= wake_at_ms {
        let _ = wf_save_step(db, workflow_id, step_key[..], "completed", "{\"woke\":true}");
        return true;
    }
    let park, ep = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'sleeping', wake_at_ms = ?, updated_at_ms = ?
        WHERE id = ? AND status = 'running'
        """);
    if !kboot_ddd::is_err(ep) {
        let _ = kboot_orm::sqlite_bind_int(park, 1, wake_at_ms);
        let _ = kboot_orm::sqlite_bind_int(park, 2, now_ms);
        let _ = kboot_orm::sqlite_bind_text(park, 3, workflow_id);
        let _ = kboot_orm::sqlite_step(park);
        kboot_orm::sqlite_finalize(park);
    }
    return false;
}

// Wake all sleeping workflows whose wake_at_ms <= now_ms. Returns number of woken workflows.
fn wf_wake_due_sleepers(db: const kboot_orm::Db&, now_ms: i64) -> i64 {
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'running', wake_at_ms = 0, updated_at_ms = ?
        WHERE status = 'sleeping' AND wake_at_ms > 0 AND wake_at_ms <= ?
        """);
    if kboot_ddd::is_err(err) { return 0; }
    let _ = kboot_orm::sqlite_bind_int(stmt, 1, now_ms);
    let _ = kboot_orm::sqlite_bind_int(stmt, 2, now_ms);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    return kboot_orm::sqlite_changes(db.handle);
}

fn wf_complete(db: const kboot_orm::Db&, workflow_id: const u8[:], output_json: const u8[:]) -> kboot_ddd::DomainError {
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'completed', output_json = ?, waiting_signal = '', wake_at_ms = 0, updated_at_ms = ?
        WHERE id = ? AND status NOT IN ('completed', 'failed')
        """);
    if kboot_ddd::is_err(err) { return err; }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, output_json);
    let _ = kboot_orm::sqlite_bind_int(stmt, 2, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, workflow_id);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if kboot_orm::sqlite_changes(db.handle) == 0 {
        return kboot_ddd::err_conflict("wf_already_terminal", "workflow is already completed or failed");
    }
    return kboot_ddd::ok_err();
}

fn wf_fail(db: const kboot_orm::Db&, workflow_id: const u8[:], error_msg: const u8[:]) -> kboot_ddd::DomainError {
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'failed', error_msg = ?, waiting_signal = '', wake_at_ms = 0, updated_at_ms = ?
        WHERE id = ? AND status NOT IN ('completed', 'failed')
        """);
    if kboot_ddd::is_err(err) { return err; }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, error_msg);
    let _ = kboot_orm::sqlite_bind_int(stmt, 2, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, workflow_id);
    let _ = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if kboot_orm::sqlite_changes(db.handle) == 0 {
        return kboot_ddd::err_conflict("wf_already_terminal", "workflow is already completed or failed");
    }
    return kboot_ddd::ok_err();
}

fn wf_status(db: const kboot_orm::Db&, workflow_id: const u8[:], status_out: u8[>..]&) -> bool {
    let stmt, err = kboot_orm::db_prepare(db, "SELECT status FROM _kboot_workflows WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(err) { return false; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, workflow_id);
    if kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW {
        kboot_orm::stmt_text(stmt, 0, status_out);
        return true;
    }
    return false;
}

// ---------------------------------------------------------------------------
// Compile-Time Declarative `@WorkflowDef` Auto-Discovery (v0.4.0)
// Workflows live in `namespace kboot_workflows`:
//   @kboot_workflow::WorkflowDef("payout_saga", 1)
//   fn kboot_workflows::payout_saga(db: const kboot_orm::Db&, ctx: Ctx&, workflow_id: const u8[:]) -> bool
// ---------------------------------------------------------------------------

fn dispatch_workflow<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, workflow_id: const u8[:]) -> bool, kboot_ddd::DomainError {
    let sel, es = kboot_orm::db_prepare(db, "SELECT workflow_name FROM _kboot_workflows WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false, es; }
    let _ = kboot_orm::sqlite_bind_text(sel, 1, workflow_id);
    if kboot_orm::sqlite_step(sel) != kboot_orm::SQLITE_ROW {
        kboot_orm::sqlite_finalize(sel);
        return false, kboot_ddd::err_not_found("workflow", workflow_id);
    }
    var wf_name: u8[>..] = [];
    kboot_orm::stmt_text(sel, 0, wf_name);
    kboot_orm::sqlite_finalize(sel);

    const for <Name, Runner, Meta> in decorated<WorkflowDef, namespace kboot_workflows> {
        if Meta.name == wf_name[..] {
            let done = Runner(db, ctx, workflow_id);
            return done, kboot_ddd::ok_err();
        }
    }
    return false, kboot_ddd::err_not_found("workflow_def", wf_name[..]);
}

fn workflows_manifest_json(out: u8[>..]&) {
    out.push('[');
    var count: i64 = 0;
    const for <Name, Runner, Meta> in decorated<WorkflowDef, namespace kboot_workflows> {
        if count > 0 { out.push(','); }
        out.append("{\"handler\":"); json::format_string(out, Name);
        out.append(",\"name\":"); json::format_string(out, Meta.name);
        out.append(",\"version\":"); json::format_int(out, Meta.version);
        out.push('}');
        count += 1;
    }
    out.push(']');
}
