// KBoot Durable Workflows — Multi-step stateful workflow engine that survives
// process restarts and deployments via deterministic step memoization, signal
// suspension (human approvals), durable sleep timers, and Saga compensation.

namespace kboot_workflow;

import std;
import json;
import kboot_ddd;
import kboot_orm;

// Async-First default workflow decorator (`on async fn`) + `*Sync` escape hatch (`on fn`)
decorator WorkflowDef(name: const u8[:], version: i64) on async fn;
decorator WorkflowDefSync(name: const u8[:], version: i64) on fn;

fn init_workflow_tables(db: const kboot_orm::Db&) -> kboot_ddd::DomainError {
    let e_lock = kboot_orm::init_cache_and_lock_tables(db);
    if kboot_ddd::is_err(e_lock) { return e_lock; }
    return kboot_orm::db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_workflows (
            id TEXT PRIMARY KEY,
            workflow_name TEXT NOT NULL,
            workspace_id TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'running',
            input_json TEXT NOT NULL DEFAULT '{}',
            output_json TEXT NOT NULL DEFAULT '{}',
            error_msg TEXT NOT NULL DEFAULT '',
            wake_at_ms BIGINT NOT NULL DEFAULT 0,
            waiting_signal TEXT NOT NULL DEFAULT '',
            created_at_ms BIGINT NOT NULL,
            updated_at_ms BIGINT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_wf_status ON _kboot_workflows(status, wake_at_ms);

        CREATE TABLE IF NOT EXISTS _kboot_workflow_steps (
            workflow_id TEXT NOT NULL,
            step_key TEXT NOT NULL,
            status TEXT NOT NULL,
            result_json TEXT NOT NULL DEFAULT '{}',
            compensated INTEGER NOT NULL DEFAULT 0,
            completed_at_ms BIGINT NOT NULL,
            PRIMARY KEY (workflow_id, step_key)
        );

        CREATE TABLE IF NOT EXISTS _kboot_workflow_signals (
            id TEXT PRIMARY KEY,
            workflow_id TEXT NOT NULL,
            signal_name TEXT NOT NULL,
            payload_json TEXT NOT NULL DEFAULT '{}',
            consumed INTEGER NOT NULL DEFAULT 0,
            created_at_ms BIGINT NOT NULL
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

// Load a previously checkpointed, non-compensated step result if it already completed (replay safety!).
fn wf_load_step(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                result_out: u8[>..]&) -> bool {
    let stmt, err = kboot_orm::db_prepare(db,
        "SELECT result_json FROM _kboot_workflow_steps WHERE workflow_id = ? AND step_key = ? AND status = 'completed' AND compensated = 0 LIMIT 1");
    if kboot_ddd::is_err(err) { return false; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, step_key);
    if kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW {
        result_out.clear();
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
        WHERE _kboot_workflow_steps.status != 'completed' AND _kboot_workflow_steps.compensated = 0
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

// Returns 1 if step is compensated, 0 if not, -1 on SQLite error.
fn wf_is_step_compensated(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:]) -> i32 {
    let cchk, ecc = kboot_orm::db_prepare(db,
        "SELECT 1 FROM _kboot_workflow_steps WHERE workflow_id = ? AND step_key = ? AND compensated != 0 LIMIT 1");
    if kboot_ddd::is_err(ecc) { return -1; }
    let _ = kboot_orm::sqlite_bind_text(cchk, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(cchk, 2, step_key);
    let crc = kboot_orm::sqlite_step(cchk);
    kboot_orm::sqlite_finalize(cchk);
    if crc == kboot_orm::SQLITE_ROW { return 1; }
    return if crc == kboot_orm::SQLITE_DONE { 0 } else { -1 };
}

// Execute a durable checkpointed step! If already completed in an earlier run before a
// restart/suspend, returns the memoized output WITHOUT re-running `Body`.
// Refuses to execute on missing/terminal workflows or already-compensated Saga steps.
fn wf_step<Body>(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                 result_out: u8[>..]&) -> bool {
    if wf_is_step_compensated(db, workflow_id, step_key) != 0 { return false; }

    if wf_load_step(db, workflow_id, step_key, result_out) {
        return true;
    }
    // Verify workflow exists and is non-terminal before executing Body
    var wst: u8[>..] = [];
    if !wf_status(db, workflow_id, wst) || wst[..] == "completed" || wst[..] == "failed" {
        return false;
    }
    var produced: u8[>..] = [];
    let ok = Body(produced);
    if !ok {
        let _ = wf_save_step(db, workflow_id, step_key, "failed", produced[..]);
        return false;
    }
    let esave = wf_save_step(db, workflow_id, step_key, "completed", produced[..]);
    if kboot_ddd::is_err(esave) {
        return false;
    }
    // If a concurrent runner already persisted 'completed', return the canonical memoized value
    if kboot_orm::sqlite_changes(db.handle) == 0 {
        return wf_load_step(db, workflow_id, step_key, result_out);
    }
    result_out.clear();
    result_out.append(produced[..]);
    return true;
}

// Mark a completed step as compensated during Saga rollback (refused on terminal workflows).
fn wf_mark_compensated(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:]) -> bool {
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflow_steps SET compensated = 1
        WHERE workflow_id = ? AND step_key = ? AND status = 'completed' AND compensated = 0
          AND EXISTS (SELECT 1 FROM _kboot_workflows WHERE id = ? AND status NOT IN ('completed', 'failed'))
        """);
    if kboot_ddd::is_err(err) { return false; }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 2, step_key);
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, workflow_id);
    let rc = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rc != kboot_orm::SQLITE_DONE { return false; }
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
    let rcu = kboot_orm::sqlite_step(upd);
    kboot_orm::sqlite_finalize(upd);
    if rcu != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return kboot_ddd::err_infra("wf_signal_wake_failed", "failed waking workflow for signal");
    }
    let ec = kboot_orm::db_commit(db);
    return ec;
}

// Acquire an exclusive distributed lease for executing a workflow instance (prevents concurrent replay races).
fn wf_acquire_lease(db: const kboot_orm::Db&, workflow_id: const u8[:], ttl_ms: i64, now_ms: i64,
                    lease_out: kboot_orm::DistributedLock&) -> bool, kboot_ddd::DomainError {
    var lname: u8[>..] = [];
    format(lname, "wf:", workflow_id);
    return kboot_orm::lock_acquire(db, lname[..], ttl_ms, now_ms, lease_out);
}

fn wf_release_lease(db: const kboot_orm::Db&, lease: const kboot_orm::DistributedLock&) -> bool {
    let ok, _ = kboot_orm::lock_release(db, lease);
    return ok;
}

// Atomically wait for a named signal with explicit `step_key` and structured DomainError reporting.
fn wf_wait_signal_checked(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                          signal_name: const u8[:], payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }

    let comp = wf_is_step_compensated(db, workflow_id, step_key);
    if comp != 0 {
        let _ = kboot_orm::db_rollback(db);
        if comp > 0 { return false, kboot_ddd::err_conflict("wf_step_compensated", "workflow signal step was already compensated"); }
        return false, kboot_ddd::err_infra("wf_step_check_failed", "failed checking workflow step compensation state");
    }

    if wf_load_step(db, workflow_id, step_key, payload_out) {
        let _ = kboot_orm::db_rollback(db);
        return true, kboot_ddd::ok_err();
    }

    // Refuse to consume signals on terminal or missing workflows
    let wchk, ewc = kboot_orm::db_prepare(db, "SELECT status FROM _kboot_workflows WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(ewc) {
        let _ = kboot_orm::db_rollback(db);
        return false, ewc;
    }
    let _ = kboot_orm::sqlite_bind_text(wchk, 1, workflow_id);
    var wf_st: u8[>..] = [];
    let wrc = kboot_orm::sqlite_step(wchk);
    if wrc == kboot_orm::SQLITE_ROW {
        kboot_orm::stmt_text(wchk, 0, wf_st);
    }
    kboot_orm::sqlite_finalize(wchk);
    if wrc != kboot_orm::SQLITE_ROW {
        let _ = kboot_orm::db_rollback(db);
        return false, kboot_ddd::err_not_found("workflow", workflow_id);
    }
    if wf_st[..] == "completed" || wf_st[..] == "failed" {
        let _ = kboot_orm::db_rollback(db);
        return false, kboot_ddd::err_conflict("wf_already_terminal", "cannot wait on signal for terminal workflow");
    }

    let sel, err = kboot_orm::db_prepare(db, """
        SELECT id, payload_json FROM _kboot_workflow_signals
        WHERE workflow_id = ? AND signal_name = ? AND consumed = 0
        ORDER BY created_at_ms ASC LIMIT 1
        """);
    if kboot_ddd::is_err(err) {
        let _ = kboot_orm::db_rollback(db);
        return false, err;
    }
    let _ = kboot_orm::sqlite_bind_text(sel, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(sel, 2, signal_name);
    let src = kboot_orm::sqlite_step(sel);
    if src == kboot_orm::SQLITE_ROW {
        var sig_id: u8[>..] = []; kboot_orm::stmt_text(sel, 0, sig_id);
        var pay: u8[>..] = []; kboot_orm::stmt_text(sel, 1, pay);
        kboot_orm::sqlite_finalize(sel);

        let upd, eu = kboot_orm::db_prepare(db,
            "UPDATE _kboot_workflow_signals SET consumed = 1 WHERE id = ? AND consumed = 0");
        if kboot_ddd::is_err(eu) {
            let _ = kboot_orm::db_rollback(db);
            return false, eu;
        }
        let _ = kboot_orm::sqlite_bind_text(upd, 1, sig_id[..]);
        let rcu = kboot_orm::sqlite_step(upd);
        kboot_orm::sqlite_finalize(upd);
        if rcu != kboot_orm::SQLITE_DONE || kboot_orm::sqlite_changes(db.handle) == 0 {
            let _ = kboot_orm::db_rollback(db);
            return false, kboot_ddd::err_conflict("wf_signal_raced", "signal already consumed concurrently");
        }
        let esave = wf_save_step(db, workflow_id, step_key, "completed", pay[..]);
        if kboot_ddd::is_err(esave) || kboot_orm::sqlite_changes(db.handle) == 0 {
            let _ = kboot_orm::db_rollback(db);
            return false, if kboot_ddd::is_err(esave) { esave } else { kboot_ddd::err_conflict("wf_step_conflict", "signal checkpoint could not be updated") };
        }
        let wake, ew = kboot_orm::db_prepare(db, """
            UPDATE _kboot_workflows
            SET status = 'running', waiting_signal = '', wake_at_ms = 0, updated_at_ms = ?
            WHERE id = ? AND status NOT IN ('completed', 'failed')
            """);
        if kboot_ddd::is_err(ew) {
            let _ = kboot_orm::db_rollback(db);
            return false, ew;
        }
        let _ = kboot_orm::sqlite_bind_int(wake, 1, kboot_ddd::now_ms());
        let _ = kboot_orm::sqlite_bind_text(wake, 2, workflow_id);
        let rcw = kboot_orm::sqlite_step(wake);
        kboot_orm::sqlite_finalize(wake);
        if rcw != kboot_orm::SQLITE_DONE {
            let _ = kboot_orm::db_rollback(db);
            return false, kboot_ddd::err_infra("wf_wake_failed", "failed updating workflow state after signal");
        }
        let ec = kboot_orm::db_commit(db);
        if kboot_ddd::is_err(ec) {
            return false, ec;
        }
        payload_out.clear();
        payload_out.append(pay[..]);
        return true, kboot_ddd::ok_err();
    }
    kboot_orm::sqlite_finalize(sel);
    if src != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return false, kboot_ddd::err_infra("wf_signal_query_failed", "failed querying pending workflow signals");
    }

    // Park workflow durably until signal arrives (only if non-terminal; updates waiting_signal even from sleeping/prior wait)
    let park, ep = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'waiting_signal', waiting_signal = ?, wake_at_ms = 0, updated_at_ms = ?
        WHERE id = ? AND status NOT IN ('completed', 'failed')
        """);
    if kboot_ddd::is_err(ep) {
        let _ = kboot_orm::db_rollback(db);
        return false, ep;
    }
    let _ = kboot_orm::sqlite_bind_text(park, 1, signal_name);
    let _ = kboot_orm::sqlite_bind_int(park, 2, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_bind_text(park, 3, workflow_id);
    let rcp = kboot_orm::sqlite_step(park);
    kboot_orm::sqlite_finalize(park);
    if rcp != kboot_orm::SQLITE_DONE || kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return false, kboot_ddd::err_infra("wf_park_failed", "failed parking workflow on signal");
    }
    let ec2 = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec2) {
        return false, ec2;
    }
    return false, kboot_ddd::ok_err();
}

// Atomically wait for a named signal with an explicit checkpoint `step_key` (allows waiting on same signal name multiple times).
fn wf_wait_signal_step(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                       signal_name: const u8[:], payload_out: u8[>..]&) -> bool {
    let ok, _ = wf_wait_signal_checked(db, workflow_id, step_key, signal_name, payload_out);
    return ok;
}

// Atomically wait for a named signal inside BEGIN IMMEDIATE.
fn wf_wait_signal(db: const kboot_orm::Db&, workflow_id: const u8[:], signal_name: const u8[:],
                  payload_out: u8[>..]&) -> bool {
    var step_key: u8[>..] = [];
    format(step_key, "signal:", signal_name);
    return wf_wait_signal_step(db, workflow_id, step_key[..], signal_name, payload_out);
}

// Durable sleep checkpoint: persists the initial absolute `wake_at_ms` so replays never re-sleep on relative deadlines.
fn wf_sleep(db: const kboot_orm::Db&, workflow_id: const u8[:], sleep_key: const u8[:],
            wake_at_ms: i64, now_ms: i64) -> bool {
    var step_key: u8[>..] = [];
    format(step_key, "sleep:", sleep_key);
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false; }

    if wf_is_step_compensated(db, workflow_id, step_key[..]) != 0 {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }

    var dummy: u8[>..] = [];
    if wf_load_step(db, workflow_id, step_key[..], dummy) {
        let _ = kboot_orm::db_rollback(db);
        return true;
    }

    // Refuse to sleep or advance step checkpoints on missing or terminal workflows
    let wchk, ewc = kboot_orm::db_prepare(db, "SELECT status FROM _kboot_workflows WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(ewc) {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    let _ = kboot_orm::sqlite_bind_text(wchk, 1, workflow_id);
    var wf_st: u8[>..] = [];
    let wrc = kboot_orm::sqlite_step(wchk);
    if wrc == kboot_orm::SQLITE_ROW { kboot_orm::stmt_text(wchk, 0, wf_st); }
    kboot_orm::sqlite_finalize(wchk);
    if wrc != kboot_orm::SQLITE_ROW || wf_st[..] == "completed" || wf_st[..] == "failed" {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }

    // Check if an initial deadline was already recorded for this sleep step
    var target_wake = wake_at_ms;
    let sel_s, ess = kboot_orm::db_prepare(db,
        "SELECT result_json FROM _kboot_workflow_steps WHERE workflow_id = ? AND step_key = ? AND status = 'sleeping' LIMIT 1");
    if kboot_ddd::is_err(ess) {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    let _ = kboot_orm::sqlite_bind_text(sel_s, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(sel_s, 2, step_key[..]);
    let ssrc = kboot_orm::sqlite_step(sel_s);
    if ssrc == kboot_orm::SQLITE_ROW {
        var rec_s: u8[>..] = [];
        kboot_orm::stmt_text(sel_s, 0, rec_s);
        let parsed_w, okw = parse_int(trim(rec_s[..]), 10);
        if okw && parsed_w > 0 { target_wake = parsed_w; }
    }
    kboot_orm::sqlite_finalize(sel_s);
    if ssrc != kboot_orm::SQLITE_ROW && ssrc != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }

    if now_ms >= target_wake {
        if kboot_ddd::is_err(wf_save_step(db, workflow_id, step_key[..], "completed", "{\"woke\":true}")) || kboot_orm::sqlite_changes(db.handle) == 0 {
            let _ = kboot_orm::db_rollback(db);
            return false;
        }
        let wake_s, ews = kboot_orm::db_prepare(db, """
            UPDATE _kboot_workflows
            SET status = 'running', wake_at_ms = 0, updated_at_ms = ?
            WHERE id = ? AND status = 'sleeping'
            """);
        if kboot_ddd::is_err(ews) {
            let _ = kboot_orm::db_rollback(db);
            return false;
        }
        let _ = kboot_orm::sqlite_bind_int(wake_s, 1, now_ms);
        let _ = kboot_orm::sqlite_bind_text(wake_s, 2, workflow_id);
        let rcws = kboot_orm::sqlite_step(wake_s);
        kboot_orm::sqlite_finalize(wake_s);
        if rcws != kboot_orm::SQLITE_DONE {
            let _ = kboot_orm::db_rollback(db);
            return false;
        }
        if kboot_ddd::is_err(kboot_orm::db_commit(db)) {
            return false;
        }
        return true;
    }

    var wake_str: u8[>..] = [];
    format(wake_str, target_wake);
    if kboot_ddd::is_err(wf_save_step(db, workflow_id, step_key[..], "sleeping", wake_str[..])) || kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    let park, ep = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'sleeping', wake_at_ms = ?, waiting_signal = '', updated_at_ms = ?
        WHERE id = ? AND status NOT IN ('completed', 'failed')
        """);
    if kboot_ddd::is_err(ep) {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    let _ = kboot_orm::sqlite_bind_int(park, 1, target_wake);
    let _ = kboot_orm::sqlite_bind_int(park, 2, now_ms);
    let _ = kboot_orm::sqlite_bind_text(park, 3, workflow_id);
    let rcp = kboot_orm::sqlite_step(park);
    kboot_orm::sqlite_finalize(park);
    if rcp != kboot_orm::SQLITE_DONE || kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return false;
    }
    let _ = kboot_orm::db_commit(db);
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
    let rc = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rc != kboot_orm::SQLITE_DONE { return 0; }
    return kboot_orm::sqlite_changes(db.handle);
}

fn wf_complete(db: const kboot_orm::Db&, workflow_id: const u8[:], output_json: const u8[:]) -> kboot_ddd::DomainError {
    let stmt, err = kboot_orm::db_prepare(db, """
        UPDATE _kboot_workflows
        SET status = 'completed', output_json = ?, waiting_signal = '', wake_at_ms = 0, updated_at_ms = ?
        WHERE id = ? AND status NOT IN ('completed', 'failed')
          AND NOT EXISTS (SELECT 1 FROM _kboot_workflow_steps WHERE workflow_id = ? AND compensated != 0)
        """);
    if kboot_ddd::is_err(err) { return err; }
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, output_json);
    let _ = kboot_orm::sqlite_bind_int(stmt, 2, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_bind_text(stmt, 3, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(stmt, 4, workflow_id);
    let rc = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rc != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("wf_complete_failed", "failed completing workflow");
    }
    if kboot_orm::sqlite_changes(db.handle) == 0 {
        return kboot_ddd::err_conflict("wf_already_terminal", "workflow is already completed, failed, or compensated");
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
    let rc = kboot_orm::sqlite_step(stmt);
    kboot_orm::sqlite_finalize(stmt);
    if rc != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("wf_fail_failed", "failed marking workflow failed");
    }
    if kboot_orm::sqlite_changes(db.handle) == 0 {
        return kboot_ddd::err_conflict("wf_already_terminal", "workflow is already completed or failed");
    }
    return kboot_ddd::ok_err();
}

checkfree fn wf_is_terminal_status(status: const u8[:]) -> bool {
    return status == "completed" || status == "failed" || status == "cancelled";
}

fn wf_status(db: const kboot_orm::Db&, workflow_id: const u8[:], status_out: u8[>..]&) -> bool {
    let stmt, err = kboot_orm::db_prepare(db, "SELECT status FROM _kboot_workflows WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(err) { return false; }
    defer kboot_orm::sqlite_finalize(stmt);
    let _ = kboot_orm::sqlite_bind_text(stmt, 1, workflow_id);
    if kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW {
        status_out.clear();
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

fn dispatch_workflow_sync<Ctx>(db: const kboot_orm::Db&, ctx: Ctx&, workflow_id: const u8[:]) -> bool, kboot_ddd::DomainError {
    // Acquire per-workflow lease BEFORE inspecting status so concurrent runners never race past terminal checks
    var lk = kboot_orm::DistributedLock { .. };
    let got_lk, elk = wf_acquire_lease(db, workflow_id, 30000, kboot_ddd::now_ms(), lk);
    if kboot_ddd::is_err(elk) { return false, elk; }
    if !got_lk { return false, kboot_ddd::err_concurrency("workflow is currently locked by another runner"); }
    defer { let _ = wf_release_lease(db, lk); };

    let sel, es = kboot_orm::db_prepare(db, "SELECT workflow_name, status FROM _kboot_workflows WHERE id = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false, es; }
    let _ = kboot_orm::sqlite_bind_text(sel, 1, workflow_id);
    let src = kboot_orm::sqlite_step(sel);
    if src != kboot_orm::SQLITE_ROW {
        kboot_orm::sqlite_finalize(sel);
        if src == kboot_orm::SQLITE_DONE { return false, kboot_ddd::err_not_found("workflow", workflow_id); }
        return false, kboot_ddd::err_infra("wf_lookup_failed", "failed looking up workflow state");
    }
    var wf_name: u8[>..] = [];
    var wf_st: u8[>..] = [];
    kboot_orm::stmt_text(sel, 0, wf_name);
    kboot_orm::stmt_text(sel, 1, wf_st);
    kboot_orm::sqlite_finalize(sel);

    if wf_st[..] == "completed" { return true, kboot_ddd::ok_err(); }
    if wf_st[..] == "failed" { return false, kboot_ddd::ok_err(); }

    const for <Name, Runner, Meta> in decorated<WorkflowDefSync, namespace kboot_workflows> {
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
    const for <Name, Runner, Meta> in decorated<WorkflowDefSync, namespace kboot_workflows> {
        if count > 0 { out.push(','); }
        out.append("{\"handler\":"); json::format_string(out, Name);
        out.append(",\"name\":"); json::format_string(out, Meta.name);
        out.append(",\"version\":"); json::format_int(out, Meta.version);
        out.push('}');
        count += 1;
    }
    out.push(']');
}

// ---------------------------------------------------------------------------
// Fluent UFCS `WorkflowHandle` DSL (clean method-chaining & trailing-block steps)
// ---------------------------------------------------------------------------

struct WorkflowHandle {
    id: u8[..63] = "",
}

fn wf_handle(workflow_id: const u8[:]) -> WorkflowHandle {
    return WorkflowHandle { id: kboot_ddd::clip(workflow_id, 63) };
}

fn step<Body>(wf: WorkflowHandle, db: const kboot_orm::Db&, step_key: const u8[:],
              result_out: u8[>..]&) -> bool {
    return wf_step(db, wf.id[..], step_key, result_out) { out => Body(out) };
}

fn wait_signal(wf: WorkflowHandle, db: const kboot_orm::Db&, step_key: const u8[:],
               signal_name: const u8[:], payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    return wf_wait_signal_checked(db, wf.id[..], step_key, signal_name, payload_out);
}

fn sleep(wf: WorkflowHandle, db: const kboot_orm::Db&, step_key: const u8[:],
         duration_ms: i64, now_ms: i64) -> bool {
    return wf_sleep(db, wf.id[..], step_key, duration_ms, now_ms);
}

fn compensate(wf: WorkflowHandle, db: const kboot_orm::Db&, step_key: const u8[:]) -> bool {
    return wf_mark_compensated(db, wf.id[..], step_key);
}

fn complete(wf: WorkflowHandle, db: const kboot_orm::Db&, result_json: const u8[:]) -> kboot_ddd::DomainError {
    return wf_complete(db, wf.id[..], result_json);
}

fn fail(wf: WorkflowHandle, db: const kboot_orm::Db&, reason: const u8[:]) -> kboot_ddd::DomainError {
    return wf_fail(db, wf.id[..], reason);
}

fn status(wf: WorkflowHandle, db: const kboot_orm::Db&, status_out: u8[>..]&) -> bool {
    return wf_status(db, wf.id[..], status_out);
}

// ---------------------------------------------------------------------------
// Kense OS M6 AI/Agent Workflow Budget Guard & Cooperative Cancellation
// Formally verified by specs/tla/WorkflowBudgetCancel.tla
// ---------------------------------------------------------------------------

const WF_CHARGE_OK: i32 = 1;
const WF_CHARGE_REPLAYED: i32 = 2;
const WF_CHARGE_EXHAUSTED: i32 = -1;
const WF_CHARGE_CANCELLED: i32 = -2;
const WF_CHARGE_REVOKED: i32 = -3;

fn init_workflow_guard_tables(db: const kboot_orm::Db&) -> kboot_ddd::DomainError {
    return kboot_orm::db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_workflow_guards (
            workflow_id TEXT PRIMARY KEY,
            max_units INTEGER NOT NULL,
            spent_units INTEGER NOT NULL DEFAULT 0,
            policy_epoch INTEGER NOT NULL DEFAULT 1,
            cancelled INTEGER NOT NULL DEFAULT 0,
            cancel_reason TEXT NOT NULL DEFAULT '',
            updated_at_ms INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS _kboot_workflow_charges (
            workflow_id TEXT NOT NULL,
            step_key TEXT NOT NULL,
            units INTEGER NOT NULL,
            charged_at_ms INTEGER NOT NULL,
            PRIMARY KEY (workflow_id, step_key)
        );
        """);
}

fn wf_guard_init(db: const kboot_orm::Db&, workflow_id: const u8[:],
                 max_units: i64, policy_epoch: i64) -> kboot_ddd::DomainError {
    if workflow_id.len == 0 || max_units < 0 || policy_epoch < 0 {
        return kboot_ddd::err_validation("wf_guard", "workflow_id required and max_units/policy_epoch must be non-negative");
    }
    let ins, ei = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_workflow_guards (workflow_id, max_units, spent_units, policy_epoch, cancelled, cancel_reason, updated_at_ms)
        VALUES (?, ?, 0, ?, 0, '', ?)
        ON CONFLICT(workflow_id) DO NOTHING
        """);
    if kboot_ddd::is_err(ei) { return ei; }
    let _ = kboot_orm::sqlite_bind_text(ins, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_int(ins, 2, max_units);
    let _ = kboot_orm::sqlite_bind_int(ins, 3, policy_epoch);
    let _ = kboot_orm::sqlite_bind_int(ins, 4, kboot_ddd::now_ms());
    let rc = kboot_orm::sqlite_step(ins);
    kboot_orm::sqlite_finalize(ins);
    if rc != kboot_orm::SQLITE_DONE {
        return kboot_ddd::err_infra("wf_guard_init_failed", "failed initializing workflow budget guard");
    }
    return kboot_ddd::ok_err();
}

// Atomically deduct budget units for a workflow step with idempotent step replay,
// cooperative cancellation check, and tool authorization policy_epoch revocation fence.
fn wf_budget_charge(db: const kboot_orm::Db&, workflow_id: const u8[:], step_key: const u8[:],
                    cost_units: i64, current_policy_epoch: i64) -> i32, kboot_ddd::DomainError {
    if workflow_id.len == 0 || step_key.len == 0 || cost_units <= 0 {
        return 0, kboot_ddd::err_validation("wf_budget_charge", "workflow_id, step_key, and positive cost_units required");
    }
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }

    // 1. Idempotent step replay check: never double-charge an already committed step on crash recovery
    let csel, ces = kboot_orm::db_prepare(db,
        "SELECT units FROM _kboot_workflow_charges WHERE workflow_id = ? AND step_key = ? LIMIT 1");
    if kboot_ddd::is_err(ces) {
        let _ = kboot_orm::db_rollback(db);
        return 0, ces;
    }
    let _ = kboot_orm::sqlite_bind_text(csel, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(csel, 2, step_key);
    if kboot_orm::sqlite_step(csel) == kboot_orm::SQLITE_ROW {
        kboot_orm::sqlite_finalize(csel);
        let _ = kboot_orm::db_commit(db);
        return WF_CHARGE_REPLAYED, kboot_ddd::ok_err();
    }
    kboot_orm::sqlite_finalize(csel);

    // 2. Inspect budget, cancellation, and policy_epoch under serialized transaction lock
    let gsel, ges = kboot_orm::db_prepare(db,
        "SELECT max_units, spent_units, policy_epoch, cancelled FROM _kboot_workflow_guards WHERE workflow_id = ? LIMIT 1");
    if kboot_ddd::is_err(ges) {
        let _ = kboot_orm::db_rollback(db);
        return 0, ges;
    }
    let _ = kboot_orm::sqlite_bind_text(gsel, 1, workflow_id);
    if kboot_orm::sqlite_step(gsel) != kboot_orm::SQLITE_ROW {
        kboot_orm::sqlite_finalize(gsel);
        let _ = kboot_orm::db_rollback(db);
        return 0, kboot_ddd::err_not_found("workflow_guard", workflow_id);
    }
    let max_u = kboot_orm::sqlite_col_int(gsel, 0);
    let spent_u = kboot_orm::sqlite_col_int(gsel, 1);
    let guard_epoch = kboot_orm::sqlite_col_int(gsel, 2);
    let cancelled = kboot_orm::sqlite_col_int(gsel, 3);
    kboot_orm::sqlite_finalize(gsel);

    if cancelled != 0 {
        let _ = kboot_orm::db_rollback(db);
        return WF_CHARGE_CANCELLED, kboot_ddd::err_concurrency("workflow execution cancelled");
    }
    if current_policy_epoch > guard_epoch {
        let _ = kboot_orm::db_rollback(db);
        return WF_CHARGE_REVOKED, kboot_ddd::err_forbidden("workflow tool authorization revoked");
    }
    if spent_u + cost_units > max_u {
        let _ = kboot_orm::db_rollback(db);
        return WF_CHARGE_EXHAUSTED, kboot_ddd::err_forbidden("workflow budget exhausted");
    }

    // 3. Atomically record step charge and increment spent_units
    let now = kboot_ddd::now_ms();
    let cins, cie = kboot_orm::db_prepare(db,
        "INSERT INTO _kboot_workflow_charges (workflow_id, step_key, units, charged_at_ms) VALUES (?, ?, ?, ?)");
    if kboot_ddd::is_err(cie) {
        let _ = kboot_orm::db_rollback(db);
        return 0, cie;
    }
    let _ = kboot_orm::sqlite_bind_text(cins, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(cins, 2, step_key);
    let _ = kboot_orm::sqlite_bind_int(cins, 3, cost_units);
    let _ = kboot_orm::sqlite_bind_int(cins, 4, now);
    let crc = kboot_orm::sqlite_step(cins);
    kboot_orm::sqlite_finalize(cins);
    if crc != kboot_orm::SQLITE_DONE {
        let _ = kboot_orm::db_rollback(db);
        return 0, kboot_ddd::err_infra("wf_charge_insert_failed", "failed recording workflow step charge");
    }

    let gup, gue = kboot_orm::db_prepare(db,
        "UPDATE _kboot_workflow_guards SET spent_units = spent_units + ?, updated_at_ms = ? WHERE workflow_id = ? AND cancelled = 0 AND spent_units + ? <= max_units");
    if kboot_ddd::is_err(gue) {
        let _ = kboot_orm::db_rollback(db);
        return 0, gue;
    }
    let _ = kboot_orm::sqlite_bind_int(gup, 1, cost_units);
    let _ = kboot_orm::sqlite_bind_int(gup, 2, now);
    let _ = kboot_orm::sqlite_bind_text(gup, 3, workflow_id);
    let _ = kboot_orm::sqlite_bind_int(gup, 4, cost_units);
    let grc = kboot_orm::sqlite_step(gup);
    kboot_orm::sqlite_finalize(gup);
    if grc != kboot_orm::SQLITE_DONE || kboot_orm::sqlite_changes(db.handle) == 0 {
        let _ = kboot_orm::db_rollback(db);
        return WF_CHARGE_EXHAUSTED, kboot_ddd::err_concurrency("concurrent budget/cancel race rejected");
    }

    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return WF_CHARGE_OK, kboot_ddd::ok_err();
}

// Cooperatively cancel a running workflow/training/agent job so no future steps can charge or execute.
fn wf_cancel(db: const kboot_orm::Db&, workflow_id: const u8[:], reason: const u8[:]) -> bool, kboot_ddd::DomainError {
    if workflow_id.len == 0 { return false, kboot_ddd::err_validation("workflow_id", "workflow_id is required"); }
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let now = kboot_ddd::now_ms();
    let up, eu = kboot_orm::db_prepare(db,
        "UPDATE _kboot_workflow_guards SET cancelled = 1, cancel_reason = ?, updated_at_ms = ? WHERE workflow_id = ?");
    if kboot_ddd::is_err(eu) {
        let _ = kboot_orm::db_rollback(db);
        return false, eu;
    }
    let _ = kboot_orm::sqlite_bind_text(up, 1, reason);
    let _ = kboot_orm::sqlite_bind_int(up, 2, now);
    let _ = kboot_orm::sqlite_bind_text(up, 3, workflow_id);
    let urc = kboot_orm::sqlite_step(up);
    kboot_orm::sqlite_finalize(up);
    let changed = urc == kboot_orm::SQLITE_DONE && kboot_orm::sqlite_changes(db.handle) > 0;
    let wup, weu = kboot_orm::db_prepare(db,
        "UPDATE _kboot_workflows SET status = 'cancelled', updated_at_ms = ? WHERE id = ? AND status NOT IN ('completed', 'failed')");
    if !kboot_ddd::is_err(weu) {
        let _ = kboot_orm::sqlite_bind_int(wup, 1, now);
        let _ = kboot_orm::sqlite_bind_text(wup, 2, workflow_id);
        let _ = kboot_orm::sqlite_step(wup);
        kboot_orm::sqlite_finalize(wup);
    }
    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return changed, kboot_ddd::ok_err();
}

fn wf_guard_status(db: const kboot_orm::Db&, workflow_id: const u8[:],
                   max_out: i64&, spent_out: i64&, cancelled_out: bool&) -> bool {
    let sel, es = kboot_orm::db_prepare(db,
        "SELECT max_units, spent_units, cancelled FROM _kboot_workflow_guards WHERE workflow_id = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false; }
    defer kboot_orm::sqlite_finalize(sel);
    let _ = kboot_orm::sqlite_bind_text(sel, 1, workflow_id);
    if kboot_orm::sqlite_step(sel) != kboot_orm::SQLITE_ROW { return false; }
    max_out = kboot_orm::sqlite_col_int(sel, 0);
    spent_out = kboot_orm::sqlite_col_int(sel, 1);
    cancelled_out = kboot_orm::sqlite_col_int(sel, 2) != 0;
    return true;
}

// Run an external AI/Agent step guarded by `wf_budget_charge`:
// - On fresh admission (`WF_CHARGE_OK`): executes `Action()`.
// - On crash replay (`WF_CHARGE_REPLAYED`): skips duplicate side-effect and returns `WF_CHARGE_REPLAYED`.
// - On exhausted/cancelled/revoked: halts before executing `Action()` and returns the guard status + error.
fn wf_run_guarded_step<Action>(db: const kboot_orm::Db&, workflow_id: const u8[:], step_name: const u8[:],
                               units: i64, current_policy_epoch: i64) -> i32, kboot_ddd::DomainError {
    let st, err = wf_budget_charge(db, workflow_id, step_name, units, current_policy_epoch);
    if kboot_ddd::is_err(err) { return st, err; }
    if st == WF_CHARGE_REPLAYED { return WF_CHARGE_REPLAYED, kboot_ddd::ok_err(); }
    let aerr = Action();
    if kboot_ddd::is_err(aerr) { return st, aerr; }
    return WF_CHARGE_OK, kboot_ddd::ok_err();
}

// ---------------------------------------------------------------------------
// P4: Checkpointable Training Runner (KTrain TRN-01/02) &
// Policy-Guarded Immutable Agent Decision Executor (KAgent AGT-01/02)
// ---------------------------------------------------------------------------

const TRAIN_STEP_SAVED:    i32 = 1;
const TRAIN_STEP_REPLAYED: i32 = 2;
const TRAIN_STALE_GEN:     i32 = 3;
const TRAIN_CANCELLED:     i32 = 4;

fn init_training_tables(db: const kboot_orm::Db&) -> kboot_ddd::DomainError {
    let e1 = kboot_orm::db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_train_runs (
            run_id TEXT PRIMARY KEY,
            dataset_sha256 TEXT NOT NULL,
            total_steps BIGINT NOT NULL,
            last_step BIGINT NOT NULL DEFAULT 0,
            generation BIGINT NOT NULL DEFAULT 1,
            cancelled BIGINT NOT NULL DEFAULT 0,
            updated_at_ms BIGINT NOT NULL DEFAULT 0
        );
        """);
    if kboot_ddd::is_err(e1) { return e1; }
    return kboot_orm::db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_train_checkpoints (
            run_id TEXT NOT NULL,
            step_idx BIGINT NOT NULL,
            generation BIGINT NOT NULL,
            artifact_sha256 TEXT NOT NULL,
            saved_at_ms BIGINT NOT NULL,
            PRIMARY KEY (run_id, step_idx)
        );
        """);
}

fn train_run_init(db: const kboot_orm::Db&, run_id: const u8[:], dataset_sha256: const u8[:],
                  total_steps: i64, generation: i64) -> kboot_ddd::DomainError {
    if run_id.len == 0 || dataset_sha256.len != 64 || total_steps <= 0 || generation < 1 {
        return kboot_ddd::err_validation("train_run", "valid run_id, 64-hex dataset_sha256, positive steps & gen required");
    }
    let st, es = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_train_runs (run_id, dataset_sha256, total_steps, last_step, generation, cancelled, updated_at_ms)
        VALUES (?, ?, ?, 0, ?, 0, ?)
        ON CONFLICT(run_id) DO NOTHING
        """);
    if kboot_ddd::is_err(es) { return es; }
    defer kboot_orm::sqlite_finalize(st);
    let _ = kboot_orm::sqlite_bind_text(st, 1, run_id);
    let _ = kboot_orm::sqlite_bind_text(st, 2, dataset_sha256);
    let _ = kboot_orm::sqlite_bind_int(st, 3, total_steps);
    let _ = kboot_orm::sqlite_bind_int(st, 4, generation);
    let _ = kboot_orm::sqlite_bind_int(st, 5, kboot_ddd::now_ms());
    if kboot_orm::sqlite_step(st) != kboot_orm::SQLITE_DONE { return kboot_ddd::err_infra("train_init", "failed initializing train run"); }
    return kboot_ddd::ok_err();
}

// Persist a training checkpoint atomically: rejects stale generation artifacts, deduplicates replays,
// and blocks writes after cancellation.
fn train_checkpoint_save(db: const kboot_orm::Db&, run_id: const u8[:], step_idx: i64,
                         expected_gen: i64, artifact_sha256: const u8[:]) -> i32, kboot_ddd::DomainError {
    if run_id.len == 0 || step_idx <= 0 || artifact_sha256.len != 64 {
        return 0, kboot_ddd::err_validation("checkpoint", "valid run_id, positive step_idx & 64-hex artifact_sha256 required");
    }
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }
    let sel, es = kboot_orm::db_prepare(db, "SELECT generation, cancelled, last_step FROM _kboot_train_runs WHERE run_id = ? LIMIT 1");
    if kboot_ddd::is_err(es) { let _ = kboot_orm::db_rollback(db); return 0, es; }
    let _ = kboot_orm::sqlite_bind_text(sel, 1, run_id);
    if kboot_orm::sqlite_step(sel) != kboot_orm::SQLITE_ROW {
        kboot_orm::sqlite_finalize(sel);
        let _ = kboot_orm::db_rollback(db);
        return 0, kboot_ddd::err_not_found("train_run", "training run not found");
    }
    let cur_gen = kboot_orm::sqlite_col_int(sel, 0);
    let canc = kboot_orm::sqlite_col_int(sel, 1) != 0;
    let last_step = kboot_orm::sqlite_col_int(sel, 2);
    kboot_orm::sqlite_finalize(sel);

    if canc { let _ = kboot_orm::db_rollback(db); return TRAIN_CANCELLED, kboot_ddd::err_concurrency("training run cancelled"); }
    if expected_gen != cur_gen { let _ = kboot_orm::db_rollback(db); return TRAIN_STALE_GEN, kboot_ddd::err_concurrency("stale training artifact generation rejected"); }

    let dup, ed = kboot_orm::db_prepare(db, "SELECT artifact_sha256 FROM _kboot_train_checkpoints WHERE run_id = ? AND step_idx = ? LIMIT 1");
    if kboot_ddd::is_err(ed) { let _ = kboot_orm::db_rollback(db); return 0, ed; }
    let _ = kboot_orm::sqlite_bind_text(dup, 1, run_id);
    let _ = kboot_orm::sqlite_bind_int(dup, 2, step_idx);
    if kboot_orm::sqlite_step(dup) == kboot_orm::SQLITE_ROW {
        var ex_sha: u8[>..] = []; kboot_orm::stmt_text(dup, 0, ex_sha);
        kboot_orm::sqlite_finalize(dup);
        let _ = kboot_orm::db_rollback(db);
        if ex_sha[..] == artifact_sha256 { return TRAIN_STEP_REPLAYED, kboot_ddd::ok_err(); }
        return 0, kboot_ddd::err_concurrency("checkpoint step replay hash mismatch");
    }
    kboot_orm::sqlite_finalize(dup);

    let now = kboot_ddd::now_ms();
    let ins, ei = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_train_checkpoints (run_id, step_idx, generation, artifact_sha256, saved_at_ms)
        VALUES (?, ?, ?, ?, ?)
        """);
    if kboot_ddd::is_err(ei) { let _ = kboot_orm::db_rollback(db); return 0, ei; }
    let _ = kboot_orm::sqlite_bind_text(ins, 1, run_id);
    let _ = kboot_orm::sqlite_bind_int(ins, 2, step_idx);
    let _ = kboot_orm::sqlite_bind_int(ins, 3, cur_gen);
    let _ = kboot_orm::sqlite_bind_text(ins, 4, artifact_sha256);
    let _ = kboot_orm::sqlite_bind_int(ins, 5, now);
    let irc = kboot_orm::sqlite_step(ins);
    kboot_orm::sqlite_finalize(ins);
    if irc != kboot_orm::SQLITE_DONE { let _ = kboot_orm::db_rollback(db); return 0, kboot_ddd::err_infra("ckpt_ins", "failed saving checkpoint"); }

    let next_last = if step_idx > last_step { step_idx } else { last_step };
    let up, eu = kboot_orm::db_prepare(db, "UPDATE _kboot_train_runs SET last_step = ?, updated_at_ms = ? WHERE run_id = ?");
    if kboot_ddd::is_err(eu) { let _ = kboot_orm::db_rollback(db); return 0, eu; }
    let _ = kboot_orm::sqlite_bind_int(up, 1, next_last);
    let _ = kboot_orm::sqlite_bind_int(up, 2, now);
    let _ = kboot_orm::sqlite_bind_text(up, 3, run_id);
    let _ = kboot_orm::sqlite_step(up);
    kboot_orm::sqlite_finalize(up);
    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return TRAIN_STEP_SAVED, kboot_ddd::ok_err();
}

// Idempotent single-release training cancel: returns true ONLY on the first transition to cancelled=1.
fn train_run_cancel(db: const kboot_orm::Db&, run_id: const u8[:]) -> bool, kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let up, eu = kboot_orm::db_prepare(db, "UPDATE _kboot_train_runs SET cancelled = 1, updated_at_ms = ? WHERE run_id = ? AND cancelled = 0");
    if kboot_ddd::is_err(eu) { let _ = kboot_orm::db_rollback(db); return false, eu; }
    let _ = kboot_orm::sqlite_bind_int(up, 1, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_bind_text(up, 2, run_id);
    let urc = kboot_orm::sqlite_step(up);
    kboot_orm::sqlite_finalize(up);
    let first = urc == kboot_orm::SQLITE_DONE && kboot_orm::sqlite_changes(db.handle) > 0;
    let ec = kboot_orm::db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return first, kboot_ddd::ok_err();
}

fn train_resume_state(db: const kboot_orm::Db&, run_id: const u8[:], dataset_sha_out: u8[>..]&,
                      last_step_out: i64&, gen_out: i64&, cancelled_out: bool&) -> bool {
    dataset_sha_out.clear();
    let sel, es = kboot_orm::db_prepare(db, "SELECT dataset_sha256, last_step, generation, cancelled FROM _kboot_train_runs WHERE run_id = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false; }
    defer kboot_orm::sqlite_finalize(sel);
    let _ = kboot_orm::sqlite_bind_text(sel, 1, run_id);
    if kboot_orm::sqlite_step(sel) != kboot_orm::SQLITE_ROW { return false; }
    kboot_orm::stmt_text(sel, 0, dataset_sha_out);
    last_step_out = kboot_orm::sqlite_col_int(sel, 1);
    gen_out = kboot_orm::sqlite_col_int(sel, 2);
    cancelled_out = kboot_orm::sqlite_col_int(sel, 3) != 0;
    return true;
}

// Append-only immutable Agent authorization & budget decision log (KAgent AGT-01/02).
fn init_agent_decision_tables(db: const kboot_orm::Db&) -> kboot_ddd::DomainError {
    return kboot_orm::db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_agent_decisions (
            workflow_id TEXT NOT NULL,
            seq BIGINT NOT NULL,
            step_name TEXT NOT NULL,
            tool_name TEXT NOT NULL,
            decision TEXT NOT NULL,
            policy_epoch BIGINT NOT NULL,
            units BIGINT NOT NULL,
            reason TEXT NOT NULL DEFAULT '',
            decided_at_ms BIGINT NOT NULL,
            PRIMARY KEY (workflow_id, seq)
        );
        """);
}

fn agent_record_decision(db: const kboot_orm::Db&, workflow_id: const u8[:], step_name: const u8[:],
                         tool_name: const u8[:], allowed: bool, policy_epoch: i64,
                         units: i64, reason: const u8[:]) -> kboot_ddd::DomainError {
    let eb = kboot_orm::db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }
    var next_seq: i64 = 1;
    let ps, eps = kboot_orm::db_prepare(db, "SELECT COALESCE(MAX(seq), 0) + 1 FROM _kboot_agent_decisions WHERE workflow_id = ?");
    if kboot_ddd::is_err(eps) { let _ = kboot_orm::db_rollback(db); return eps; }
    let _ = kboot_orm::sqlite_bind_text(ps, 1, workflow_id);
    if kboot_orm::sqlite_step(ps) == kboot_orm::SQLITE_ROW { next_seq = kboot_orm::sqlite_col_int(ps, 0); }
    kboot_orm::sqlite_finalize(ps);

    let ins, ei = kboot_orm::db_prepare(db, """
        INSERT INTO _kboot_agent_decisions (workflow_id, seq, step_name, tool_name, decision, policy_epoch, units, reason, decided_at_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """);
    if kboot_ddd::is_err(ei) { let _ = kboot_orm::db_rollback(db); return ei; }
    let _ = kboot_orm::sqlite_bind_text(ins, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_int(ins, 2, next_seq);
    let _ = kboot_orm::sqlite_bind_text(ins, 3, step_name);
    let _ = kboot_orm::sqlite_bind_text(ins, 4, tool_name);
    let _ = kboot_orm::sqlite_bind_text(ins, 5, if allowed { "ALLOW" } else { "DENY" });
    let _ = kboot_orm::sqlite_bind_int(ins, 6, policy_epoch);
    let _ = kboot_orm::sqlite_bind_int(ins, 7, units);
    let _ = kboot_orm::sqlite_bind_text(ins, 8, reason);
    let _ = kboot_orm::sqlite_bind_int(ins, 9, kboot_ddd::now_ms());
    let _ = kboot_orm::sqlite_step(ins);
    kboot_orm::sqlite_finalize(ins);
    return kboot_orm::db_commit(db);
}

// Guarded Agent tool execution: enforces live tool authorization + budget guard, logs immutable decision,
// and guarantees zero tool side-effect when unauthorized, revoked, cancelled, or budget-exhausted.
fn agent_execute_tool_guarded<ToolFn>(db: const kboot_orm::Db&, workflow_id: const u8[:],
                                      step_name: const u8[:], tool_name: const u8[:],
                                      tool_authorized: bool, units: i64,
                                      current_policy_epoch: i64) -> i32, kboot_ddd::DomainError {
    if !tool_authorized {
        let _ = agent_record_decision(db, workflow_id, step_name, tool_name, false, current_policy_epoch, 0, "tool_revoked");
        return WF_CHARGE_REVOKED, kboot_ddd::err_forbidden("agent tool authorization revoked");
    }
    let st, err = wf_budget_charge(db, workflow_id, step_name, units, current_policy_epoch);
    if kboot_ddd::is_err(err) {
        let _ = agent_record_decision(db, workflow_id, step_name, tool_name, false, current_policy_epoch, 0, err.message[..]);
        return st, err;
    }
    if st == WF_CHARGE_REPLAYED {
        return WF_CHARGE_REPLAYED, kboot_ddd::ok_err();
    }
    let _ = agent_record_decision(db, workflow_id, step_name, tool_name, true, current_policy_epoch, units, "ok");
    let terr = ToolFn();
    if kboot_ddd::is_err(terr) { return st, terr; }
    return WF_CHARGE_OK, kboot_ddd::ok_err();
}

fn agent_decision_count(db: const kboot_orm::Db&, workflow_id: const u8[:], decision: const u8[:]) -> i64 {
    let sel, es = kboot_orm::db_prepare(db, "SELECT count(*) FROM _kboot_agent_decisions WHERE workflow_id = ? AND decision = ?");
    if kboot_ddd::is_err(es) { return 0; }
    defer kboot_orm::sqlite_finalize(sel);
    let _ = kboot_orm::sqlite_bind_text(sel, 1, workflow_id);
    let _ = kboot_orm::sqlite_bind_text(sel, 2, decision);
    return if kboot_orm::sqlite_step(sel) == kboot_orm::SQLITE_ROW { kboot_orm::sqlite_col_int(sel, 0) } else { 0 };
}

// ---------------------------------------------------------------------------
// Async-First `@WorkflowDef`, Non-Blocking Signal Wait & `WorkflowRunGuard`
// ---------------------------------------------------------------------------

struct WorkflowRunGuard {
    db: kboot_orm::Db = kboot_orm::Db { .. },
    wf_id: u8[64] = [0; 64],
    wf_id_len: i32 = 0,
    active: bool = false,
    settled: bool = false,
}

fn wf_run_guard_open(db: kboot_orm::Db, wf_id: const u8[:]) -> WorkflowRunGuard {
    var g = WorkflowRunGuard { db: db, active: wf_id.len > 0, settled: false, .. };
    let n = if wf_id.len > 64 { 64 } else { wf_id.len };
    for i in n { g.wf_id[i] = wf_id[i]; }
    g.wf_id_len = n as! i32;
    return g;
}

fn wf_run_guard_complete(g: WorkflowRunGuard&, output_json: const u8[:] = "{}") -> bool {
    if !g.active || g.settled { return false; }
    let e = wf_complete(g.db, g.wf_id[..g.wf_id_len], output_json);
    if !kboot_ddd::is_err(e) {
        g.settled = true;
        g.active = false;
        return true;
    }
    return false;
}

fn wf_run_guard_park(g: WorkflowRunGuard&) {
    g.settled = true;
    g.active = false;
}

fn dispose(g: WorkflowRunGuard&) {
    if g.active && !g.settled {
        g.active = false;
        let _ = wf_fail(g.db, g.wf_id[..g.wf_id_len], "async_workflow_cancelled_or_unsettled");
    }
}

// Non-blocking cancellable workflow signal waiter using cooperative `await delay_ms(poll_ms)`.
async fn wf_wait_signal_async(db: kboot_orm::Db, workflow_id: const u8[:], signal_name: const u8[:],
                              poll_ms: i64, timeout_ms: i64, payload_out: u8[>..]&) -> bool {
    let eff_poll = if poll_ms > 0 { poll_ms } else { 10 };
    let deadline = kboot_ddd::now_ms() + (if timeout_ms > 0 { timeout_ms } else { 5000 });
    var tmp: u8[>..] = [];
    loop {
        tmp.clear();
        let got, err = wf_wait_signal_checked(db, workflow_id, signal_name, signal_name, tmp);
        if kboot_ddd::is_err(err) { return false; }
        if got {
            payload_out.clear();
            payload_out.append(tmp[..]);
            return true;
        }
        if kboot_ddd::now_ms() >= deadline { return false; }
        let _ = await delay_ms(eff_poll);
    }
    return false;
}

// Primary Async-First workflow dispatcher for `@WorkflowDef("name", version)` in `namespace kboot_workflows`.
// Handler signature: `async fn kboot_workflows::my_wf(db: kboot_orm::Db, ctx: const Ctx&, wf_id: const u8[:]) -> bool`
// (returns true if completed, false if parked waiting on signal/sleep).
async fn dispatch_workflow<Ctx>(db: kboot_orm::Db, ctx: const Ctx&, workflow_id: const u8[:]) -> bool {
    var wf_name: u8[>..] = [];
    {
        using var st = kboot_orm::db_stmt_using(db, "SELECT workflow_name FROM _kboot_workflows WHERE id = ? LIMIT 1");
        if st.stmt == 0 { return false; }
        let _ = kboot_orm::sqlite_bind_text(st.stmt, 1, workflow_id);
        if kboot_orm::sqlite_step(st.stmt) != kboot_orm::SQLITE_ROW { return false; }
        kboot_orm::stmt_text(st.stmt, 0, wf_name);
    }
    using var run = wf_run_guard_open(db, workflow_id);
    const for <Name, Handler, Meta> in decorated<WorkflowDef, namespace kboot_workflows> {
        if wf_name[..] == Meta.name {
            let done = await Handler(db, ctx, workflow_id);
            if done {
                let _ = wf_run_guard_complete(run, "{}");
                return true;
            }
            wf_run_guard_park(run);
            return false;
        }
    }
    return false;
}

async fn dispatch_async_workflow<Ctx>(db: kboot_orm::Db, ctx: const Ctx&, workflow_id: const u8[:]) -> bool {
    return await dispatch_workflow(db, ctx, workflow_id);
}
