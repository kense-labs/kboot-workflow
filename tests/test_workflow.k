import std;
import kboot_workflow from "..";
import kboot_orm;
import kboot_ddd;

var draft_exec_count: i64 = 0;
var publish_exec_count: i64 = 0;

// Mirrors a multi-day release review workflow: Draft -> Human Approval Signal -> Publish.
fn run_release_workflow(db: const kboot_orm::Db&, wf_id: const u8[:]) -> bool {
    var draft_out: u8[>..] = [];
    let ok1 = kboot_workflow::wf_step(db, wf_id, "draft_notes", draft_out) { out =>
        draft_exec_count += 1;
        out.append("{\"notes\":\"KSpace v1.0 release notes\"}");
        true
    };
    if !ok1 {
        return false;
    }

    // Suspend until human approval signal arrives (survives process restart!)
    var approval: u8[>..] = [];
    if !kboot_workflow::wf_wait_signal(db, wf_id, "release.approved", approval) {
        return false;
    }

    var pub_out: u8[>..] = [];
    let ok2 = kboot_workflow::wf_step(db, wf_id, "publish_release", pub_out) { out =>
        publish_exec_count += 1;
        out.append("{\"published\":true}");
        true
    };
    if !ok2 {
        // Saga compensation if publish failed
        let _ = kboot_workflow::wf_mark_compensated(db, wf_id, "draft_notes");
        let _ = kboot_workflow::wf_fail(db, wf_id, "publish failed");
        return false;
    }

    let _ = kboot_workflow::wf_complete(db, wf_id, pub_out[..]);
    return true;
}

fn main() {
    var db, e0 = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(e0));
    defer kboot_orm::db_close(db);
    assert(!kboot_ddd::is_err(kboot_workflow::init_workflow_tables(db)));

    var wf_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "release_review", "ws_1", "{\"tag\":\"v1.0\"}", wf_id)));

    // Tick 1: Runs draft_notes once, then suspends waiting for approval signal
    assert(!run_release_workflow(db, wf_id[..]));
    assert(draft_exec_count == 1 && publish_exec_count == 0);
    var st1: u8[>..] = [];
    assert(kboot_workflow::wf_status(db, wf_id[..], st1) && st1[..] == "waiting_signal");

    // Deliver approval signal (e.g., after server restart / next day)
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf_id[..], "release.approved", "{\"approver\":\"roy@kense.ai\"}")));

    // Tick 2: Replays workflow -> draft_notes is MEMOIZED (NOT re-executed!), approval consumed, publish runs once!
    assert(run_release_workflow(db, wf_id[..]));
    assert(draft_exec_count == 1 && publish_exec_count == 1);
    var st2: u8[>..] = [];
    assert(kboot_workflow::wf_status(db, wf_id[..], st2) && st2[..] == "completed");

    // Durable sleep persists initial wake_at_ms so relative-deadline replay wakes cleanly
    var wf2: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "sleep_test", "ws_1", "{}", wf2)));
    assert(!kboot_workflow::wf_sleep(db, wf2[..], "wait_10s", 10000, 1000));
    assert(kboot_workflow::wf_wake_due_sleepers(db, 10500) == 1);
    // Even if caller passes a relative wake_at_ms = now + 9000 on replay, persisted 10000 is honored!
    assert(kboot_workflow::wf_sleep(db, wf2[..], "wait_10s", 19500, 10500));

    // Exclusive execution lease prevents concurrent replay & repeated signal step keys work cleanly
    assert(!kboot_ddd::is_err(kboot_orm::init_cache_and_lock_tables(db)));
    var lease1 = kboot_orm::DistributedLock { .. };
    var lease2 = kboot_orm::DistributedLock { .. };
    let acq1, e_l1 = kboot_workflow::wf_acquire_lease(db, wf2[..], 5000, 2000, lease1);
    assert(acq1 && !kboot_ddd::is_err(e_l1));
    let acq2, _ = kboot_workflow::wf_acquire_lease(db, wf2[..], 5000, 2000, lease2);
    assert(!acq2);
    assert(kboot_workflow::wf_release_lease(db, lease1));

    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf2[..], "ping", "{\"n\":1}")));
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf2[..], "ping", "{\"n\":2}")));
    var p1: u8[>..] = [];
    var p2: u8[>..] = [];
    let got1, es1 = kboot_workflow::wf_wait_signal_checked(db, wf2[..], "sig_1", "ping", p1);
    let got2, es2 = kboot_workflow::wf_wait_signal_checked(db, wf2[..], "sig_2", "ping", p2);
    assert(got1 && !kboot_ddd::is_err(es1) && p1[..] == "{\"n\":1}");
    assert(got2 && !kboot_ddd::is_err(es2) && p2[..] == "{\"n\":2}");

    // Pass-2 regressions: wf_sleep direct wake restores 'running' status; terminal workflow refuses signal consumption
    var wf3: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "direct_sleep", "ws_1", "{}", wf3)));
    assert(!kboot_workflow::wf_sleep(db, wf3[..], "s1", 5000, 1000));
    var st_slp: u8[>..] = [];
    assert(kboot_workflow::wf_status(db, wf3[..], st_slp) && st_slp[..] == "sleeping");
    // Wake directly via wf_sleep without calling wf_wake_due_sleepers first
    assert(kboot_workflow::wf_sleep(db, wf3[..], "s1", 9000, 6000));
    var st_woke: u8[>..] = [];
    assert(kboot_workflow::wf_status(db, wf3[..], st_woke) && st_woke[..] == "running");
    assert(!kboot_ddd::is_err(kboot_workflow::wf_complete(db, wf3[..], "{}")));
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf3[..], "late_sig", "{\"late\":true}")));
    var late_out: u8[>..] = [];
    let got_late, e_late = kboot_workflow::wf_wait_signal_checked(db, wf3[..], "sig_late", "late_sig", late_out);
    assert(!got_late && kboot_ddd::is_err(e_late));

    // Pass-3 regressions: wf_sleep rejects terminal/missing workflows; re-parking on a new signal updates waiting_signal
    assert(!kboot_workflow::wf_sleep(db, wf3[..], "after_complete", 100, 9999));
    assert(!kboot_workflow::wf_sleep(db, "wfr_does_not_exist", "ghost", 100, 9999));
    var wf4: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "repark_sig", "ws_1", "{}", wf4)));
    var rp_out: u8[>..] = [];
    let got_a, ea = kboot_workflow::wf_wait_signal_checked(db, wf4[..], "s_a", "sig_A", rp_out);
    assert(!got_a && !kboot_ddd::is_err(ea));
    let got_b, eb = kboot_workflow::wf_wait_signal_checked(db, wf4[..], "s_b", "sig_B", rp_out);
    assert(!got_b && !kboot_ddd::is_err(eb));

    // Pass-4 regressions: compensated Saga step is NOT replayed as completed; terminal workflow refuses wf_step; wf_status clears out buffer
    var wf5: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "saga_comp", "ws_1", "{}", wf5)));
    assert(!kboot_ddd::is_err(kboot_workflow::wf_save_step(db, wf5[..], "charge", "completed", "{\"ok\":1}")));
    assert(kboot_workflow::wf_mark_compensated(db, wf5[..], "charge"));
    var comp_res: u8[>..] = [];
    assert(!kboot_workflow::wf_load_step(db, wf5[..], "charge", comp_res));
    var ran_comp = false;
    assert(!kboot_workflow::wf_step(db, wf5[..], "charge", comp_res) { out => ran_comp = true; out.append("{}"); true });
    assert(!ran_comp);
    assert(!kboot_ddd::is_err(kboot_workflow::wf_fail(db, wf5[..], "rolled_back")));
    assert(!kboot_workflow::wf_step(db, wf5[..], "after_fail", comp_res) { out => ran_comp = true; out.append("{}"); true });
    assert(!ran_comp);
    var st_reuse: u8[>..] = [];
    st_reuse.append("stale_prefix_");
    assert(kboot_workflow::wf_status(db, wf5[..], st_reuse) && st_reuse[..] == "failed");
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf4[..], "sig_B", "{\"ok\":1}")));
    var st_rp: u8[>..] = [];
    assert(kboot_workflow::wf_status(db, wf4[..], st_rp) && st_rp[..] == "running");

    // Wave-2 coverage: wf_step failing closure branch + SQLite readonly & missing-table rollback paths
    var wf6: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "fail_step_wf", "ws_1", "{}", wf6)));
    var fail_out: u8[>..] = [];
    assert(!kboot_workflow::wf_step(db, wf6[..], "bad_step", fail_out) { out => out.append("{\"err\":true}"); false });

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = ON;")));
    var ro_wf: u8[>..] = [];
    assert(kboot_ddd::is_err(kboot_workflow::wf_start(db, "ro", "ws", "{}", ro_wf)));
    assert(kboot_ddd::is_err(kboot_workflow::wf_save_step(db, wf6[..], "s1", "completed", "{}")));
    assert(!kboot_workflow::wf_step(db, wf6[..], "s_ro", fail_out) { out => out.append("{}"); true });
    assert(!kboot_workflow::wf_sleep(db, wf6[..], "slp_ro", 1000, 100));
    assert(kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf6[..], "sig_ro", "{}")));
    let _, e_wro = kboot_workflow::wf_wait_signal_checked(db, wf6[..], "s_wro", "sig_ro", fail_out);
    assert(kboot_ddd::is_err(e_wro));
    assert(kboot_ddd::is_err(kboot_workflow::wf_complete(db, wf6[..], "{}")));
    assert(kboot_ddd::is_err(kboot_workflow::wf_fail(db, wf6[..], "err")));
    assert(!kboot_workflow::wf_mark_compensated(db, wf6[..], "bad_step"));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = OFF;")));

    // Trigger-based mid-transaction failure tests for workflow signal/sleep/wake rollbacks
    let _, _ = kboot_workflow::wf_wait_signal_checked(db, wf6[..], "s_park", "sig_tr", fail_out);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_wf_upd BEFORE UPDATE ON _kboot_workflows BEGIN SELECT RAISE(ABORT, 'inj_wf'); END;")));
    assert(!kboot_workflow::wf_sleep(db, wf6[..], "slp_tr", 1000, 100));
    let _, e_wtr = kboot_workflow::wf_wait_signal_checked(db, wf6[..], "s_wtr", "sig_tr2", fail_out);
    assert(kboot_ddd::is_err(e_wtr));
    assert(kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf6[..], "sig_tr", "{}")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_wf_upd;")));

    // Deliver signal, then block step/signal consumption with triggers to test consume rollback paths
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf6[..], "sig_tr", "{\"v\":1}")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_sig_upd BEFORE UPDATE ON _kboot_workflow_signals BEGIN SELECT RAISE(ABORT, 'inj_sig'); END;")));
    let _, e_s1 = kboot_workflow::wf_wait_signal_checked(db, wf6[..], "s_park", "sig_tr", fail_out);
    assert(kboot_ddd::is_err(e_s1));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_sig_upd;")));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_step_ins BEFORE INSERT ON _kboot_workflow_steps BEGIN SELECT RAISE(ABORT, 'inj_step'); END;")));
    let _, e_s2 = kboot_workflow::wf_wait_signal_checked(db, wf6[..], "s_park", "sig_tr", fail_out);
    assert(kboot_ddd::is_err(e_s2));
    assert(!kboot_workflow::wf_sleep(db, wf6[..], "slp_tr2", 1000, 100));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_step_ins;")));

    // Sleep wake trigger rollback
    assert(!kboot_workflow::wf_sleep(db, wf6[..], "slp_real", 500, 100));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_step_upd BEFORE UPDATE ON _kboot_workflow_steps BEGIN SELECT RAISE(ABORT, 'inj_supd'); END;")));
    assert(!kboot_workflow::wf_sleep(db, wf6[..], "slp_real", 500, 900));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_step_upd;")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_wf_upd2 BEFORE UPDATE ON _kboot_workflows BEGIN SELECT RAISE(ABORT, 'inj_wf2'); END;")));
    assert(!kboot_workflow::wf_sleep(db, wf6[..], "slp_real", 500, 900));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_wf_upd2;")));

    // Wave-3 push >95%: wf_complete on already-terminal wf, wf_mark_compensated missing step,
    // wf_deliver_signal INSERT trigger rollback, wf_wake_due_sleepers trigger rollback
    assert(kboot_ddd::is_err(kboot_workflow::wf_complete(db, wf3[..], "{}")));
    assert(!kboot_workflow::wf_mark_compensated(db, wf5[..], "step_does_not_exist"));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_sig_ins BEFORE INSERT ON _kboot_workflow_signals BEGIN SELECT RAISE(ABORT, 'inj_sins'); END;")));
    assert(kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf6[..], "sig_fail_ins", "{}")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_sig_ins;")));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_wake_upd BEFORE UPDATE ON _kboot_workflows BEGIN SELECT RAISE(ABORT, 'inj_wake'); END;")));
    assert(kboot_workflow::wf_wake_due_sleepers(db, 999999999) == 0);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_wake_upd;")));

    // Trigger on _kboot_workflow_steps UPDATE during wf_wake_due_sleepers (only _kboot_workflows updated -> wakes 1)
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_wake_step BEFORE UPDATE ON _kboot_workflow_steps BEGIN SELECT RAISE(ABORT, 'inj_wstep'); END;")));
    assert(kboot_workflow::wf_wake_due_sleepers(db, 999999999) == 1);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_wake_step;")));

    // Wave-4 partial-schema scratch DBs: exercise secondary db_prepare rollbacks across wf_deliver_signal,
    // wf_wait_signal_checked, wf_sleep, wf_wake_due_sleepers without relaxing any safety guard!
    var pw1, _ = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(kboot_workflow::init_workflow_tables(pw1)));
    var pw1_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(pw1, "pw", "ws", "{}", pw1_id)));
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(pw1, pw1_id[..], "s1", "{\"ok\":1}")));
    // Drop _kboot_workflow_steps -> wf_wait_signal_checked & wf_sleep hit secondary prepare rollbacks
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(pw1, "DROP TABLE _kboot_workflow_steps;")));
    var pw_out: u8[>..] = [];
    let _, e_pw_sig = kboot_workflow::wf_wait_signal_checked(pw1, pw1_id[..], "st1", "s1", pw_out);
    assert(kboot_ddd::is_err(e_pw_sig));
    assert(!kboot_workflow::wf_sleep(pw1, pw1_id[..], "sl1", 1000, 100));
    // Drop _kboot_workflows -> wf_deliver_signal hits secondary prepare rollback on _kboot_workflows
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(pw1, "DROP TABLE _kboot_workflows;")));
    assert(kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(pw1, pw1_id[..], "s2", "{}")));
    kboot_orm::db_close(pw1);

    var pw2, _ = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(kboot_workflow::init_workflow_tables(pw2)));
    var pw2_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(pw2, "pw2", "ws", "{}", pw2_id)));
    assert(!kboot_workflow::wf_sleep(pw2, pw2_id[..], "sl2", 1000, 100));
    // Drop _kboot_workflow_signals -> wf_wait_signal_checked hits signal-select prepare rollback
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(pw2, "DROP TABLE _kboot_workflow_signals;")));
    let _, e_pw2 = kboot_workflow::wf_wait_signal_checked(pw2, pw2_id[..], "st2", "s_missing", pw_out);
    assert(kboot_ddd::is_err(e_pw2));
    // Drop _kboot_workflows -> wf_sleep hits secondary UPDATE prepare rollback after reading step
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(pw2, "DROP TABLE _kboot_workflows;")));
    assert(!kboot_workflow::wf_sleep(pw2, pw2_id[..], "sl2", 1000, 5000));
    kboot_orm::db_close(pw2);

    // Final workflow push >95%: signal step replay idempotency (L249-250), missing wf wait (L267-268),
    // post-signal wake trigger rollback (L324-325), wf_sleep step-save & wake-db errors (L392-393, L439-440, L468-469)
    var wf7: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "replay_sig_wf", "ws_1", "{}", wf7)));
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf7[..], "go", "{\"ok\":7}")));
    var r7_out: u8[>..] = [];
    let g7a, e7a = kboot_workflow::wf_wait_signal_checked(db, wf7[..], "wait_go", "go", r7_out);
    assert(g7a && !kboot_ddd::is_err(e7a));
    // Replay exact same step_key -> returns cached step immediately via L248-250!
    r7_out.clear();
    let g7b, e7b = kboot_workflow::wf_wait_signal_checked(db, wf7[..], "wait_go", "go", r7_out);
    assert(g7b && !kboot_ddd::is_err(e7b) && r7_out[..] == "{\"ok\":7}");
    // Missing workflow ID in wf_wait_signal_checked -> L267-268
    let g7m, e7m = kboot_workflow::wf_wait_signal_checked(db, "wfr_ghost_999", "s_g", "sig", r7_out);
    assert(!g7m && kboot_ddd::is_err(e7m));
    // Pending signal delivered, then block _kboot_workflows UPDATE -> L324-325 rollback
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf7[..], "go2", "{\"ok\":8}")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_wf_w7 BEFORE UPDATE ON _kboot_workflows BEGIN SELECT RAISE(ABORT, 'inj_w7'); END;")));
    let g7c, e7c = kboot_workflow::wf_wait_signal_checked(db, wf7[..], "wait_go2", "go2", r7_out);
    assert(!g7c && kboot_ddd::is_err(e7c));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_wf_w7;")));
    // wf_deliver_signal on parked workflow with _kboot_workflows UPDATE trigger -> L213-214
    let g7p, e7p = kboot_workflow::wf_wait_signal_checked(db, wf7[..], "wait_p", "sig_p", r7_out);
    assert(!g7p && !kboot_ddd::is_err(e7p));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_wf_d7 BEFORE UPDATE ON _kboot_workflows BEGIN SELECT RAISE(ABORT, 'inj_d7'); END;")));
    assert(kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf7[..], "sig_p", "{\"ok\":9}")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_wf_d7;")));
    // wf_sleep on DB where _kboot_workflows is dropped after step exists -> L439-440 & L468-469
    var pw3, _ = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(kboot_workflow::init_workflow_tables(pw3)));
    var pw3_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(pw3, "pw3", "ws", "{}", pw3_id)));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(pw3, "DROP TABLE _kboot_workflows;")));
    assert(!kboot_workflow::wf_sleep(pw3, pw3_id[..], "sl3", 1000, 100));
    kboot_orm::db_close(pw3);

    // Final push >=95%: cached wf_sleep replay (L392-393), wf_mark_compensated on empty_db (L552),
    // and ALTER TABLE RENAME COLUMN wake_at_ms -> hits secondary UPDATE db_prepare rollbacks (L316-317, L348-349, L439-440, L468-469)
    var wf8: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "slp_replay", "ws_1", "{}", wf8)));
    assert(!kboot_workflow::wf_sleep(db, wf8[..], "s_rep", 500, 100));
    assert(kboot_workflow::wf_sleep(db, wf8[..], "s_rep", 500, 900));
    assert(kboot_workflow::wf_sleep(db, wf8[..], "s_rep", 500, 950)); // cached completed sleep step -> L392-393!

    var pw4, _ = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(kboot_workflow::init_workflow_tables(pw4)));
    var pw4_id: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(pw4, "pw4", "ws", "{}", pw4_id)));
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(pw4, pw4_id[..], "sig4", "{\"v\":4}")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(pw4, "ALTER TABLE _kboot_workflows RENAME COLUMN wake_at_ms TO x_wake;")));
    let _, e_p4a = kboot_workflow::wf_wait_signal_checked(pw4, pw4_id[..], "st4a", "sig4", r7_out);
    assert(kboot_ddd::is_err(e_p4a)); // L316-317!
    let _, e_p4b = kboot_workflow::wf_wait_signal_checked(pw4, pw4_id[..], "st4b", "sig_none", r7_out);
    assert(kboot_ddd::is_err(e_p4b)); // L348-349!
    assert(!kboot_workflow::wf_sleep(pw4, pw4_id[..], "sl4a", 500, 100)); // L468-469!
    assert(!kboot_workflow::wf_sleep(pw4, pw4_id[..], "sl4b", 0, 100)); // L439-440!
    kboot_orm::db_close(pw4);

    // Missing-table DB error paths
    var empty_db, _ = kboot_orm::db_open_sqlite(":memory:");
    assert(kboot_ddd::is_err(kboot_workflow::wf_start(empty_db, "e", "ws", "{}", ro_wf)));
    assert(!kboot_workflow::wf_sleep(empty_db, "w", "s", 100, 10));
    let _, e_we = kboot_workflow::wf_wait_signal_checked(empty_db, "w", "s", "sig", fail_out);
    assert(kboot_ddd::is_err(e_we));
    assert(kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(empty_db, "w", "sig", "{}")));
    assert(!kboot_workflow::wf_status(empty_db, "w", fail_out));
    assert(!kboot_workflow::wf_mark_compensated(empty_db, "w", "s"));
    assert(kboot_workflow::wf_wake_due_sleepers(empty_db, 1000) == 0);
    kboot_orm::db_close(empty_db);

    // Pass-5 regressions: compensated Saga steps rejected by wf_wait_signal_checked & wf_sleep,
    // and Promise 6 (wf_complete rejected after compensation, wf_mark_compensated rejected on completed wf)
    var wf_p5: u8[>..] = [];
    assert(!kboot_ddd::is_err(kboot_workflow::wf_start(db, "p5_saga", "ws", "{}", wf_p5)));
    assert(!kboot_ddd::is_err(kboot_workflow::wf_deliver_signal(db, wf_p5[..], "sig_c", "{\"v\":1}")));
    var p5_so: u8[>..] = [];
    let p5_ok, p5_e = kboot_workflow::wf_wait_signal_checked(db, wf_p5[..], "signal:sig_c", "sig_c", p5_so);
    assert(p5_ok && !kboot_ddd::is_err(p5_e));
    assert(kboot_workflow::wf_mark_compensated(db, wf_p5[..], "signal:sig_c"));
    let p5_ok2, p5_e2 = kboot_workflow::wf_wait_signal_checked(db, wf_p5[..], "signal:sig_c", "sig_c", p5_so);
    assert(!p5_ok2 && kboot_ddd::is_err(p5_e2) && kboot_ddd::error_http_status(p5_e2) == 409);
    assert(kboot_workflow::wf_sleep(db, wf_p5[..], "sl_c", 0, 100));
    assert(kboot_workflow::wf_mark_compensated(db, wf_p5[..], "sleep:sl_c"));
    assert(!kboot_workflow::wf_sleep(db, wf_p5[..], "sl_c", 0, 200));
    let e_p5_comp = kboot_workflow::wf_complete(db, wf_p5[..], "{}");
    assert(kboot_ddd::is_err(e_p5_comp) && kboot_ddd::error_http_status(e_p5_comp) == 409);

    // Fluent UFCS WorkflowHandle DSL
    var wf_fl_id: u8[>..] = [];
    assert(kboot_workflow::wf_start(db, "fluent_wf", "ws", "{}", wf_fl_id).is_ok());
    let wfh = kboot_workflow::wf_handle(wf_fl_id[..]);
    var wf_out: u8[>..] = [];
    assert(wfh.step(db, "s1", wf_out) { out => out.append("{\"done\":1}"); true });
    assert(wf_out[..] == "{\"done\":1}");
    assert(kboot_workflow::wf_deliver_signal(db, wf_fl_id[..], "go", "{\"ok\":true}").is_ok());
    let got_sig, e_sig = wfh.wait_signal(db, "w1", "go", wf_out);
    assert(got_sig && e_sig.is_ok());
    assert(wfh.sleep(db, "sl1", 0, 100));
    var wfst: u8[>..] = [];
    assert(wfh.status(db, wfst) && wfst[..] == "running");
    assert(wfh.complete(db, "{\"final\":true}").is_ok());

    var wf_fl_id2: u8[>..] = [];
    assert(kboot_workflow::wf_start(db, "fluent_wf2", "ws", "{}", wf_fl_id2).is_ok());
    let wfh2 = kboot_workflow::wf_handle(wf_fl_id2[..]);
    assert(wfh2.step(db, "s_comp", wf_out) { out => out.append("{}"); true });
    assert(wfh2.compensate(db, "s_comp"));
    assert(wfh2.fail(db, "aborted").is_ok());

    // Kense OS M6 AI/Agent Workflow Budget Guard & Cooperative Cancellation
    assert(kboot_workflow::init_workflow_guard_tables(db).is_ok());
    var wf_ag: u8[>..] = [];
    assert(kboot_workflow::wf_start(db, "agent_run", "orgA/proj1", "{}", wf_ag).is_ok());
    assert(kboot_workflow::wf_guard_init(db, wf_ag[..], 100, 2).is_ok());

    // Charge step 1 (40 units) -> OK; replay step 1 -> REPLAYED (zero double charge!)
    let c1, ce1 = kboot_workflow::wf_budget_charge(db, wf_ag[..], "tool:search", 40, 2);
    assert(ce1.is_ok() && c1 == kboot_workflow::WF_CHARGE_OK);
    let c1r, ce1r = kboot_workflow::wf_budget_charge(db, wf_ag[..], "tool:search", 40, 2);
    assert(ce1r.is_ok() && c1r == kboot_workflow::WF_CHARGE_REPLAYED);

    // Exceeding remaining budget (70 > 60) -> WF_CHARGE_EXHAUSTED
    let c_over, ce_over = kboot_workflow::wf_budget_charge(db, wf_ag[..], "tool:train", 70, 2);
    assert(ce_over.is_err() && c_over == kboot_workflow::WF_CHARGE_EXHAUSTED);

    // Stale policy_epoch (current=3 > guard=2, tool revoked!) -> WF_CHARGE_REVOKED
    let c_rev, ce_rev = kboot_workflow::wf_budget_charge(db, wf_ag[..], "tool:deploy", 10, 3);
    assert(ce_rev.is_err() && c_rev == kboot_workflow::WF_CHARGE_REVOKED);

    // Valid step 2 (60 units -> total 100) -> OK
    let c2, ce2 = kboot_workflow::wf_budget_charge(db, wf_ag[..], "tool:eval", 60, 2);
    assert(ce2.is_ok() && c2 == kboot_workflow::WF_CHARGE_OK);

    // Cooperative cancel blocks any further step charges
    let canc_ok, canc_e = kboot_workflow::wf_cancel(db, wf_ag[..], "user_requested");
    assert(canc_e.is_ok() && canc_ok);
    let c3, ce3 = kboot_workflow::wf_budget_charge(db, wf_ag[..], "tool:post", 1, 2);
    assert(ce3.is_err() && c3 == kboot_workflow::WF_CHARGE_CANCELLED);
    var gmax: i64 = 0; var gspent: i64 = 0; var gcanc = false;
    assert(kboot_workflow::wf_guard_status(db, wf_ag[..], gmax, gspent, gcanc));
    assert(gmax == 100 && gspent == 100 && gcanc);

    // Budget-guarded external agent step runner (executes once, skips replay, halts when exhausted)
    var wf_ag2: u8[>..] = [];
    assert(kboot_workflow::wf_start(db, "agent_step_run", "orgA/proj1", "{}", wf_ag2).is_ok());
    assert(kboot_workflow::wf_guard_init(db, wf_ag2[..], 50, 1).is_ok());
    var tool_execs: i64 = 0;
    let gs1, ge1 = kboot_workflow::wf_run_guarded_step(db, wf_ag2[..], "llm:plan", 30, 1) {
        tool_execs += 1;
        kboot_ddd::ok_err()
    };
    assert(ge1.is_ok() && gs1 == kboot_workflow::WF_CHARGE_OK && tool_execs == 1);
    let gs1r, ge1r = kboot_workflow::wf_run_guarded_step(db, wf_ag2[..], "llm:plan", 30, 1) {
        tool_execs += 1;
        kboot_ddd::ok_err()
    };
    assert(ge1r.is_ok() && gs1r == kboot_workflow::WF_CHARGE_REPLAYED && tool_execs == 1);
    let gs2, ge2 = kboot_workflow::wf_run_guarded_step(db, wf_ag2[..], "llm:over", 40, 1) {
        tool_execs += 1;
        kboot_ddd::ok_err()
    };
    assert(ge2.is_err() && gs2 == kboot_workflow::WF_CHARGE_EXHAUSTED && tool_execs == 1);

    // P4: Checkpointable Training Runner (KTrain TRN-01/02)
    assert(kboot_workflow::init_training_tables(db).is_ok());
    let ds_sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let ck1_sha = "1111111111111111111111111111111111111111111111111111111111111111";
    let ck2_sha = "2222222222222222222222222222222222222222222222222222222222222222";
    assert(kboot_workflow::train_run_init(db, "trn_1", ds_sha, 10, 2).is_ok());
    let ts1, te1 = kboot_workflow::train_checkpoint_save(db, "trn_1", 1, 2, ck1_sha);
    assert(te1.is_ok() && ts1 == kboot_workflow::TRAIN_STEP_SAVED);
    let ts1r, te1r = kboot_workflow::train_checkpoint_save(db, "trn_1", 1, 2, ck1_sha);
    assert(te1r.is_ok() && ts1r == kboot_workflow::TRAIN_STEP_REPLAYED);
    // Stale generation artifact rejected!
    let ts_st, te_st = kboot_workflow::train_checkpoint_save(db, "trn_1", 2, 1, ck2_sha);
    assert(te_st.is_err() && ts_st == kboot_workflow::TRAIN_STALE_GEN);
    // Concurrent cancel releases once; subsequent checkpoint rejected!
    let tc1, etc1 = kboot_workflow::train_run_cancel(db, "trn_1"); assert(etc1.is_ok() && tc1);
    let tc2, etc2 = kboot_workflow::train_run_cancel(db, "trn_1"); assert(etc2.is_ok() && !tc2);
    let ts_c, te_c = kboot_workflow::train_checkpoint_save(db, "trn_1", 2, 2, ck2_sha);
    assert(te_c.is_err() && ts_c == kboot_workflow::TRAIN_CANCELLED);
    var rds: u8[>..] = []; var rstep: i64 = 0; var rgen: i64 = 0; var rcanc = false;
    assert(kboot_workflow::train_resume_state(db, "trn_1", rds, rstep, rgen, rcanc));
    assert(rds[..] == ds_sha && rstep == 1 && rgen == 2 && rcanc);

    // P4: Guarded Agent Tool Execution & Immutable Decision Ledger (KAgent AGT-01/02)
    assert(kboot_workflow::init_agent_decision_tables(db).is_ok());
    var wf_agt: u8[>..] = [];
    assert(kboot_workflow::wf_start(db, "kagent_run", "orgA/app", "{}", wf_agt).is_ok());
    assert(kboot_workflow::wf_guard_init(db, wf_agt[..], 40, 1).is_ok());
    var ag_side_fx: i64 = 0;
    let ag1, e_ag1 = kboot_workflow::agent_execute_tool_guarded(db, wf_agt[..], "step1", "kfs.read", true, 25, 1) {
        ag_side_fx += 1; kboot_ddd::ok_err()
    };
    assert(e_ag1.is_ok() && ag1 == kboot_workflow::WF_CHARGE_OK && ag_side_fx == 1);
    // Mid-run tool revocation -> zero side-effect + immutable DENY decision recorded!
    let ag2, e_ag2 = kboot_workflow::agent_execute_tool_guarded(db, wf_agt[..], "step2", "kfs.delete", false, 5, 1) {
        ag_side_fx += 1; kboot_ddd::ok_err()
    };
    assert(e_ag2.is_err() && ag2 == kboot_workflow::WF_CHARGE_REVOKED && ag_side_fx == 1);
    // Budget exhaustion -> zero side-effect + immutable DENY decision recorded!
    let ag3, e_ag3 = kboot_workflow::agent_execute_tool_guarded(db, wf_agt[..], "step3", "kfs.read", true, 30, 1) {
        ag_side_fx += 1; kboot_ddd::ok_err()
    };
    assert(e_ag3.is_err() && ag3 == kboot_workflow::WF_CHARGE_EXHAUSTED && ag_side_fx == 1);
    assert(kboot_workflow::agent_decision_count(db, wf_agt[..], "ALLOW") == 1);
    assert(kboot_workflow::agent_decision_count(db, wf_agt[..], "DENY") == 2);

    print("kboot_workflow tests passed");
}
