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

    print("kboot_workflow tests passed");
}
