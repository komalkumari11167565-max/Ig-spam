from flask import Flask, render_template, request, jsonify
from instagrapi import Client
import threading, time, os, random
from concurrent.futures import ThreadPoolExecutor, as_completed

app = Flask(__name__)

# ---------- CONFIG ----------
USERNAME = "pirnvecs"
PASSWORD = "PRINCE@9507325"
SESSION_FILE = "session.json"

messages = [
    "Happy bday",
]
# Timing / rate-control
WAIT_AFTER_MESSAGE = 25       # per-thread wait after sending in non-batch mode (kept for fallback)
FULL_PASS_REPEAT_SECONDS = 60   # wait 10s after finishing full pass
MAX_ACTIONS_PER_HOUR = 400      # raise total hourly budget but still cautious
TOKEN_REFILL_PER_SEC = MAX_ACTIONS_PER_HOUR / 3600.0
TOKEN_CAPACITY = MAX_ACTIONS_PER_HOUR
POLL_MIN = 0.5
POLL_MAX = 1

# Batching (new)
BATCH_SIZE = 1         # how many threads to message in parallel per batch (tune carefully)
BATCH_PAUSE = 2         # seconds pause after each batch
MAX_BATCH_WORKERS = 12  # max threads in ThreadPoolExecutor

# Adaptive backoff on feedback from IG
ADAPTIVE_BACKOFF = True
MIN_BATCH_SIZE = 1
BATCH_REDUCTION_FACTOR = 0.5   # on feedback reduce batch_size *= factor
BATCH_RECOVERY_INTERVAL = 60 * 15  # 15 minutes after which we try increasing batch size back gradually

FEEDBACK_BLOCK_COOLDOWN = 60 * 30
MAX_FEEDBACK_RETRIES = 3

# ---------- Globals ----------
cl = Client()
spamming = False
log = []
log_lock = threading.Lock()
thread_count = 0
spam_thread = None
tokens = TOKEN_CAPACITY
last_refill = time.time()
fetched_threads_cache = []  # last fetched list (IDs)

# track adaptive batch adjustments
current_batch_size = BATCH_SIZE
last_feedback_time = 0

# ---------- Helpers ----------
def safe_log(msg):
    with log_lock:
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        log.append(f"[{ts}] {msg}")
        # keep log reasonably bounded
        if len(log) > 5000:
            del log[:len(log)-5000]

def login():
    global cl
    try:
        if os.path.exists(SESSION_FILE):
            try:
                cl.load_settings(SESSION_FILE)
                cl.get_timeline_feed()
                safe_log("✅ Logged in using saved session")
                return
            except Exception:
                safe_log("⚠ Saved session failed, will login with credentials...")
        cl.login(USERNAME, PASSWORD)
        cl.dump_settings(SESSION_FILE)
        safe_log("✅ Logged in and session saved")
    except Exception as e:
        safe_log(f"❌ Login failed: {e}")

def refill_tokens():
    global tokens, last_refill
    now = time.time()
    elapsed = now - last_refill
    if elapsed > 0:
        tokens = min(TOKEN_CAPACITY, tokens + elapsed * TOKEN_REFILL_PER_SEC)
        last_refill = now

def wait_for_token(min_tokens=1.0):
    global tokens
    # silent wait but short polls
    while True:
        refill_tokens()
        if tokens >= min_tokens:
            tokens -= min_tokens
            return
        need = (min_tokens - tokens) / TOKEN_REFILL_PER_SEC if TOKEN_REFILL_PER_SEC > 0 else POLL_MIN
        poll = min(max(POLL_MIN, random.uniform(POLL_MIN, POLL_MAX)), max(POLL_MIN, need))
        time.sleep(poll)

# ---------- Robust fetch_all_threads (same improved version) ----------
def fetch_all_threads(limit=5000, log_progress=True):
    threads = []
    seen = set()

    def extract_tid(t):
        try:
            if isinstance(t, dict):
                return t.get("thread_id") or t.get("id") or t.get("pk") or t.get("threadId")
        except Exception:
            pass
        try:
            for attr in ("thread_id", "id", "pk", "threadId"):
                if hasattr(t, attr):
                    val = getattr(t, attr)
                    if val:
                        return val
        except Exception:
            pass
        try:
            d = getattr(t, "__dict__", None)
            if isinstance(d, dict):
                return d.get("thread_id") or d.get("id") or d.get("pk")
        except Exception:
            pass
        return None

    try:
        if hasattr(cl, "direct_threads") and callable(getattr(cl, "direct_threads")):
            try:
                items = cl.direct_threads()
                if isinstance(items, (list, tuple)):
                    added = 0
                    for t in items:
                        tid = extract_tid(t)
                        if tid:
                            tid = str(tid)
                            if tid not in seen:
                                seen.add(tid)
                                threads.append(tid)
                                added += 1
                                if len(threads) >= limit:
                                    if log_progress:
                                        safe_log(f"ℹ direct_threads() hit limit {limit}.")
                                    return threads[:limit]
                    if log_progress:
                        safe_log(f"ℹ direct_threads() returned {len(items)} items, collected {added} unique.")
            except Exception as e:
                if log_progress:
                    safe_log(f"⚠ direct_threads() call failed: {e}")
    except Exception:
        pass

    cursor = None
    page_counter = 0
    loop_guard = 0
    last_total = 0

    while True:
        loop_guard += 1
        if loop_guard > 5000:
            if log_progress:
                safe_log("⚠ fetch loop guard exceeded, breaking.")
            break

        params = {}
        if cursor:
            params["cursor"] = cursor
        else:
            if page_counter > 0:
                params["page"] = page_counter

        try:
            resp = cl.private_request("direct_v2/inbox/", params=params)
        except Exception as e:
            if log_progress:
                safe_log(f"⚠ inbox request failed (will retry once): {e}")
            time.sleep(0.8)
            try:
                resp = cl.private_request("direct_v2/inbox/", params=params)
            except Exception as e2:
                if log_progress:
                    safe_log(f"❌ inbox request retry failed: {e2}")
                break

        raw_threads = []
        if isinstance(resp, dict):
            raw_threads = (
                resp.get("inbox", {}).get("threads")
                or resp.get("threads")
                or resp.get("items")
                or []
            )
        elif isinstance(resp, list):
            raw_threads = resp

        if raw_threads is None:
            raw_threads = []

        added_this_round = 0
        for t in raw_threads:
            tid = extract_tid(t)
            if tid:
                tid = str(tid)
                if tid not in seen:
                    seen.add(tid)
                    threads.append(tid)
                    added_this_round += 1
                    if len(threads) >= limit:
                        if log_progress:
                            safe_log(f"ℹ Reached requested limit {limit}.")
                        return threads[:limit]

        next_cursor = None
        more_available = False
        if isinstance(resp, dict):
            inbox = resp.get("inbox") if isinstance(resp.get("inbox"), dict) else resp
            for key in ("oldest_cursor", "next_cursor", "cursor", "next_max_id", "max_id", "min_id", "page_token", "page", "next_page"):
                val = inbox.get(key) if isinstance(inbox, dict) else None
                if val:
                    next_cursor = val
                    break
            if isinstance(inbox, dict):
                more_available = inbox.get("more_available", False) or inbox.get("has_older", False) or inbox.get("more", False)
            if not more_available:
                more_available = resp.get("more_available", False) or resp.get("has_older", False)

        if log_progress:
            safe_log(f"ℹ fetch loop {loop_guard}: raw={len(raw_threads)}, added={added_this_round}, total={len(threads)}")

        if next_cursor:
            cursor = next_cursor
            page_counter = 0
        else:
            if more_available:
                page_counter += 1
                cursor = None
            else:
                if added_this_round == 0:
                    if log_progress:
                        safe_log("ℹ No new threads added this round and no next cursor — stopping fetch.")
                    break
                if len(threads) == last_total:
                    if log_progress:
                        safe_log("ℹ No net progress since last round — stopping.")
                    break
                page_counter += 1

        last_total = len(threads)
        time.sleep(0.25)

    if log_progress:
        safe_log(f"✅ Finished fetch_all_threads. Collected {len(threads)} unique threads.")
    return threads[:limit]

# ---------- Send single message worker ----------
def send_message_worker(tid, msg):
    """Send message to single thread; used in parallel executor."""
    try:
        # we still do a token check per send to avoid massive bursts
        wait_for_token(1.0)
        cl.direct_send(msg, thread_ids=[tid])
        safe_log(f"📩 Sent to {tid}: {msg}")
        return None
    except Exception as e:
        err = str(e)
        safe_log(f"❌ Send failed for {tid}: {err}")
        return err

# ---------- Spam loop (batch-parallel) ----------
def spam_loop():
    global spamming, thread_count, tokens, last_refill, fetched_threads_cache
    global current_batch_size, last_feedback_time

    login()
    feedback_retries = 0
    start_index = 0

    # track when to recover batch size
    last_recovery_attempt = time.time()

    while spamming:
        # attempt recovery of batch size over time (gradual)
        if ADAPTIVE_BACKOFF and (time.time() - last_recovery_attempt) > BATCH_RECOVERY_INTERVAL:
            # slowly increase batch size towards configured BATCH_SIZE
            if current_batch_size < BATCH_SIZE:
                current_batch_size = min(BATCH_SIZE, int(current_batch_size * 1.5) + 1)
                safe_log(f"🔧 Trying to recover batch size to {current_batch_size}")
            last_recovery_attempt = time.time()

        threads = fetch_all_threads(limit=5000)
        fetched_threads_cache = threads[:]  # cache for UI
        thread_count = len(threads)
        if thread_count == 0:
            safe_log("⚠ No threads found. Sleeping 5s.")
            time.sleep(5)
            continue

        # For each message in rotation, send to all threads in batches
        for i in range(len(messages)):
            if not spamming:
                break
            msg = messages[(start_index + i) % len(messages)]
            safe_log(f"▶ Starting message '{msg}' to {thread_count} threads (batch size {current_batch_size})")

            # split threads into batches
            batches = [threads[j:j+current_batch_size] for j in range(0, len(threads), current_batch_size)]

            for batch_idx, batch in enumerate(batches, start=1):
                if not spamming:
                    break

                safe_log(f"   ➤ Sending batch {batch_idx}/{len(batches)} size={len(batch)}")
                # send batch in parallel using ThreadPoolExecutor
                workers = min(MAX_BATCH_WORKERS, len(batch))
                with ThreadPoolExecutor(max_workers=workers) as executor:
                    futures = {executor.submit(send_message_worker, tid, msg): tid for tid in batch}
                    batch_had_feedback = False
                    for fut in as_completed(futures):
                        err = fut.result()
                        if err and ("feedback_required" in err or "limit" in err or "challenge_required" in err):
                            batch_had_feedback = True

                # after batch, adaptive handling
                if batch_had_feedback:
                    feedback_retries += 1
                    last_feedback_time = time.time()
                    safe_log(f"🚫 feedback detected in batch {batch_idx}. Incrementing feedback_retries to {feedback_retries}")
                    # reduce batch size adaptively
                    if ADAPTIVE_BACKOFF:
                        new_size = max(MIN_BATCH_SIZE, max(1, int(current_batch_size * BATCH_REDUCTION_FACTOR)))
                        if new_size < current_batch_size:
                            safe_log(f"🔻 Reducing batch size from {current_batch_size} to {new_size} due to feedback")
                            current_batch_size = new_size
                    # cooldown
                    if feedback_retries <= MAX_FEEDBACK_RETRIES:
                        backoff = FEEDBACK_BLOCK_COOLDOWN * feedback_retries
                        safe_log(f"🚫 Backing off {int(backoff)}s (retry {feedback_retries}/{MAX_FEEDBACK_RETRIES})")
                        time.sleep(backoff)
                        tokens = max(0, TOKEN_CAPACITY * 0.1)
                        last_refill = time.time()
                    else:
                        long_sleep = FEEDBACK_BLOCK_COOLDOWN * 6
                        safe_log(f"🚨 Multiple feedback_required responses — long sleeping {int(long_sleep)}s and resetting counters.")
                        tokens = TOKEN_CAPACITY
                        feedback_retries = 0
                        time.sleep(long_sleep)
                else:
                    # gentle pause after successful batch to avoid immediate hammering
                    time.sleep(BATCH_PAUSE)

                # small safety sleep between batches
                time.sleep(0.2)

            safe_log(f"✔ Completed message '{msg}' to all threads")

        # after full pass of all messages:
        safe_log(f"✅ Full pass complete. Waiting {FULL_PASS_REPEAT_SECONDS}s before re-fetching and repeating.")
        time.sleep(FULL_PASS_REPEAT_SECONDS)
        start_index = (start_index + 1) % len(messages)

# ---------- Flask endpoints ----------
@app.route('/')
def index():
    return render_template('index.html', log=log, thread_count=thread_count, spamming=spamming)

@app.route('/start', methods=['POST'])
def start():
    global spamming, spam_thread
    if not spamming:
        spamming = True
        spam_thread = threading.Thread(target=spam_loop, daemon=True)
        spam_thread.start()
        return jsonify({'status': 'started', 'batch_size': current_batch_size})
    return jsonify({'status': 'already running'})

@app.route('/stop', methods=['POST'])
def stop():
    global spamming
    spamming = False
    return jsonify({'status': 'stopped'})

@app.route('/fetch_now', methods=['POST'])
def fetch_now():
    global fetched_threads_cache, thread_count
    login()
    threads = fetch_all_threads(limit=5000)
    fetched_threads_cache = threads[:]
    thread_count = len(threads)
    return jsonify({'status': 'fetched', 'count': thread_count})

@app.route('/log')
def get_log():
    return jsonify({
        'log': log[-500:],  # last 500 lines
        'thread_count': thread_count,
        'spamming': spamming,
        'fetched_threads_sample': fetched_threads_cache[:20],
        'current_batch_size': current_batch_size
    })

if __name__ == "__main__":
    app.run(debug=True)
