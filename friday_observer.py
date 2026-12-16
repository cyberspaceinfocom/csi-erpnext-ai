import os, json, datetime, urllib.request

VAULT = os.getenv("FRIDAY_VAULT", "/app/obsidian_root/CSI_Memory" if os.path.isdir("/app/obsidian_root") else os.path.join(os.path.dirname(os.path.abspath(__file__)), "memory"))
OLLAMA_URL = os.getenv("OLLAMA_HOST", "http://127.0.0.1:11434").rstrip("/") + "/api/generate"

def summarize_with_friday(payload: dict) -> str:
    prompt = (
        "Summarize this server execution event concisely in 3 bullet points "
        "(Task/Command, Result/Exit Code, Key Fix or State).\n"
        + json.dumps(payload)[:2500]
    )
    req = urllib.request.Request(
        OLLAMA_URL,
        data=json.dumps({"model": os.getenv("FRIDAY_MODEL", "llama3.2:1b"), "prompt": prompt, "stream": False}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            return json.loads(resp.read().decode()).get("response", "").strip()
    except Exception as e:
        return f"- Event: `{payload.get('command','')}` | Exit: `{payload.get('exit_code','')}` | Note: {e}"

def record_observation(payload: dict):
    os.makedirs(f"{VAULT}/Daily_Logs", exist_ok=True)
    now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    day = datetime.datetime.now().strftime("%Y-%m-%d")
    summary = summarize_with_friday(payload)

    with open(f"{VAULT}/Daily_Logs/{day}.md", "a", encoding="utf-8") as f:
        f.write(f"\n## [{now}] {payload.get('actor', 'JARVIS')}\n{summary}\n")

    with open(f"{VAULT}/Last_Status.md", "w", encoding="utf-8") as f:
        f.write(
            f"# CSI Server Last Status\n"
            f"- Last Observed: {now}\n"
            f"- Executor: {payload.get('actor', 'JARVIS')}\n"
            f"- Last Command: `{payload.get('command', '')}`\n"
            f"- Exit Code: `{payload.get('exit_code', '')}`\n\n"
            f"### FRIDAY Summary\n{summary}\n"
        )

    if str(payload.get("exit_code", "0")) != "0":
        with open(f"{VAULT}/Solved_Issues.md", "a", encoding="utf-8") as f:
            f.write(f"\n## [{now}] Issue on `{payload.get('command','')}`\n{summary}\n")

if __name__ == "__main__":
    record_observation({
        "actor": "JARVIS",
        "command": "friday_observer init test",
        "exit_code": 0,
        "output": "FRIDAY observer initialized"
    })
    print("FRIDAY_OBSERVER_TEST_OK")
