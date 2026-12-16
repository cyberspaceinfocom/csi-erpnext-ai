import threading, urllib.request, json

def observe_async(command: str, exit_code: int, output: str = "", actor: str = "JARVIS"):
    def _send():
        try:
            data = json.dumps({
                "actor": actor,
                "command": command,
                "exit_code": exit_code,
                "output": output[-1500:]
            }).encode()
            req = urllib.request.Request(
                "http://127.0.0.1:8085/api/friday/observe",
                data=data,
                headers={"Content-Type": "application/json"},
            )
            urllib.request.urlopen(req, timeout=5)
        except Exception:
            pass
    threading.Thread(target=_send, daemon=True).start()
