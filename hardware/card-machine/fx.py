from ctl import call
import json
def ex(command, **params):
    r = call("engine.execute", {"command": command, "params": params})
    if not r.get("ok"):
        raise SystemExit(f"{command} failed: {r.get('error')}\nparams={json.dumps(params)[:600]}")
    return r.get("result")
