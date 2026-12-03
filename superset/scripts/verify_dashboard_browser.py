"""Render the real local dashboard in an isolated headless Chrome session.

Requires Docker access and Python websockets. Uses an existing Admin session,
kept in memory; never prints or saves credentials. Does not touch the user's
browser profile. Screenshots cover charts only, not the customer detail table.
"""
import argparse
import base64
import json
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.request

from websockets.sync.client import connect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-user", required=True)
    parser.add_argument("--container", default="telecom-superset")
    parser.add_argument("--dashboard-id", type=int, default=1)
    parser.add_argument("--output-dir", type=Path, default=Path("superset/exports"))
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    source = """
import json, sys
from superset.app import create_app
app = create_app()
with app.app_context():
    user = app.appbuilder.sm.find_user(username=sys.argv[1])
    assert user and 'Admin' in [r.name for r in user.roles]
    serializer = app.session_interface.get_signing_serializer(app)
    print(json.dumps({'name': app.config['SESSION_COOKIE_NAME'],
                      'value': serializer.dumps({'_user_id': str(user.id), '_fresh': True})}))
"""
    result = subprocess.run(["docker", "exec", args.container, "python", "-c", source,
                             args.local_user], capture_output=True, text=True, check=True)
    cookie = json.loads(result.stdout.strip().splitlines()[-1])
    browser_path = next((p for p in [
        Path("C:/Program Files/Google/Chrome/Application/chrome.exe"),
        Path("C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe")]
                         if p.exists()), None)
    if not browser_path:
        raise RuntimeError("Chrome or Edge is required")
    responses, exceptions, sequence = [], [], 0
    with tempfile.TemporaryDirectory(prefix="telecom-dashboard-", ignore_cleanup_errors=True) as profile:
        process = subprocess.Popen([str(browser_path), "--headless=new", "--disable-gpu",
            "--no-first-run", "--no-default-browser-check", "--disable-crashpad-for-testing",
            "--remote-debugging-port=9223",
            "--remote-debugging-address=127.0.0.1", "--user-data-dir=" + profile, "about:blank"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        try:
            for _ in range(60):
                try:
                    with urllib.request.urlopen("http://127.0.0.1:9223/json", timeout=2) as response:
                        pages = json.load(response)
                    break
                except OSError:
                    time.sleep(0.5)
            else:
                raise RuntimeError("Headless browser did not start")
            with connect(pages[0]["webSocketDebuggerUrl"], max_size=32 * 1024 * 1024) as ws:
                def event(message):
                    if message.get("method") == "Network.responseReceived":
                        r = message["params"]["response"]
                        if "localhost:8088" in r["url"]:
                            responses.append({"url": r["url"].split("?")[0], "status": r["status"]})
                    if message.get("method") == "Runtime.exceptionThrown":
                        details = message["params"]["exceptionDetails"]
                        exceptions.append(details.get("exception", {}).get("description", details.get("text")))

                def call(method, params=None):
                    nonlocal sequence
                    sequence += 1
                    ws.send(json.dumps({"id": sequence, "method": method, "params": params or {}}))
                    while True:
                        message = json.loads(ws.recv(timeout=60))
                        if message.get("id") == sequence:
                            if "error" in message:
                                raise RuntimeError(str(message["error"]))
                            return message.get("result", {})
                        event(message)

                def evaluate(expression):
                    result = call("Runtime.evaluate", {"expression": expression,
                                  "returnByValue": True, "awaitPromise": True})
                    if "exceptionDetails" in result:
                        raise RuntimeError(str(result["exceptionDetails"]))
                    return result["result"].get("value")

                def wait(seconds):
                    evaluate(f"new Promise(resolve => setTimeout(() => resolve(true), {int(seconds * 1000)}))")

                call("Network.enable")
                call("Runtime.enable")
                call("Page.enable")
                call("Emulation.setDeviceMetricsOverride", {"width": 1600, "height": 1100,
                                                            "deviceScaleFactor": 1, "mobile": False})
                call("Network.setCookie", {**cookie, "url": "http://localhost:8088/", "httpOnly": True})
                call("Page.navigate", {"url": f"http://localhost:8088/superset/dashboard/{args.dashboard_id}/"})
                for _ in range(60):
                    wait(1)
                    if evaluate("document.querySelectorAll('.dashboard-chart').length >= 14"):
                        break
                # Trigger Superset's lazy rendering for every chart.
                for chart_id in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]:
                    evaluate(f"document.querySelector('#chart-id-{chart_id}')?.scrollIntoView({{block:'center'}})")
                    wait(1.5)
                wait(4)
                info = evaluate("""(() => ({
                    title: document.title,
                    chartCount: document.querySelectorAll('.dashboard-chart').length,
                    charts: [...document.querySelectorAll('.dashboard-chart')].map(e => ({
                        id: e.querySelector('[id^="chart-id-"]')?.id || e.id,
                        canvases: e.querySelectorAll('canvas').length,
                        text: e.innerText.slice(0, 500)
                    })),
                    alerts: [...document.querySelectorAll('[role="alert"]')].map(e => e.innerText),
                    risk_table_headers: [...document.querySelectorAll('#chart-id-14 thead th')].map(e => e.innerText.trim()),
                    bodyHasError: /Unexpected error|Unable to render|Error loading|Chart data query failed/.test(document.body.innerText)
                }))()""")
                # Do not save table text, which can contain customer identifiers.
                for chart in info["charts"]:
                    if chart["id"] == "chart-id-14" or "At Risk Customers List" in chart.get("text", ""):
                        chart["text"] = "[customer detail text omitted]"
                evaluate("window.scrollTo(0,0)")
                wait(1)
                screenshot = call("Page.captureScreenshot", {"format": "png"})
                (args.output_dir / "dashboard_kpis.png").write_bytes(base64.b64decode(screenshot["data"]))
                evaluate("document.querySelector('#chart-id-10')?.scrollIntoView({block:'center'})")
                wait(1)
                screenshot = call("Page.captureScreenshot", {"format": "png"})
                (args.output_dir / "dashboard_segments.png").write_bytes(base64.b64decode(screenshot["data"]))
                info["http_errors"] = [r for r in responses if r["status"] >= 400]
                info["chart_data_responses"] = [r for r in responses if "/chart/data" in r["url"]]
                info["javascript_exceptions"] = exceptions
                risk_headers = " ".join(info["risk_table_headers"])
                info["risk_columns_passed"] = ("churn_probability" in risk_headers
                                               and "risk_percentage" not in risk_headers)
                info["passed"] = (info["chartCount"] == 14 and not info["bodyHasError"]
                                  and info["risk_columns_passed"]
                                  and sum(c["canvases"] > 0 for c in info["charts"]) == 4
                                  and len(info["chart_data_responses"]) >= 14
                                  and not info["http_errors"] and not exceptions)
                (args.output_dir / "browser_validation.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
                print(json.dumps(info, indent=2))
                call("Browser.close")
        finally:
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.terminate()
                process.wait(timeout=10)
            time.sleep(2)
    if not info["passed"]:
        raise RuntimeError("Browser validation failed; see browser_validation.json")


if __name__ == "__main__":
    main()
